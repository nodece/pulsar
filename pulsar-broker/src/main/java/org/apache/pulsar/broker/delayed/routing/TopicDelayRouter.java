/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.broker.delayed.routing;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import it.unimi.dsi.fastutil.longs.Long2ObjectRBTreeMap;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import com.google.common.annotations.VisibleForTesting;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.client.api.WriteHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.collections.LongBitmap;
import org.apache.pulsar.common.util.collections.LongBitmaps;

/**
 * Routes delayed messages into a dedicated per-bucket ManagedLedger storage at write time and
 * rewrites them to the business ledger's tail when due — the consumer always reads sequentially,
 * with no holes.
 *
 * <p>Architecture (see docs/delayed-message-write-routing-design.md v2.4):
 *
 * <ul>
 * <li><b>Bucket = one ManagedLedger</b> under a non-topic name ({@code pulsar/delay/<topic>/<seq>}).
 * The bucket list lives in the business topic's managed-ledger properties (the registry); it is
 * the only source of truth and is never recovered by enumerating the metadata store. Buckets are
 * created (registry durable first) and deleted with {@code factory.asyncDelete} (metadata + BK
 * ledgers in one step). No cursors are created and mark-delete is never advanced: trimming never
 * triggers and deletion stays 100% explicit.</li>
 * <li><b>Index</b>: a 512ms time-bucketed bitmap copied from {@code InMemoryDelayedDeliveryTracker}
 * — {@code bucketTs -> delayLedgerId -> entryId bitmap}, strict round-up (never early). The index
 * is in-memory only in this phase; recovery rebuilds it by scanning the bucket.</li>
 * <li><b>Timer</b>: exact next-due one-shot modeled on
 * {@code AbstractDelayedDeliveryTracker.updateTimer()}.</li>
 * <li><b>Drain</b>: pops whole 512ms buckets across all buckets in {@code (bucketTs, seq)} order,
 * reads each body and rewrites it <b>directly</b> to the business managed ledger (bypassing
 * {@code publishMessage}: no routing re-check, no dedup). The per-bucket drained-through bucket
 * key is checkpointed to a small raw-BK ledger only after the rewrites it covers are durable —
 * at-least-once with a bounded duplicate window of one 512ms bucket.</li>
 * </ul>
 *
 * <p>Deferred by design (follow-up phases, see the design doc): index segment persistence and
 * lazy loading, position-coalesced batch reads, far-future dormancy, long-tail compaction,
 * delay-scoped producer dedup, stripping deliverAt from rewritten metadata.
 */
@CustomLog
public final class TopicDelayRouter implements AutoCloseable {

    /** Index bucket granularity: 512ms (power of two), decoupled from the tick. */
    static final int GRANULARITY_BITS = 9;
    static final long GRANULARITY_MS = 1L << GRANULARITY_BITS;

    /** Registry property on the business managed ledger: "active=<seq>;sealed=<csv>;ckpt=<id>". */
    public static final String REGISTRY_PROPERTY = "pulsar.delay-routing.state";

    /** Bucket managed-ledger name prefix — a non-topic root, never listed by topic tooling. */
    static final String BUCKET_NAME_PREFIX = "pulsar/delay/";

    /** Default seal threshold: entries in the active bucket (size/time triggers are follow-ups). */
    private static final int DEFAULT_BUCKET_MAX_ENTRIES = 500_000;

    /** Upper bound of entries popped per bucket in one drain round. */
    static final int DRAIN_MAX_BATCH = 1000;

    private final PersistentTopic topic;
    private final ManagedLedger businessLedger;
    private final ManagedLedgerFactory mlFactory;
    private final BookKeeper bookKeeper;
    private final ManagedLedgerConfig bucketConfig;
    private final int ensembleSize;
    private final int writeQuorum;
    private final int ackQuorum;
    private final long tickTimeMillis;
    private final ScheduledExecutorService executor;

    /** Precomputed bucket-name prefix (scheme-free persistence encoding — a valid ML name). */
    private final String bucketNamePrefix;

    /** Seals the active bucket after this many entries. */
    private int bucketMaxEntries = DEFAULT_BUCKET_MAX_ENTRIES;

    /** bucketSeq → bucket. */
    private final Map<Long, DelayBucket> buckets = new ConcurrentHashMap<>();

    private final AtomicLong nextBucketSeq = new AtomicLong();

    private volatile long activeSeq = -1;

    /** Single-flight for the active bucket creation. */
    private volatile CompletableFuture<DelayBucket> pendingCreate;

    private volatile long checkpointLedgerId = -1;
    private volatile WriteHandle checkpointHandle;
    private volatile boolean checkpointCreating;

    private final AtomicBoolean closed = new AtomicBoolean(false);

    /** Serializes drain rounds. */
    private final AtomicBoolean drainInFlight = new AtomicBoolean(false);

    /**
     * Earliest known deliverAt among pending entries (approximate lower bound of the next due
     * bucket key); {@link Long#MAX_VALUE} when nothing is pending. Lowered at append time and
     * recomputed at the end of every drain round.
     */
    private final AtomicLong nextDeliverAt = new AtomicLong(Long.MAX_VALUE);

    /** Bumped when a routed append becomes durable; guards the floor recompute against races. */
    private final AtomicLong appendVersion = new AtomicLong();

    private final Object timerLock = new Object();
    private ScheduledFuture<?> armedTimer;         // Guarded by timerLock
    private long currentTarget = Long.MAX_VALUE;   // Guarded by timerLock
    private long lastFireAt;                       // Guarded by timerLock
    private long timerGeneration;                  // Guarded by timerLock

    private final LongAdder routedEntries = new LongAdder();
    private final LongAdder rewrittenEntries = new LongAdder();
    private final LongAdder failedEntries = new LongAdder();
    private final LongAdder recoveredBuckets = new LongAdder();

    public TopicDelayRouter(PersistentTopic topic, PulsarService pulsar) {
        this.topic = topic;
        this.businessLedger = topic.getManagedLedger();
        this.mlFactory = pulsar.getDefaultManagedLedgerFactory();
        this.bookKeeper = pulsar.getBookKeeperClient();
        ServiceConfiguration config = pulsar.getConfig();
        this.ensembleSize = config.getManagedLedgerDefaultEnsembleSize();
        this.writeQuorum = config.getManagedLedgerDefaultWriteQuorum();
        this.ackQuorum = config.getManagedLedgerDefaultAckQuorum();
        this.bucketConfig = new ManagedLedgerConfig()
                .setEnsembleSize(ensembleSize)
                .setWriteQuorumSize(writeQuorum)
                .setAckQuorumSize(ackQuorum);
        this.tickTimeMillis = Math.max(100, config.getDelayedDeliveryTickTimeMillis());
        this.executor = pulsar.getExecutor();
        // The raw topic name carries a "persistent://" scheme whose "//" would create an empty
        // (illegal) path segment in the metadata store — use the scheme-free encoding instead.
        this.bucketNamePrefix = BUCKET_NAME_PREFIX
                + TopicName.get(topic.getName()).getPersistenceNamingEncoding() + "/";
        String state = businessLedger.getProperties().get(REGISTRY_PROPERTY);
        if (state == null) {
            recoveryReady.complete(null); // fresh topic, nothing routed yet
        } else {
            attemptRecovery(state);
        }
    }

    // --------------------------------------------------------------------------------------------
    // Recovery
    // --------------------------------------------------------------------------------------------

    /**
     * Appends are gated on this future until recovery finishes (or the topic is fresh): otherwise
     * a racing first publish could allocate a bucket sequence that collides with a recovered one
     * and leave two bucket objects sharing one managed ledger.
     */
    private final CompletableFuture<Void> recoveryReady = new CompletableFuture<>();

    /**
     * Rebuilds from the registry: reopens every bucket, restores its sealed state, applies the
     * checkpointed drained-through bucket keys and rebuilds the in-memory index by scanning the
     * bucket managed ledgers. The scan skips whole 512ms buckets already covered by a bucket's
     * watermark, so the crash duplicate window is one index bucket wide. A failed attempt is
     * retried in the background — the delay storage must not stall on one transient read error.
     */
    private void attemptRecovery(String state) {
        doRecover(state).whenComplete((__, ex) -> {
            if (ex == null) {
                recoveryReady.complete(null);
            } else {
                log.warn().attr("topic", topic.getName()).exceptionMessage(ex)
                        .log("Failed to recover the delay-routing buckets; retrying in 5s");
                executor.schedule(() -> attemptRecovery(state), 5, TimeUnit.SECONDS);
            }
        });
    }

    private CompletableFuture<Void> doRecover(String state) {
        Registry registry = Registry.parse(state);
        return loadCheckpoints(registry.checkpointLedgerId).thenCompose(watermarks -> {
            List<CompletableFuture<Void>> opens = new ArrayList<>();
            for (long seq : registry.allBuckets()) {
                long drainedThrough = watermarks.getOrDefault(seq, 0L);
                boolean sealed = registry.sealed.contains(seq);
                opens.add(openBucket(seq).thenCompose(bucket -> {
                    buckets.put(seq, bucket);
                    bucket.drainedThroughBucketTs = drainedThrough;
                    bucket.sealed = sealed;
                    recoveredBuckets.increment();
                    return scanBucket(bucket, drainedThrough);
                }));
            }
            return CompletableFuture.allOf(opens.toArray(new CompletableFuture[0]));
        }).thenRun(() -> {
            activeSeq = registry.activeSeq;
            nextBucketSeq.set(registry.allBuckets().stream().max(Long::compareTo).orElse(0L));
            checkpointLedgerId = registry.checkpointLedgerId;
            long floor = Long.MAX_VALUE;
            for (DelayBucket bucket : buckets.values()) {
                floor = Math.min(floor, bucket.firstBucketTs());
            }
            nextDeliverAt.set(floor);
            updateTimer();
            // One immediate round: delivers anything already due without waiting a tick and
            // reclaims recovered buckets whose index came up empty (watermark-covered).
            runDrain();
        });
    }

    /** Loads {bucketSeq -> drainedThroughBucketTs} from the checkpoint ledger (takes the max). */
    private CompletableFuture<Map<Long, Long>> loadCheckpoints(long ledgerId) {
        Map<Long, Long> watermarks = new ConcurrentHashMap<>();
        if (ledgerId < 0) {
            return CompletableFuture.completedFuture(watermarks);
        }
        return openCheckpointRead(ledgerId).thenCompose(readHandle -> {
            long lastAddConfirmed = readHandle.getLastAddConfirmed();
            if (lastAddConfirmed < 0) {
                // The ledger was created but never appended to (e.g. the triggering record's
                // flush failed): nothing to load.
                return CompletableFuture.completedFuture(null);
            }
            return readHandle.readAsync(0, lastAddConfirmed).thenAccept(entries -> {
                    for (LedgerEntry e : entries) {
                        ByteBuf buf = e.getEntryBuffer();
                        try {
                            watermarks.merge(buf.readLong(), buf.readLong(), Math::max);
                        } finally {
                            e.close();
                        }
                    }
                });
        }).thenApply(__ -> watermarks);
    }

    /**
     * Rebuilds a bucket's index by scanning its managed ledger from the first entry; entries whose
     * 512ms bucket key is at or below the watermark are skipped (already delivered).
     */
    private CompletableFuture<Void> scanBucket(DelayBucket bucket, long drainedThrough) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        // Sequential per-entry walk: recovery is position-ordered, so the single-entry read
        // path is equivalent to a ranged read here (batched reads are a follow-up).
        List<Long> ledgerIds = new ArrayList<>(bucket.ledger.getLedgersInfo().keySet());
        scanLedgers(bucket, ledgerIds, 0, 0, drainedThrough, done);
        return done;
    }

    private void scanLedgers(DelayBucket bucket, List<Long> ledgerIds, int ledgerIdx, long entryId,
            long drainedThrough, CompletableFuture<Void> done) {
        if (closed.get() || ledgerIdx >= ledgerIds.size()) {
            done.complete(null);
            return;
        }
        long ledgerId = ledgerIds.get(ledgerIdx);
        long entries = bucket.ledger.getLedgersInfo().get(ledgerId).getEntries();
        if (entryId >= entries) {
            scanLedgers(bucket, ledgerIds, ledgerIdx + 1, 0, drainedThrough, done);
            return;
        }
        readEntry(bucket.ledger, PositionFactory.create(ledgerId, entryId))
                .thenAccept(entry -> {
                    ByteBuf buf = entry.getDataBuffer();
                    try {
                        long deliverAt = buf.readLong();
                        if (roundUp(deliverAt) > drainedThrough) {
                            bucket.addIndex(deliverAt, entry.getLedgerId(), entry.getEntryId());
                        }
                    } finally {
                        entry.release();
                    }
                    scanLedgers(bucket, ledgerIds, ledgerIdx, entryId + 1, drainedThrough, done);
                })
                .whenComplete((__, ex) -> {
                    if (ex != null && !done.isDone()) {
                        done.completeExceptionally(ex);
                    }
                });
    }

    // --------------------------------------------------------------------------------------------
    // Timer (modeled on AbstractDelayedDeliveryTracker.updateTimer)
    // --------------------------------------------------------------------------------------------

    /** Arms the timer if any routed entry is already due. */
    public void start() {
        updateTimer();
    }

    private void updateTimer() {
        long target = nextDeliverAt.get();
        synchronized (timerLock) {
            if (closed.get()) {
                return;
            }
            if (armedTimer != null) {
                if (target == currentTarget || currentTarget < target) {
                    return;
                }
                armedTimer.cancel(false);
            }
            if (target == Long.MAX_VALUE) {
                currentTarget = Long.MAX_VALUE;
                armedTimer = null;
                return;
            }
            long now = System.currentTimeMillis();
            long dueDelay = Math.max(0, target - now);
            long tickFloor = Math.max(0, lastFireAt + tickTimeMillis - now);
            currentTarget = target;
            long generation = ++timerGeneration;
            armedTimer = executor.schedule(() -> onTimer(generation),
                    Math.max(dueDelay, tickFloor), TimeUnit.MILLISECONDS);
        }
    }

    private void onTimer(long generation) {
        synchronized (timerLock) {
            if (closed.get() || generation != timerGeneration) {
                return;
            }
            armedTimer = null;
            currentTarget = Long.MAX_VALUE;
            lastFireAt = System.currentTimeMillis();
        }
        runDrain();
    }

    private void runDrain() {
        if (closed.get() || !drainInFlight.compareAndSet(false, true)) {
            return;
        }
        CompletableFuture<Void> round;
        try {
            round = rewriteDue();
        } catch (Throwable t) {
            drainInFlight.set(false);
            log.warn().attr("topic", topic.getName()).exceptionMessage(t)
                    .log("Failed to start a rewrite round; retried on the next tick");
            updateTimer();
            return;
        }
        round.whenComplete((__, ex) -> {
            drainInFlight.set(false);
            if (ex != null) {
                log.warn().attr("topic", topic.getName()).exceptionMessage(ex)
                        .log("Failed to rewrite due delayed entries; retried on the next tick");
            }
            updateTimer();
        });
    }

    // --------------------------------------------------------------------------------------------
    // Append path
    // --------------------------------------------------------------------------------------------

    /**
     * Routes a delayed message into the active bucket. Returns the bucket-managed-ledger position
     * as the producer-visible messageId.
     */
    public CompletableFuture<long[]> append(long deliverAt, ByteBuf headersAndPayload) {
        nextDeliverAt.accumulateAndGet(deliverAt, Math::min);
        updateTimer();
        return recoveryReady.thenCompose(__ -> activeBucket()).thenCompose(bucket -> {
            // The in-flight count keeps reclaim from deleting the bucket between this append's
            // durable write and its index insertion — otherwise the entry would be lost with
            // the deleted bucket.
            bucket.beginAppend();
            ByteBuf framed = Unpooled.buffer(8 + headersAndPayload.readableBytes());
            framed.writeLong(deliverAt);
            framed.writeBytes(headersAndPayload, headersAndPayload.readerIndex(),
                    headersAndPayload.readableBytes());
            return addEntry(bucket.ledger, framed)
                    .whenComplete((__, ex) -> framed.release())
                    .thenApply(position -> {
                        bucket.addIndex(deliverAt, position.getLedgerId(), position.getEntryId());
                        return position;
                    })
                    .whenComplete((position, ex) -> {
                        bucket.endAppend();
                        if (ex == null) {
                            appendVersion.incrementAndGet();
                            routedEntries.increment();
                            maybeSeal(bucket);
                        }
                    })
                    .thenApply(position -> new long[]{position.getLedgerId(), position.getEntryId()});
        });
    }

    private CompletableFuture<DelayBucket> activeBucket() {
        DelayBucket bucket = activeSeq >= 0 ? buckets.get(activeSeq) : null;
        if (bucket != null) {
            return CompletableFuture.completedFuture(bucket);
        }
        CompletableFuture<DelayBucket> pending = pendingCreate;
        if (pending != null) {
            return pending;
        }
        synchronized (this) {
            bucket = activeSeq >= 0 ? buckets.get(activeSeq) : null;
            if (bucket != null) {
                return CompletableFuture.completedFuture(bucket);
            }
            pending = pendingCreate;
            if (pending != null) {
                return pending;
            }
            // The creation chain can complete inline (e.g. in tests with synchronous doubles),
            // so the cleanup must run after this assignment — otherwise the stale completed
            // future would survive and later appends would target the sealed bucket.
            CompletableFuture<DelayBucket> create = createBucket();
            pendingCreate = create;
            create.whenComplete((__, ex) -> {
                if (pendingCreate == create) {
                    pendingCreate = null;
                }
            });
            return create;
        }
    }

    /** Registry (durable) first, then open the managed ledger, then publish the bucket. */
    private CompletableFuture<DelayBucket> createBucket() {
        long seq = nextBucketSeq.incrementAndGet();
        return updateRegistry(reg -> reg.withActive(seq))
                .thenCompose(__ -> openBucket(seq))
                .thenApply(bucket -> {
                    buckets.put(seq, bucket);
                    activeSeq = seq;
                    return bucket;
                });
    }

    private CompletableFuture<DelayBucket> openBucket(long seq) {
        CompletableFuture<DelayBucket> future = new CompletableFuture<>();
        mlFactory.asyncOpen(bucketName(seq), bucketConfig, new AsyncCallbacks.OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                future.complete(new DelayBucket(seq, ledger));
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null, null);
        return future;
    }

    /** Seals a bucket once it exceeds the entry cap; the next append creates a fresh bucket. */
    private void maybeSeal(DelayBucket bucket) {
        if (!bucket.trySeal(bucketMaxEntries)) {
            return;
        }
        activeSeq = -1;
        updateRegistry(reg -> reg.withSealed(bucket.seq))
                .whenComplete((__, ex) -> {
                    if (ex != null) {
                        log.warn().attr("topic", topic.getName()).attr("bucket", bucket.seq)
                                .exceptionMessage(ex)
                                .log("Failed to record the sealed bucket in the registry;"
                                        + " it stays active until the next seal succeeds");
                    }
                });
    }

    // --------------------------------------------------------------------------------------------
    // Drain path
    // --------------------------------------------------------------------------------------------

    /**
     * Drains the due 512ms buckets across all buckets in {@code (bucketTs, seq)} order, rewrites
     * every entry directly to the business ledger, then advances and checkpoints the per-bucket
     * drained-through key. Failed rewrites freeze the watermark at the last fully successful key
     * and their entries re-enter the index — at-least-once, duplicates bounded by one bucket.
     */
    public synchronized CompletableFuture<Void> rewriteDue() {
        if (closed.get()) {
            return CompletableFuture.completedFuture(null);
        }
        long version = appendVersion.get();
        long cutoff = System.currentTimeMillis();
        AtomicLong floor = new AtomicLong(Long.MAX_VALUE);

        List<CompletableFuture<Void>> rounds = new ArrayList<>();
        buckets.values().stream()
                .sorted(Comparator.comparingLong((DelayBucket b) -> b.firstBucketTs())
                        .thenComparingLong(b -> b.seq))
                .forEach(bucket -> {
                    long first = bucket.firstBucketTs();
                    if (first > cutoff) {
                        // A recovered bucket whose index came up empty (everything already
                        // covered by its checkpoint watermark) is only ever seen on this path.
                        maybeReclaim(bucket);
                        floor.accumulateAndGet(first, Math::min);
                        return;
                    }
                    rounds.add(drainBucket(bucket, cutoff, floor));
                });

        CompletableFuture<Void> done = rounds.isEmpty()
                ? CompletableFuture.completedFuture(null)
                : CompletableFuture.allOf(rounds.toArray(new CompletableFuture[0]));
        return done.whenComplete((__, ex) -> {
            if (ex != null) {
                nextDeliverAt.accumulateAndGet(cutoff + 1, Math::min);
            } else {
                recomputeFloor(version, cutoff, floor.get());
            }
        });
    }

    private CompletableFuture<Void> drainBucket(DelayBucket bucket, long cutoff, AtomicLong floor) {
        List<Popped> popped = new ArrayList<>();
        long fullyDrainedThrough;
        synchronized (bucket) {
            int budget = DRAIN_MAX_BATCH;
            long lastFullKey = bucket.drainedThroughBucketTs;
            while (!bucket.index.isEmpty()) {
                long ts = bucket.index.firstLongKey();
                if (ts > cutoff || budget <= 0) {
                    break;
                }
                Long2ObjectRBTreeMap<LongBitmap> byLedger = bucket.index.get(ts);
                for (var entry : byLedger.long2ObjectEntrySet()) {
                    long ledgerId = entry.getLongKey();
                    budget -= entry.getValue().drainTo(budget, entryId ->
                            popped.add(new Popped(ts, ledgerId, entryId)));
                    if (budget <= 0) {
                        break;
                    }
                }
                if (budget > 0) {
                    // The whole 512ms key was consumed: drop it and advance the guarantee.
                    bucket.index.remove(ts);
                    lastFullKey = ts;
                } else {
                    // Batch cap hit mid-key: the key keeps its remainder for the next round.
                    break;
                }
            }
            fullyDrainedThrough = lastFullKey;
        }

        if (popped.isEmpty()) {
            floor.accumulateAndGet(bucket.firstBucketTs(), Math::min);
            return CompletableFuture.completedFuture(null);
        }

        List<CompletableFuture<Void>> writes = new ArrayList<>();
        for (Popped pop : popped) {
            writes.add(readEntry(bucket.ledger,
                            PositionFactory.create(pop.ledgerId, pop.entryId))
                    .thenCompose(this::stripHeader)
                    .thenCompose(this::rewriteToBusinessLedger));
        }
        return CompletableFuture.allOf(writes.toArray(new CompletableFuture[0]))
                .handle((__, ex) -> null) // failures handled per-entry below
                .thenCompose(__ -> {
                    // Entries whose write failed (or that sit beyond the first failure, which the
                    // allOf hides) re-enter the index: the watermark freezes at the contiguous
                    // successful prefix and the tail is retried (bounded duplicates).
                    List<Popped> failed = new ArrayList<>();
                    for (int i = 0; i < writes.size(); i++) {
                        if (writes.get(i).isCompletedExceptionally()) {
                            failed.add(popped.get(i));
                        }
                    }
                    long watermark = failed.isEmpty()
                            ? fullyDrainedThrough
                            : contiguousPrefixKey(popped, writes);
                    synchronized (bucket) {
                        for (Popped pop : failed) {
                            bucket.reinsert(pop);
                        }
                        bucket.drainedThroughBucketTs = Math.max(bucket.drainedThroughBucketTs, watermark);
                    }
                    floor.accumulateAndGet(bucket.firstBucketTs(), Math::min);
                    if (!failed.isEmpty()) {
                        failedEntries.add(failed.size());
                        floor.accumulateAndGet(cutoff + 1, Math::min);
                    } else {
                        rewrittenEntries.add(popped.size());
                        checkpoint(bucket.seq, bucket.drainedThroughBucketTs);
                        maybeReclaim(bucket);
                    }
                    return CompletableFuture.completedFuture(null);
                });
    }

    /** The highest fully-successful key prefix given the per-write outcomes. */
    private static long contiguousPrefixKey(List<Popped> popped, List<CompletableFuture<Void>> writes) {
        long watermark = Long.MIN_VALUE;
        for (int i = 0; i < writes.size(); i++) {
            if (writes.get(i).isCompletedExceptionally()) {
                break;
            }
            watermark = popped.get(i).bucketTs;
        }
        return watermark == Long.MIN_VALUE ? 0 : watermark;
    }

    /** Rewrites the drained body directly to the business ledger (no routing, no dedup). */
    private CompletableFuture<Void> rewriteToBusinessLedger(ByteBuf body) {
        if (body == null) { // corrupt entry skipped by stripHeader
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        businessLedger.asyncAddEntry(body.duplicate(), new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                future.complete(null);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future.whenComplete((__, ex) -> body.release());
    }

    /** Deletes a fully drained, sealed bucket: registry (durable) first, then the managed ledger. */
    private void maybeReclaim(DelayBucket bucket) {
        if (!bucket.readyToReclaim()) {
            return;
        }
        buckets.remove(bucket.seq);
        updateRegistry(reg -> reg.withoutBucket(bucket.seq)).whenComplete((__, ex) -> {
            mlFactory.asyncDelete(bucketName(bucket.seq), new AsyncCallbacks.DeleteLedgerCallback() {
                @Override
                public void deleteLedgerComplete(Object ctx) {
                    // reclaimed
                }

                @Override
                public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                    log.warn().attr("bucket", bucket.seq).exceptionMessage(exception)
                            .log("Failed to delete a drained delay bucket;"
                                    + " it is unreferenced and leaks until the next restart");
                }
            }, null);
        });
    }

    /**
     * Raises the next-due floor to what a completed round knows. A durable append that raced the
     * round (version changed) can only lower the floor to {@code cutoff + 1}: a racing append's
     * deliverAt is past the cutoff, so the timer fires no later than that append's due time.
     */
    private void recomputeFloor(long version, long cutoff, long drainedFloor) {
        for (;;) {
            long current = nextDeliverAt.get();
            long target = appendVersion.get() == version
                    ? drainedFloor
                    : Math.min(Math.max(current, cutoff + 1), drainedFloor);
            if (current == target || nextDeliverAt.compareAndSet(current, target)) {
                return;
            }
        }
    }

    // --------------------------------------------------------------------------------------------
    // Checkpoint ledger
    // --------------------------------------------------------------------------------------------

    /** The watermark that triggered the checkpoint-ledger creation, flushed once it exists. */
    private volatile long[] pendingCheckpointRecord;

    /**
     * Appends {bucketSeq, drainedThroughBucketTs} to the checkpoint ledger (best effort). The
     * record that triggers the ledger's creation is held and flushed right after the creation, so
     * the first drained bucket does not lose its watermark.
     */
    private void checkpoint(long seq, long drainedThroughBucketTs) {
        WriteHandle handle = checkpointHandle;
        if (handle == null) {
            pendingCheckpointRecord = new long[]{seq, drainedThroughBucketTs};
            ensureCheckpointLedger();
            return;
        }
        ByteBuf record = Unpooled.buffer(16);
        record.writeLong(seq);
        record.writeLong(drainedThroughBucketTs);
        handle.appendAsync(record).whenComplete((entryId, ex) -> {
            record.release();
            if (ex != null) {
                log.warn().attr("bucket", seq).exceptionMessage(ex)
                        .log("Failed to checkpoint the drain watermark;"
                                + " a restart duplicates from the previous checkpoint");
            }
        });
    }

    private synchronized void ensureCheckpointLedger() {
        if (checkpointHandle != null || checkpointCreating || closed.get()) {
            return;
        }
        checkpointCreating = true;
        long supersededLedgerId = checkpointLedgerId;
        bookKeeper.newCreateLedgerOp()
                .withEnsembleSize(ensembleSize).withWriteQuorumSize(writeQuorum)
                .withAckQuorumSize(ackQuorum)
                .withDigestType(DigestType.CRC32C).withPassword(new byte[0])
                .execute()
                .thenCompose(writeHandle -> {
                    checkpointHandle = writeHandle;
                    checkpointLedgerId = writeHandle.getId();
                    return updateRegistry(reg -> reg.withCheckpointLedger(checkpointLedgerId))
                            .thenApply(__ -> {
                                // A restart creates a fresh checkpoint ledger (a recovery open
                                // fences the old one); the superseded ledger is now garbage.
                                if (supersededLedgerId >= 0 && supersededLedgerId != checkpointLedgerId) {
                                    bookKeeper.newDeleteLedgerOp().withLedgerId(supersededLedgerId)
                                            .execute().whenComplete((___, ex) -> {
                                                if (ex != null) {
                                                    log.warn().attr("ledgerId", supersededLedgerId)
                                                            .log("Failed to delete the superseded"
                                                                    + " checkpoint ledger; it leaks");
                                                }
                                            });
                                }
                                return writeHandle;
                            });
                })
                .whenComplete((writeHandle, ex) -> {
                    checkpointCreating = false;
                    if (ex != null) {
                        checkpointHandle = null;
                        log.warn().exceptionMessage(ex)
                                .log("Failed to create the checkpoint ledger;"
                                        + " watermarks stay in memory until the next attempt");
                    } else {
                        long[] pending = pendingCheckpointRecord;
                        if (pending != null) {
                            checkpoint(pending[0], pending[1]);
                        }
                    }
                });
    }

    private CompletableFuture<ReadHandle> openCheckpointRead(long ledgerId) {
        return bookKeeper.newOpenLedgerOp().withLedgerId(ledgerId)
                .withDigestType(DigestType.CRC32C).withPassword(new byte[0]).execute();
    }

    // --------------------------------------------------------------------------------------------
    // Managed-ledger plumbing
    // --------------------------------------------------------------------------------------------

    private CompletableFuture<Position> addEntry(ManagedLedger ledger, ByteBuf framed) {
        CompletableFuture<Position> future = new CompletableFuture<>();
        ledger.asyncAddEntry(framed, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                future.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private CompletableFuture<Entry> readEntry(ManagedLedger ledger, Position position) {
        CompletableFuture<Entry> future = new CompletableFuture<>();
        ledger.asyncReadEntry(position, new AsyncCallbacks.ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                future.complete(entry);
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    /**
     * Drops the 8-byte deliverAt frame header, returning the original headers+payload. A
     * corrupt entry shorter than the header cannot carry a message: it is skipped (a
     * retry loop could never fix it) and counted as failed.
     */
    private CompletableFuture<ByteBuf> stripHeader(Entry entry) {
        ByteBuf buf = entry.getDataBuffer();
        if (buf.readableBytes() < 8) {
            log.error().attr("ledgerId", entry.getLedgerId()).attr("entryId", entry.getEntryId())
                    .log("Corrupt delay-storage entry shorter than the frame header; skipped");
            entry.release();
            failedEntries.increment();
            return CompletableFuture.completedFuture(null);
        }
        buf.skipBytes(8);
        ByteBuf body = buf.retainedSlice();
        entry.release();
        return CompletableFuture.completedFuture(body);
    }

    // --------------------------------------------------------------------------------------------
    // Registry
    // --------------------------------------------------------------------------------------------

    private String bucketName(long seq) {
        return bucketNamePrefix + seq;
    }

    /** Applies the mutation to the registry durable, then returns the applied state. */
    private synchronized CompletableFuture<Registry> updateRegistry(java.util.function.UnaryOperator<Registry> mutation) {
        Registry current = Registry.parse(businessLedger.getProperties()
                .getOrDefault(REGISTRY_PROPERTY, Registry.INITIAL));
        Registry next = mutation.apply(current);
        CompletableFuture<Registry> future = new CompletableFuture<>();
        businessLedger.asyncSetProperty(REGISTRY_PROPERTY, next.encode(),
                new AsyncCallbacks.UpdatePropertiesCallback() {
                    @Override
                    public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                        future.complete(next);
                    }

                    @Override
                    public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                        future.completeExceptionally(exception);
                    }
                }, null);
        return future;
    }

    /** "active=<seq>;sealed=<csv>;ckpt=<id>" — the bucket registry, the only recovery anchor. */
    static final class Registry {
        static final String INITIAL = "active=-1;sealed=;ckpt=-1";
        final long activeSeq;
        final List<Long> sealed;
        final long checkpointLedgerId;

        Registry(long activeSeq, List<Long> sealed, long checkpointLedgerId) {
            this.activeSeq = activeSeq;
            this.sealed = sealed;
            this.checkpointLedgerId = checkpointLedgerId;
        }

        static Registry parse(String value) {
            long active = -1;
            List<Long> sealed = new ArrayList<>();
            long ckpt = -1;
            for (String part : value.split(";")) {
                if (part.startsWith("active=")) {
                    active = Long.parseLong(part.substring(7));
                } else if (part.startsWith("sealed=")) {
                    String csv = part.substring(7);
                    if (!csv.isEmpty()) {
                        for (String s : csv.split(",")) {
                            sealed.add(Long.parseLong(s));
                        }
                    }
                } else if (part.startsWith("ckpt=")) {
                    ckpt = Long.parseLong(part.substring(5));
                }
            }
            return new Registry(active, sealed, ckpt);
        }

        String encode() {
            StringBuilder sb = new StringBuilder("active=").append(activeSeq).append(";sealed=");
            for (int i = 0; i < sealed.size(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append(sealed.get(i));
            }
            return sb.append(";ckpt=").append(checkpointLedgerId).toString();
        }

        List<Long> allBuckets() {
            // A crash between a seal and the next bucket creation leaves the sealed bucket
            // also registered as active: dedupe, or recovery would open it twice and split
            // its index across two bucket objects.
            List<Long> all = new ArrayList<>(sealed);
            if (activeSeq >= 0 && !sealed.contains(activeSeq)) {
                all.add(activeSeq);
            }
            return all;
        }

        Registry withActive(long seq) {
            List<Long> next = new ArrayList<>(sealed);
            if (activeSeq >= 0 && activeSeq != seq) {
                next.add(activeSeq);
            }
            return new Registry(seq, next, checkpointLedgerId);
        }

        Registry withSealed(long seq) {
            List<Long> next = new ArrayList<>(sealed);
            if (!next.contains(seq)) {
                next.add(seq);
            }
            return new Registry(activeSeq, next, checkpointLedgerId);
        }

        Registry withoutBucket(long seq) {
            List<Long> next = new ArrayList<>(sealed);
            next.remove(seq);
            return new Registry(activeSeq == seq ? -1 : activeSeq, next, checkpointLedgerId);
        }

        Registry withCheckpointLedger(long ledgerId) {
            return new Registry(activeSeq, sealed, ledgerId);
        }
    }

    // --------------------------------------------------------------------------------------------
    // Lifecycle
    // --------------------------------------------------------------------------------------------

    /** Strict round-up to the 512ms bucket key: never delivers early. */
    static long roundUp(long deliverAt) {
        long rounded = deliverAt + (GRANULARITY_MS - 1);
        if (rounded < deliverAt) {
            return Long.MAX_VALUE;
        }
        return (rounded >> GRANULARITY_BITS) << GRANULARITY_BITS;
    }

    /**
     * Closes the router on topic unload: the timer stops and the bucket managed ledgers close, but
     * the buckets, the registry and the checkpoints stay — the next owner recovers from them.
     */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            synchronized (timerLock) {
                if (armedTimer != null) {
                    armedTimer.cancel(false);
                    armedTimer = null;
                }
                currentTarget = Long.MAX_VALUE;
            }
            WriteHandle handle = checkpointHandle;
            if (handle != null) {
                checkpointHandle = null;
                handle.closeAsync().whenComplete((__, ex) -> {
                    if (ex != null) {
                        log.warn().exceptionMessage(ex)
                                .log("Failed to close the checkpoint ledger on unload");
                    }
                });
            }
            for (DelayBucket bucket : buckets.values()) {
                bucket.ledger.asyncClose(new AsyncCallbacks.CloseCallback() {
                    @Override
                    public void closeComplete(Object ctx) {
                    }

                    @Override
                    public void closeFailed(ManagedLedgerException exception, Object ctx) {
                        log.warn().attr("bucket", bucket.seq).exceptionMessage(exception)
                                .log("Failed to close a delay bucket on unload");
                    }
                }, null);
            }
            buckets.clear();
        }
    }

    /** Deletes the whole delay storage on topic deletion (registry dies with the topic ledger). */
    public void delete() {
        List<Long> seqs = new ArrayList<>(buckets.keySet());
        buckets.clear();
        for (long seq : seqs) {
            mlFactory.asyncDelete(bucketName(seq), new AsyncCallbacks.DeleteLedgerCallback() {
                @Override
                public void deleteLedgerComplete(Object ctx) {
                }

                @Override
                public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                    log.warn().attr("bucket", seq).exceptionMessage(exception)
                            .log("Failed to delete a delay bucket on topic deletion;"
                                    + " it is unreferenced and leaks");
                }
            }, null);
        }
        long checkpoint = checkpointLedgerId;
        if (checkpoint >= 0) {
            bookKeeper.newDeleteLedgerOp().withLedgerId(checkpoint).execute()
                    .whenComplete((__, ex) -> {
                        if (ex != null) {
                            log.warn().attr("ledgerId", checkpoint).exceptionMessage(ex)
                                    .log("Failed to delete the checkpoint ledger on topic"
                                            + " deletion; it is unreferenced and leaks");
                        }
                    });
        }
        close();
    }

    // --------------------------------------------------------------------------------------------
    // Stats
    // --------------------------------------------------------------------------------------------

    long routedEntries() {
        return routedEntries.sum();
    }

    long rewrittenEntries() {
        return rewrittenEntries.sum();
    }

    long failedEntries() {
        return failedEntries.sum();
    }

    @VisibleForTesting
    void overrideBucketMaxEntriesForTest(int maxEntries) {
        this.bucketMaxEntries = maxEntries;
    }

    long recoveredBuckets() {
        return recoveredBuckets.sum();
    }

    /** One popped index entry within a drain round. */
    private record Popped(long bucketTs, long ledgerId, long entryId) {
    }

    /** One delay bucket: its managed ledger plus the time-bucketed bitmap index and watermark. */
    private static final class DelayBucket {
        final long seq;
        final ManagedLedger ledger;
        /** bucketTs -> delayLedgerId -> entryId bitmap. Guarded by this. */
        final Long2ObjectRBTreeMap<Long2ObjectRBTreeMap<LongBitmap>> index =
                new Long2ObjectRBTreeMap<>();
        long minDeliverAt = Long.MAX_VALUE;
        long maxDeliverAt = Long.MIN_VALUE;
        /** Highest fully drained 512ms key whose rewrites are checkpoint-durable. */
        volatile long drainedThroughBucketTs;
        volatile boolean sealed;
        /** Appends that are durable but not yet indexed. Guarded by this. */
        private long inflightAppends;

        DelayBucket(long seq, ManagedLedger ledger) {
            this.seq = seq;
            this.ledger = ledger;
        }

        synchronized void addIndex(long deliverAt, long ledgerId, long entryId) {
            index.computeIfAbsent(roundUp(deliverAt), k -> new Long2ObjectRBTreeMap<>())
                    .computeIfAbsent(ledgerId, k -> LongBitmaps.create()).checkedAdd(entryId);
            minDeliverAt = Math.min(minDeliverAt, deliverAt);
            maxDeliverAt = Math.max(maxDeliverAt, deliverAt);
        }

        synchronized void reinsert(Popped pop) {
            index.computeIfAbsent(pop.bucketTs(), k -> new Long2ObjectRBTreeMap<>())
                    .computeIfAbsent(pop.ledgerId(), k -> LongBitmaps.create())
                    .checkedAdd(pop.entryId());
        }

        synchronized long firstBucketTs() {
            return index.isEmpty() ? Long.MAX_VALUE : index.firstLongKey();
        }

        synchronized void beginAppend() {
            inflightAppends++;
        }

        synchronized void endAppend() {
            inflightAppends--;
        }

        /**
         * Reclaim is decided atomically against the index and the in-flight appends: a bucket
         * with a durable-but-unindexed append must survive, or that entry would be deleted
         * with the bucket.
         */
        synchronized boolean readyToReclaim() {
            return sealed && index.isEmpty() && inflightAppends == 0
                    && drainedThroughBucketTs >= roundUp(maxDeliverAt);
        }

        boolean trySeal(int maxEntries) {
                if (sealed || ledger.getNumberOfEntries() < maxEntries) {
                return false;
            }
            sealed = true;
            return true;
        }
    }
}
