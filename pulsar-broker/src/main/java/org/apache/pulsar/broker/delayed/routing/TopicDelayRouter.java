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

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import it.unimi.dsi.fastutil.longs.Long2ObjectRBTreeMap;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.UnaryOperator;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;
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
import org.apache.bookkeeper.mledger.util.StatsBuckets;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.FutureUtil;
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
 * <li><b>Drain</b>: pops whole 512ms buckets (buckets are enumerated in {@code (bucketTs, seq)}
 * order but drained concurrently, so no global deliver-at ordering is promised), reads the bodies
 * through coalesced range reads when the storage supports them, and rewrites them <b>directly</b>
 * to the business managed ledger (bypassing {@code publishMessage}: no routing re-check, no
 * dedup). Rewritten metadata has its {@code deliverAtTime} stripped. The per-bucket
 * drained-through bucket key is checkpointed to a small raw-BK ledger only after the rewrites it
 * covers are durable — at-least-once with a bounded duplicate window of one 512ms bucket.</li>
 * </ul>
 *
 * <p>Deferred by design (follow-up phases, see the design doc): index segment persistence and
 * lazy loading, far-future dormancy, long-tail compaction, and read-amplification upgrades.
 */
@CustomLog
public final class TopicDelayRouter implements AutoCloseable {

    /** Index bucket granularity: 512ms (power of two), decoupled from the tick. */
    static final int GRANULARITY_BITS = 9;
    static final long GRANULARITY_MS = 1L << GRANULARITY_BITS;

    /**
     * Managed-ledger property holding the bucket registry, shaped as
     * {@code active=<seq>;sealed=<csv>;ckpt=<id>}.
     */
    public static final String REGISTRY_PROPERTY = "pulsar.delay-routing.state";

    /** Bucket managed-ledger name prefix — a non-topic root, never listed by topic tooling. */
    static final String BUCKET_NAME_PREFIX = "pulsar/delay/";

    /** Upper bound of entries popped per bucket in one drain round. */
    static final int DRAIN_MAX_BATCH = 1000;

    /**
     * Soft cap on the bodies the read-ahead cache retains. A key whose bodies exceed it is read
     * but not cached (the drain reads it as usual), bounding the cache to roughly one drain batch.
     */
    static final long PREFETCH_MAX_BYTES = 4L * 1024 * 1024;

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

    /** Maximum entry-id gap coalesced into one range read during a drain. */
    private final int readCoalesceMaxGap;

    /** How far before the earliest due key to warm the read-ahead cache; <= 0 disables it. */
    private final long prefetchLeadMillis;

    /** The shared wheel's granularity, used as the minimum prefetch lead (it cannot wake finer). */
    private final long hostTickMillis;

    /** Interval of the delay-domain producer-sequence flush (aligned with the checkpoint cadence). */
    private final long checkpointIntervalMillis;

    /** Precomputed bucket-name prefix (scheme-free persistence encoding — a valid ML name). */
    private final String bucketNamePrefix;

    /** Seal thresholds for the active bucket (entries / total bytes / age). */
    private int bucketMaxEntries;
    private long bucketMaxBytes;
    private long bucketMaxAgeMillis;

    /** Live/total ratio below which a sealed bucket's remaining long tail is compacted; 0 disables. */
    private final double compactionMinAliveRatio;

    /**
     * Soft cap on the number of entries kept in the in-memory index. Sealed buckets that are not
     * yet due are spilled back to their bucket ledger (the durable index source) and scanned again
     * on demand when they approach due; 0 keeps every index resident.
     */
    private final int maxInMemoryIndexEntries;

    /** True while one bucket is being compacted; compaction is single-flight. Guarded by this. */
    private boolean compactionInFlight;
    /** Target opened by the in-flight compaction (not yet in {@link #buckets}). Guarded by this. */
    private DelayBucket compactionTarget;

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

    /**
     * {@link #appendVersion} observed at the last memory-cap check, starting at -1 so the first
     * round always checks. The cap scan is skipped when no append grew the index and nothing was
     * drained, keeping an idle topic from re-summing its index on every tick.
     */
    private final AtomicLong lastIndexCapCheckVersion = new AtomicLong(-1);

    /**
     * Routed appends submitted but not yet durable. A drain round that overlaps one of these must
     * not raise {@link #nextDeliverAt} past it — the durable completion re-arms the timer anyway,
     * but keeping the floor low here avoids a one-tick stall between the two events.
     */
    private final AtomicLong inflightAppends = new AtomicLong();

    /**
     * Bytes appended to the delay storage whose rewrite to the business ledger has not succeeded
     * yet. Pending delayed messages are invisible to the subscription backlog; this counter lets
     * topic stats/quota account for them.
     */
    private final AtomicLong pendingDelayedBytes = new AtomicLong();

    /**
     * The drain round currently executing (or a completed placeholder); updated under {@code this}
     * together with the {@link #drainInFlight} flag so an unload can wait for it consistently.
     */
    private CompletableFuture<Void> currentRound = CompletableFuture.completedFuture(null);

    /**
     * Authoritative registry state. The managed-ledger property is only its durable copy: reads
     * under {@link #registryLock} never go back to the ledger (whose {@code asyncSetProperty}
     * only publishes the new map on durable success, so a stale re-read loses concurrent
     * mutations). Durable writes are serialized through {@link #registryWriteChain}.
     */
    private final Object registryLock = new Object();
    private Registry registryState;                                    // Guarded by registryLock
    private CompletableFuture<Void> registryWriteChain =                // Guarded by registryLock
            CompletableFuture.completedFuture(null);
    private volatile boolean registryDirty;

    /**
     * Delay-domain producer sequencing. Delayed sends bypass the business-ledger deduplication, so
     * a producer retry after a lost ack would land the same message twice in the delay storage.
     * The router keeps the last sequence accepted per producer and suppresses repeats.
     */
    private final Object dedupLock = new Object();
    private final Map<String, ProducerSeqState> producerSeqs = new HashMap<>(); // Guarded by dedupLock
    /** Producer names whose last sequence advanced since the last checkpoint flush. */
    private final Set<String> dedupDirty = new HashSet<>();                     // Guarded by dedupLock
    private boolean dedupFlushScheduled;                                        // Guarded by dedupLock

    /** Marker that prefixes a dedup record in the checkpoint ledger (watermarks stay 16 raw bytes). */
    private static final byte DEDUP_RECORD_MARKER = (byte) 0xFF;

    /**
     * Read-ahead cache: entries of the earliest due key read before the drain pops them. Guarded
     * by {@link #prefetchLock}; the drain moves entries out of the cache when it pops them.
     */
    private final Object prefetchLock = new Object();
    private final Map<Long, Map<Long, Entry>> prefetched = new HashMap<>(); // Guarded by prefetchLock
    private CompletableFuture<Void> prefetchInFlight;                       // Guarded by prefetchLock
    private long prefetchTarget = Long.MAX_VALUE;                           // Guarded by prefetchLock
    private long prefetchGeneration;                                        // Guarded by prefetchLock

    private final Timer hostTimer;
    private final Object timerLock = new Object();
    /** Whether the armed timer is the prefetch lead wake rather than the due wake. */
    private boolean armedIsPrefetchWake;           // Guarded by timerLock
    private Timeout armedTimer;                    // Guarded by timerLock
    private long currentTarget = Long.MAX_VALUE;   // Guarded by timerLock
    private long lastFireAt;                       // Guarded by timerLock
    private long timerGeneration;                  // Guarded by timerLock

    private final LongAdder routedEntries = new LongAdder();
    private final LongAdder rewrittenEntries = new LongAdder();
    private final LongAdder failedEntries = new LongAdder();
    private final LongAdder recoveredBuckets = new LongAdder();
    /** Range reads issued by the coalesced drain path. */
    private final LongAdder rangeReads = new LongAdder();
    /** Bytes read by range reads, including the holes skipped between coalesced entries. */
    private final LongAdder rangeReadBytes = new LongAdder();
    /** Of {@link #rangeReadBytes}, the bytes of entries actually due and rewritten. */
    private final LongAdder rangeUsefulBytes = new LongAdder();
    /** Due entries read through range reads (the coalesced path only). */
    private final LongAdder rangeUsefulEntries = new LongAdder();
    /** Bytes appended to the delay storage (framed: 8-byte deliverAt + headers and payload). */
    private final LongAdder routedBytes = new LongAdder();
    /** Bytes written back to the business ledger. */
    private final LongAdder rewrittenBytes = new LongAdder();
    /** Long-tail compaction events (phase P4). */
    private final LongAdder compactionEvents = new LongAdder();

    /** Delivery-lag histogram boundaries in milliseconds (rewrite time minus deliverAt). */
    static final long[] DELIVERY_LAG_BOUNDARIES = new long[]{50, 100, 500, 1_000, 5_000, 30_000, 60_000};
    private final StatsBuckets deliveryLagMs = new StatsBuckets(DELIVERY_LAG_BOUNDARIES);
    /** Guards {@link StatsBuckets#snapshot()}, which is not safe against concurrent snapshots. */
    private final Object statsLock = new Object();

    // Metric names: intentionally topic-level and independent of the metric backend.
    static final String METRIC_ROUTE_IN_TOTAL = "pulsar_delay_route_in_total";
    static final String METRIC_ROUTE_IN_BYTES_TOTAL = "pulsar_delay_route_in_bytes_total";
    static final String METRIC_ROUTE_DRAIN_TOTAL = "pulsar_delay_route_drain_total";
    static final String METRIC_ROUTE_DRAIN_BYTES_TOTAL = "pulsar_delay_route_drain_bytes_total";
    static final String METRIC_WRITE_AMPLIFICATION = "pulsar_delay_write_amplification";
    static final String METRIC_DELIVERY_LAG_MS = "pulsar_delay_delivery_lag_ms";
    static final String METRIC_READ_COALESCE_RATIO = "pulsar_delay_read_coalesce_ratio";
    static final String METRIC_READ_AMPLIFICATION = "pulsar_delay_read_amplification";
    static final String METRIC_ACTIVE_LEDGERS = "pulsar_delay_active_ledgers_total";
    static final String METRIC_IN_MEMORY_INDEX_ENTRIES = "pulsar_delay_in_memory_index_entries";
    static final String METRIC_BUCKET_ACTIVE = "pulsar_delay_bucket_active";
    static final String METRIC_BUCKET_SEALED = "pulsar_delay_bucket_sealed";
    static final String METRIC_BUCKET_COLD = "pulsar_delay_bucket_cold";
    static final String METRIC_WATERMARK_STALL_AGE_MS = "pulsar_delay_watermark_stall_age_ms";
    static final String METRIC_COMPACTION_EVENTS = "pulsar_delay_compaction_events_total";

    public TopicDelayRouter(PersistentTopic topic, PulsarService pulsar, Timer hostTimer) {
        this.topic = topic;
        this.hostTimer = hostTimer;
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
        // Config values <= 0 fall back to the documented defaults (also keeps mocks sane).
        this.bucketMaxEntries = positiveOr(config.getDelayedDeliveryWriteRoutingBucketMaxEntries(),
                500_000);
        this.bucketMaxBytes = positiveOr(config.getDelayedDeliveryWriteRoutingBucketMaxBytes(),
                128L * 1024 * 1024);
        this.bucketMaxAgeMillis = positiveOr(config.getDelayedDeliveryWriteRoutingBucketMaxAgeMillis(),
                300_000);
        this.readCoalesceMaxGap = positiveOr(config.getDelayedDeliveryWriteRoutingReadCoalesceMaxGap(), 8);
        this.prefetchLeadMillis = Math.max(0, config.getDelayedDeliveryWriteRoutingPrefetchLeadMillis());
        this.hostTickMillis = Math.max(1, config.getDelayedDeliveryTickTimeMillis());
        this.checkpointIntervalMillis =
                positiveOr(config.getDelayedDeliveryWriteRoutingCheckpointIntervalMillis(), 1000L);
        this.compactionMinAliveRatio =
                config.getDelayedDeliveryWriteRoutingCompactionMinAliveRatio();
        // 0 is a meaningful value here ("keep everything resident"): do not fall back to a default.
        this.maxInMemoryIndexEntries =
                config.getDelayedDeliveryWriteRoutingMaxInMemoryIndexEntries();
        this.executor = pulsar.getExecutor();
        // The raw topic name carries a "persistent://" scheme whose "//" would create an empty
        // (illegal) path segment in the metadata store — use the scheme-free encoding instead.
        this.bucketNamePrefix = BUCKET_NAME_PREFIX
                + TopicName.get(topic.getName()).getPersistenceNamingEncoding() + "/";
        String state = businessLedger.getProperties().get(REGISTRY_PROPERTY);
        if (state == null) {
            registryState = Registry.parse(Registry.INITIAL);
            recoveryReady.complete(null); // fresh topic, nothing routed yet
        } else {
            // Parse eagerly: a corrupt registry must fail the router construction (the caller
            // then falls back to the native path) instead of retrying recovery forever.
            registryState = Registry.parse(state);
            attemptRecovery(state);
        }
    }

    private static int positiveOr(int value, int fallback) {
        return value > 0 ? value : fallback;
    }

    private static long positiveOr(long value, long fallback) {
        return value > 0 ? value : fallback;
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
        if (closed.get()) {
            return;
        }
        doRecover(state).whenComplete((__, ex) -> {
            if (closed.get()) {
                // The router was closed while recovery was opening buckets: close what it
                // opened, or the managed ledgers are leaked until the factory is closed.
                closeRecoveredBuckets();
                return;
            }
            if (ex == null) {
                recoveryReady.complete(null);
            } else {
                // Close the partially opened buckets before retrying: a retry opens them again
                // and would otherwise leak the handles of the failed attempt.
                closeRecoveredBuckets();
                log.warn().attr("topic", topic.getName()).exceptionMessage(ex)
                        .log("Failed to recover the delay-routing buckets; retrying in 5s");
                if (!closed.get()) {
                    executor.schedule(() -> attemptRecovery(state), 5, TimeUnit.SECONDS);
                }
            }
        });
    }

    private CompletableFuture<Void> doRecover(String state) {
        Registry registry = Registry.parse(state);
        // A crash interrupted a compaction: the half-built target was never committed, so
        // discard it and clear the marker. The source bucket is opened below and its index is
        // rebuilt from scratch, so the next round re-migrates the long tail losslessly.
        CompletableFuture<Void> discardInterrupted = registry.compactingNew < 0
                ? CompletableFuture.completedFuture(null)
                : CompletableFuture.completedFuture(null).thenRun(() -> {
                    deleteBucketStorage(registry.compactingNew);
                    updateRegistry(reg -> reg.withoutCompacting());
                });
        return discardInterrupted
                .thenCompose(__ -> loadCheckpoints(registry.checkpointLedgerId))
                .thenCompose(watermarks -> {
            List<CompletableFuture<Void>> opens = new ArrayList<>();
            for (long seq : registry.allBuckets()) {
                long drainedThrough = watermarks.getOrDefault(seq, 0L);
                boolean sealed = registry.sealed.contains(seq);
                long[] meta = registry.sealedMeta.get(seq);
                opens.add(openBucket(seq).thenCompose(bucket -> {
                    buckets.put(seq, bucket);
                    bucket.drainedThroughBucketTs = drainedThrough;
                    bucket.sealed = sealed;
                    recoveredBuckets.increment();
                    if (sealed && meta != null) {
                        // The index was spilled to the bucket ledger before the unload. Keep it
                        // cold (metadata only) and scan it lazily once it approaches due, so
                        // recovery of a topic with many far-future buckets stays cheap.
                        bucket.restoreCold(meta[0], meta[1], meta[2]);
                        pendingDelayedBytes.addAndGet(meta[2]);
                        return CompletableFuture.completedFuture(null);
                    }
                    return scanBucket(bucket, drainedThrough);
                }));
            }
            return CompletableFuture.allOf(opens.toArray(new CompletableFuture[0]));
        }).thenRun(() -> {
            if (closed.get()) {
                closeRecoveredBuckets();
                return;
            }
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

    /** Records per checkpoint read window; bounds recovery memory. */
    private static final int CHECKPOINT_READ_BATCH = 1000;

    /** Loads {bucketSeq -> drainedThroughBucketTs} from the checkpoint ledger (takes the max). */
    private CompletableFuture<Map<Long, Long>> loadCheckpoints(long ledgerId) {
        Map<Long, Long> watermarks = new ConcurrentHashMap<>();
        if (ledgerId < 0) {
            return CompletableFuture.completedFuture(watermarks);
        }
        return openCheckpointRead(ledgerId).thenCompose(readHandle -> {
            long lastAddConfirmed = readHandle.getLastAddConfirmed();
            // The ledger was created but never appended to (e.g. the triggering record's flush
            // failed): nothing to load.
            CompletableFuture<Void> loaded = lastAddConfirmed < 0
                    ? CompletableFuture.completedFuture(null)
                    : readCheckpointRange(readHandle, 0, lastAddConfirmed, watermarks);
            // Always release the read handle: recovery may run again after a failed attempt.
            return loaded.whenComplete((__, ex) -> readHandle.closeAsync());
        }).thenApply(__ -> watermarks);
    }

    private CompletableFuture<Void> readCheckpointRange(ReadHandle handle, long from, long to,
            Map<Long, Long> watermarks) {
        if (from > to) {
            return CompletableFuture.completedFuture(null);
        }
        long end = Math.min(to, from + CHECKPOINT_READ_BATCH - 1);
        return handle.readAsync(from, end).thenCompose(entries -> {
            try (LedgerEntries batch = entries) {
                for (LedgerEntry entry : batch) {
                    ByteBuf buf = entry.getEntryBuffer();
                    try {
                        if (buf.readableBytes() >= 1
                                && buf.getByte(buf.readerIndex()) == DEDUP_RECORD_MARKER) {
                            readDedupRecord(buf);
                        } else if (buf.readableBytes() >= 16) {
                            watermarks.merge(buf.readLong(), buf.readLong(), Math::max);
                        }
                    } finally {
                        entry.close();
                    }
                }
            }
            return readCheckpointRange(handle, end + 1, to, watermarks);
        });
    }

    /** Reads a {@code [0xFF][nameLen:2][name][lastSeq:8]} dedup record from the checkpoint. */
    private void readDedupRecord(ByteBuf buf) {
        buf.readByte();
        int nameLength = buf.readUnsignedShort();
        byte[] nameBytes = new byte[nameLength];
        buf.readBytes(nameBytes);
        long sequenceId = buf.readLong();
        String producerName = new String(nameBytes, StandardCharsets.UTF_8);
        synchronized (dedupLock) {
            ProducerSeqState state =
                    producerSeqs.computeIfAbsent(producerName, k -> new ProducerSeqState());
            if (sequenceId > state.durableSeq) {
                state.durableSeq = sequenceId;
            }
        }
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
                    int length = buf.readableBytes();
                    try {
                        long deliverAt = buf.readLong();
                        if (roundUp(deliverAt) > drainedThrough) {
                            bucket.addIndex(deliverAt, entry.getLedgerId(), entry.getEntryId());
                            bucket.addPendingBytes(length);
                            pendingDelayedBytes.addAndGet(length);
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

    /**
     * Loads a cold bucket's index by scanning its ledger, rebuilding the exact per-entry byte
     * accounting. The stored registry estimate is subtracted first and replaced by the scanned
     * result; a failed scan discards the partial index and restores the estimate so the counters
     * stay whole and the next round retries.
     */
    private CompletableFuture<Void> ensureIndexLoaded(DelayBucket bucket) {
        CompletableFuture<Void> pending;
        long estimate;
        long estimateFirst;
        synchronized (bucket) {
            if (bucket.indexLoaded) {
                return CompletableFuture.completedFuture(null);
            }
            if (bucket.pendingLoad != null) {
                return bucket.pendingLoad;
            }
            pending = new CompletableFuture<>();
            bucket.pendingLoad = pending;
            estimate = bucket.pendingBytes;
            estimateFirst = bucket.pendingFirstTs;
            // The scan rebuilds the accounting from scratch: start empty with exact bounds.
            bucket.pendingBytes = 0;
            bucket.pendingFirstTs = Long.MAX_VALUE;
            bucket.minDeliverAt = Long.MAX_VALUE;
            bucket.maxDeliverAt = Long.MIN_VALUE;
        }
        pendingDelayedBytes.addAndGet(-estimate);
        scanBucket(bucket, bucket.drainedThroughBucketTs).whenComplete((__, ex) -> {
            if (ex == null) {
                synchronized (bucket) {
                    bucket.indexLoaded = true;
                    bucket.pendingLoad = null;
                }
                pending.complete(null);
                return;
            }
            long partial;
            synchronized (bucket) {
                partial = bucket.pendingBytes;
                bucket.index.clear();
                bucket.pendingBytes = estimate;
                bucket.pendingFirstTs = estimateFirst;
                bucket.pendingLoad = null;
            }
            // Drop the partial exact bytes read before the failure and restore the cold estimate.
            pendingDelayedBytes.addAndGet(-partial);
            pendingDelayedBytes.addAndGet(estimate);
            pending.completeExceptionally(FutureUtil.unwrapCompletionException(ex));
        });
        return pending;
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
                armedTimer.cancel();
            }
            if (target == Long.MAX_VALUE) {
                currentTarget = Long.MAX_VALUE;
                armedTimer = null;
                return;
            }
            long now = System.currentTimeMillis();
            long dueDelay = Math.max(0, target - now);
            // Wake one lead (at least one wheel tick, the wheel cannot fire finer) before due to
            // warm the read-ahead cache, then re-arm for the due time itself.
            long lead = prefetchLeadMillis > 0
                    ? Math.max(prefetchLeadMillis, hostTickMillis) : Long.MAX_VALUE;
            long prefetchDelay = target - now - lead;
            // Lead strictly in the future: a zero/negative lead means the key is already at (or
            // past) the prefetch horizon, so go straight to the due wake (no immediate re-arm).
            boolean prefetchWake = prefetchDelay > 0 && prefetchDelay < dueDelay;
            long wait = prefetchWake ? prefetchDelay : dueDelay;
            long tickFloor = Math.max(0, lastFireAt + tickTimeMillis - now);
            currentTarget = target;
            armedIsPrefetchWake = prefetchWake;
            long generation = ++timerGeneration;
            try {
                // The wheel is shared broker-wide and fires on its own thread, so a long-delay
                // deadline no longer parks a task on the broker executor queue.
                armedTimer = hostTimer.newTimeout(timeout -> onTimer(generation),
                        Math.max(wait, tickFloor), TimeUnit.MILLISECONDS);
            } catch (IllegalStateException ex) {
                // The broker stopped the shared wheel during shutdown; stop re-arming.
                armedTimer = null;
            }
        }
    }

    private void onTimer(long generation) {
        boolean prefetchWake;
        long target;
        long now = System.currentTimeMillis();
        synchronized (timerLock) {
            if (closed.get() || generation != timerGeneration) {
                return;
            }
            armedTimer = null;
            prefetchWake = armedIsPrefetchWake;
            target = currentTarget;
            currentTarget = Long.MAX_VALUE;
            lastFireAt = now;
        }
        if (prefetchWake) {
            maybePrefetch(target, now);
            // The cache is best-effort; re-arm for the real due time either way.
            updateTimer();
            return;
        }
        runDrain();
    }

    private void runDrain() {
        CompletableFuture<Void> roundGuard;
        synchronized (this) {
            if (closed.get() || drainInFlight.get()) {
                return;
            }
            drainInFlight.set(true);
            // Published before the round starts: an unload that sees closed=false under the same
            // monitor either also sees this guard, or runs before the round began.
            roundGuard = new CompletableFuture<>();
            currentRound = roundGuard;
        }
        CompletableFuture<Void> round;
        try {
            round = rewriteDue();
        } catch (Throwable t) {
            drainInFlight.set(false);
            roundGuard.complete(null);
            log.warn().attr("topic", topic.getName()).exceptionMessage(t)
                    .log("Failed to start a rewrite round; retried on the next tick");
            updateTimer();
            return;
        }
        round.whenComplete((__, ex) -> {
            drainInFlight.set(false);
            roundGuard.complete(null);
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
     * as the producer-visible messageId. When topic deduplication is enabled, a producer retry of
     * the same sequence is acknowledged without routing the message a second time.
     */
    public CompletableFuture<long[]> append(long deliverAt, ByteBuf headersAndPayload) {
        String producerName = null;
        long sequenceId = -1;
        if (topic.isDeduplicationEnabled()) {
            MessageMetadata metadata = parseMetadata(headersAndPayload);
            if (metadata != null && metadata.hasProducerName() && metadata.hasSequenceId()
                    && metadata.getSequenceId() >= 0) {
                producerName = metadata.getProducerName();
                sequenceId = metadata.getSequenceId();
            }
        }
        if (producerName != null) {
            return appendWithDedup(deliverAt, headersAndPayload, producerName, sequenceId);
        }
        return doAppend(deliverAt, headersAndPayload);
    }

    private CompletableFuture<long[]> appendWithDedup(long deliverAt, ByteBuf headersAndPayload,
            String producerName, long sequenceId) {
        synchronized (dedupLock) {
            ProducerSeqState state =
                    producerSeqs.computeIfAbsent(producerName, k -> new ProducerSeqState());
            long barrier = Math.max(state.durableSeq, state.pendingSeq);
            if (sequenceId <= barrier) {
                if (sequenceId == state.pendingSeq && state.pending != null) {
                    // A retry that raced the original in flight: share its outcome.
                    return state.pending;
                }
                // Already accepted: acknowledge like the business-ledger dedup path does.
                return CompletableFuture.completedFuture(new long[]{-1, -1});
            }
            state.pendingSeq = sequenceId;
            CompletableFuture<long[]> appended = doAppend(deliverAt, headersAndPayload);
            state.pending = appended;
            appended.whenComplete((position, ex) -> {
                if (ex == null) {
                    onDedupAppendSuccess(producerName, sequenceId, appended);
                } else {
                    onDedupAppendFailure(producerName, appended);
                }
            });
            return appended;
        }
    }

    private static MessageMetadata parseMetadata(ByteBuf headersAndPayload) {
        try {
            return Commands.parseMessageMetadata(headersAndPayload.duplicate());
        } catch (Throwable t) {
            return null;
        }
    }

    private void onDedupAppendSuccess(String producerName, long sequenceId,
            CompletableFuture<long[]> appended) {
        synchronized (dedupLock) {
            ProducerSeqState state = producerSeqs.get(producerName);
            if (state == null) {
                return;
            }
            if (sequenceId >= state.durableSeq) {
                state.durableSeq = sequenceId;
            }
            if (state.pending == appended) {
                state.pending = null;
                state.pendingSeq = state.durableSeq;
            }
            dedupDirty.add(producerName);
        }
        scheduleDedupFlush();
    }

    private void onDedupAppendFailure(String producerName, CompletableFuture<long[]> appended) {
        synchronized (dedupLock) {
            ProducerSeqState state = producerSeqs.get(producerName);
            if (state != null && state.pending == appended) {
                state.pending = null;
                state.pendingSeq = state.durableSeq;
            }
        }
    }

    /** Routes the message; the caller has already made the dedup decision. */
    private CompletableFuture<long[]> doAppend(long deliverAt, ByteBuf headersAndPayload) {
        // Copy the frame synchronously: the caller's buffer belongs to the publish path and is
        // released as soon as publishMessage returns (the SEND frame is freed right after
        // dispatch). Copying after the async recovery/active-bucket boundary would be a
        // use-after-free.
        ByteBuf framed = Unpooled.buffer(8 + headersAndPayload.readableBytes());
        framed.writeLong(deliverAt);
        framed.writeBytes(headersAndPayload, headersAndPayload.readerIndex(),
                headersAndPayload.readableBytes());
        nextDeliverAt.accumulateAndGet(deliverAt, Math::min);
        inflightAppends.incrementAndGet();
        updateTimer();
        return recoveryReady.thenCompose(__ -> activeBucket())
                .thenCompose(bucket -> appendToBucket(bucket, deliverAt, framed))
                .whenComplete((__, ex) -> {
                    inflightAppends.decrementAndGet();
                    framed.release();
                });
    }

    /**
     * Appends into the given bucket, or re-routes to the bucket that replaced it when the bucket
     * was frozen for compaction after this append resolved it (a seal already resets the active
     * sequence, so a replacement is created on demand). The in-flight count keeps reclaim and
     * compaction from deleting the bucket between this append's durable write and its index
     * insertion — otherwise the entry would be lost.
     */
    private CompletableFuture<long[]> appendToBucket(DelayBucket bucket, long deliverAt,
            ByteBuf framed) {
        if (!bucket.beginAppend()) {
            return activeBucket().thenCompose(next -> appendToBucket(next, deliverAt, framed));
        }
        CompletableFuture<Position> added;
        try {
            added = addEntry(bucket.ledger, framed);
        } catch (Throwable t) {
            // A synchronous throw (e.g. a rejected add executor) never reaches the whenComplete
            // below; release the in-flight count here or the bucket can never be reclaimed.
            bucket.endAppend();
            return FutureUtil.<long[]>failedFuture(t);
        }
        return added
                .thenApply(position -> {
                    bucket.addIndex(deliverAt, position.getLedgerId(), position.getEntryId());
                    bucket.addPendingBytes(framed.readableBytes());
                    pendingDelayedBytes.addAndGet(framed.readableBytes());
                    routedBytes.add(framed.readableBytes());
                    return position;
                })
                .whenComplete((position, ex) -> {
                    try {
                        if (ex == null) {
                            appendVersion.incrementAndGet();
                            routedEntries.increment();
                            // The round's floor recompute may have run while this append was
                            // in flight; re-lower the floor and re-arm once it is durable.
                            nextDeliverAt.accumulateAndGet(deliverAt, Math::min);
                            maybeSeal(bucket);
                            updateTimer();
                        }
                    } finally {
                        bucket.endAppend();
                    }
                })
                .thenApply(position -> new long[]{position.getLedgerId(), position.getEntryId()});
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
                if (closed.get()) {
                    // The router was torn down while this open was in flight: do not leak the
                    // managed ledger into a cleared bucket map.
                    ledger.asyncClose(new AsyncCallbacks.CloseCallback() {
                        @Override
                        public void closeComplete(Object ctx) {
                        }

                        @Override
                        public void closeFailed(ManagedLedgerException exception, Object ctx) {
                            log.warn().attr("bucket", seq).exceptionMessage(exception)
                                    .log("Failed to close a delay bucket opened during shutdown");
                        }
                    }, null);
                    future.completeExceptionally(new ManagedLedgerException("Delay router closed"));
                    return;
                }
                future.complete(new DelayBucket(seq, ledger));
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null, null);
        return future;
    }

    /** Seals a bucket once it exceeds any cap; the next append creates a fresh bucket. */
    private void maybeSeal(DelayBucket bucket) {
        if (!bucket.trySeal(bucketMaxEntries, bucketMaxBytes, bucketMaxAgeMillis,
                System.currentTimeMillis())) {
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
        // Iterate a snapshot: a compaction finishing mid-round removes/replaces map entries.
        new ArrayList<>(buckets.values()).stream()
                .sorted(Comparator.comparingLong((DelayBucket b) -> b.firstBucketTs())
                        .thenComparingLong(b -> b.seq))
                .forEach(bucket -> {
                    if (bucket.compacting || bucket.evictionPending) {
                        // A compaction has frozen this bucket (its remaining entries move to the
                        // target); an eviction is spilling its index to the bucket ledger. Either
                        // way it must not be drained until the transition completes.
                        floor.accumulateAndGet(bucket.firstBucketTs(), Math::min);
                        return;
                    }
                    long first = bucket.firstBucketTs();
                    if (first > cutoff) {
                        // A recovered bucket whose index came up empty (everything already
                        // covered by its checkpoint watermark) is only ever seen on this path.
                        maybeReclaim(bucket);
                        maybeCompact(bucket);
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
                // A drain can free resident entries, and an append can have grown the index; only
                // then is the (linear) cap scan worth its cost on this tick.
                if (!rounds.isEmpty()
                        || appendVersion.get() != lastIndexCapCheckVersion.get()) {
                    lastIndexCapCheckVersion.set(appendVersion.get());
                    enforceIndexMemoryCap(System.currentTimeMillis());
                }
            }
        });
    }

    /**
     * Drains a bucket, first loading its index from the bucket ledger when it was spilled cold
     * (its first key has now come due). The load is single-flight: a concurrent visit shares it.
     */
    private CompletableFuture<Void> drainBucket(DelayBucket bucket, long cutoff, AtomicLong floor) {
        return ensureIndexLoaded(bucket)
                .thenCompose(__ -> drainLoadedBucket(bucket, cutoff, floor));
    }

    private CompletableFuture<Void> drainLoadedBucket(DelayBucket bucket, long cutoff, AtomicLong floor) {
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
            // Nothing due: the read-ahead cache is either stale or belongs to a later wake.
            clearPrefetch();
            // A cold bucket that finished loading with nothing left (its watermark already
            // covered every entry) must be reclaimed now, not wait for the next tick.
            maybeReclaim(bucket);
            floor.accumulateAndGet(bucket.firstBucketTs(), Math::min);
            return CompletableFuture.completedFuture(null);
        }

        List<CompletableFuture<Void>> writes = bucket.ledger.supportsReadEntriesRange()
                ? coalescedWrites(bucket, popped)
                : perEntryWrites(bucket, popped);
        return CompletableFuture.allOf(writes.toArray(new CompletableFuture[0]))
                .handle((__, ex) -> null) // failures handled per-entry below
                .thenCompose(__ -> {
                    // The round is over: whatever the drain did not consume (and whatever a
                    // late prefetch added) is stale from here on.
                    clearPrefetch();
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
                    boolean advanced;
                    synchronized (bucket) {
                        for (Popped pop : failed) {
                            bucket.reinsert(pop);
                        }
                        long candidate = watermark == Long.MIN_VALUE
                                ? bucket.drainedThroughBucketTs
                                : Math.max(bucket.drainedThroughBucketTs, watermark);
                        // The checkpoint may only cover a key that no longer has any entry in the
                        // index: a budget-limited round can leave a key partially drained, and a
                        // previous failure round can have raised the in-memory watermark into it.
                        // Advancing anyway would make recovery skip the un-rewritten remainder.
                        advanced = bucket.index.isEmpty() || bucket.index.firstLongKey() > candidate;
                        if (advanced) {
                            bucket.drainedThroughBucketTs = candidate;
                            bucket.stalledSince = -1;
                        } else if (bucket.stalledSince < 0) {
                            bucket.stalledSince = System.currentTimeMillis();
                        }
                    }
                    // The rewritten entries are visible to the dispatchers only once the read
                    // boundary (transaction buffer max-read position) is advanced.
                    if (writes.size() > failed.size()) {
                        topic.syncMaxReadPositionForDelayRewrite();
                    }
                    floor.accumulateAndGet(bucket.firstBucketTs(), Math::min);
                    if (!failed.isEmpty() || !advanced) {
                        failedEntries.add(failed.size());
                        floor.accumulateAndGet(cutoff + 1, Math::min);
                    } else {
                        rewrittenEntries.add(popped.size());
                        checkpoint(bucket.seq, bucket.drainedThroughBucketTs);
                        maybeReclaim(bucket);
                        maybeCompact(bucket);
                    }
                    return CompletableFuture.completedFuture(null);
                });
    }

    /** Original one-read-per-entry path, kept for managed ledgers without range-read support. */
    private List<CompletableFuture<Void>> perEntryWrites(DelayBucket bucket, List<Popped> popped) {
        List<CompletableFuture<Void>> writes = new ArrayList<>(popped.size());
        for (Popped pop : popped) {
            Entry cached = takePrefetched(pop.ledgerId(), pop.entryId());
            CompletableFuture<Void> write = cached != null
                    ? rewriteEntry(bucket, cached)
                    : readEntry(bucket.ledger, PositionFactory.create(pop.ledgerId, pop.entryId()))
                            .thenCompose(entry -> rewriteEntry(bucket, entry));
            writes.add(write);
        }
        return writes;
    }

    /**
     * Rewrites one due delay-storage entry and, only on success, removes its bytes from the pending
     * counter (a failed entry re-enters the index and stays accounted until a later round wins).
     */
    private CompletableFuture<Void> rewriteEntry(DelayBucket bucket, Entry entry) {
        // Captured before stripHeader releases the entry.
        ByteBuf data = entry.getDataBuffer();
        int length = data.readableBytes();
        long deliverAt = length >= Long.BYTES ? data.getLong(data.readerIndex()) : 0;
        return stripHeader(entry).thenCompose(this::rewriteToBusinessLedger)
                .thenRun(() -> {
                    bucket.addPendingBytes(-length);
                    pendingDelayedBytes.addAndGet(-length);
                    if (deliverAt > 0) {
                        deliveryLagMs.addValue(Math.max(0, System.currentTimeMillis() - deliverAt));
                    }
                });
    }

    /**
     * Reads the popped entries through coalesced range reads: consecutive entry ids within the same
     * delay ledger whose gap is at most {@link #readCoalesceMaxGap} share a single read, and the
     * holes read along the way are filtered out (never rewritten).
     */
    private List<CompletableFuture<Void>> coalescedWrites(DelayBucket bucket, List<Popped> popped) {
        // Move the prefetched entries for these positions out of the read-ahead cache; the rest
        // are read through the coalesced ranges as usual.
        Map<Popped, Entry> cached = new HashMap<>();
        List<Popped> misses = new ArrayList<>(popped.size());
        for (Popped pop : popped) {
            Entry entry = takePrefetched(pop.ledgerId(), pop.entryId());
            if (entry != null) {
                cached.put(pop, entry);
            } else {
                misses.add(pop);
            }
        }
        Map<Long, TreeMap<Long, RangeRead>> plan = planRangeReads(bucket, misses, true);
        List<CompletableFuture<Void>> writes = new ArrayList<>(popped.size());
        for (Popped pop : popped) {
            Entry cachedEntry = cached.get(pop);
            if (cachedEntry != null) {
                writes.add(rewriteEntry(bucket, cachedEntry));
                continue;
            }
            // Every missed id is a member of some range; the range start is the floor key of the
            // id in that ledger's plan.
            RangeRead range = plan.get(pop.ledgerId()).floorEntry(pop.entryId()).getValue();
            writes.add(range.future.thenCompose(entries -> {
                Entry entry = entries.get(pop.entryId());
                if (entry == null) {
                    return FutureUtil.<Void>failedFuture(new ManagedLedgerException(
                            "Delay-storage entry not found: " + pop.ledgerId() + ":"
                                    + pop.entryId()));
                }
                return rewriteEntry(bucket, entry);
            }));
        }
        return writes;
    }

    private Map<Long, TreeMap<Long, RangeRead>> planRangeReads(DelayBucket bucket,
            List<Popped> popped) {
        return planRangeReads(bucket, popped, true);
    }

    private Map<Long, TreeMap<Long, RangeRead>> planRangeReads(DelayBucket bucket,
            List<Popped> popped, boolean countMetrics) {
        Map<Long, List<Long>> idsByLedger = new HashMap<>();
        for (Popped pop : popped) {
            idsByLedger.computeIfAbsent(pop.ledgerId(), k -> new ArrayList<>()).add(pop.entryId());
        }
        Map<Long, TreeMap<Long, RangeRead>> plan = new HashMap<>();
        for (Map.Entry<Long, List<Long>> ledgerIds : idsByLedger.entrySet()) {
            long ledgerId = ledgerIds.getKey();
            // Dedupe defensively: one position is never read twice in one round.
            List<Long> ids = new ArrayList<>(new HashSet<>(ledgerIds.getValue()));
            Collections.sort(ids);
            TreeMap<Long, RangeRead> byStart = new TreeMap<>();
            int i = 0;
            while (i < ids.size()) {
                long start = ids.get(i);
                long end = start;
                Set<Long> members = new HashSet<>();
                members.add(start);
                int j = i + 1;
                while (j < ids.size() && ids.get(j) - end <= readCoalesceMaxGap) {
                    end = ids.get(j);
                    members.add(end);
                    j++;
                }
                byStart.put(start, new RangeRead(
                        readRange(bucket.ledger, ledgerId, start, end, members, countMetrics)));
                i = j;
            }
            plan.put(ledgerId, byStart);
        }
        return plan;
    }

    private CompletableFuture<Map<Long, Entry>> readRange(ManagedLedger ledger, long ledgerId,
            long start, long end, Set<Long> members, boolean countMetrics) {
        return ledger.readEntriesRange(ledgerId, start, end).thenApply(entries -> {
            Map<Long, Entry> result = new HashMap<>();
            long readBytes = 0;
            long usefulBytes = 0;
            long usefulEntries = 0;
            try {
                for (Entry entry : entries) {
                    int length = entry.getDataBuffer().readableBytes();
                    readBytes += length;
                    if (members.contains(entry.getEntryId())) {
                        usefulBytes += length;
                        usefulEntries++;
                        result.put(entry.getEntryId(), entry);
                    } else {
                        // A hole between two coalesced entries: read only because it sat in the
                        // range, never due, so drop it.
                        entry.release();
                    }
                }
                return result;
            } catch (Throwable t) {
                result.values().forEach(Entry::release);
                throw t;
            } finally {
                // Prefetch reads are speculative overhead and must not distort the drain's
                // read-amplification metrics.
                if (countMetrics) {
                    rangeReads.increment();
                    rangeReadBytes.add(readBytes);
                    rangeUsefulBytes.add(usefulBytes);
                    rangeUsefulEntries.add(usefulEntries);
                }
            }
        });
    }

    // --------------------------------------------------------------------------------------------
    // Read-ahead cache (prefetches bodies of the next due key; the drain still pops)
    // --------------------------------------------------------------------------------------------

    /**
     * Reads the bodies of the earliest due key so the drain finds them in memory. Best-effort: any
     * failure, a stale target, or a completed drain discards the cache. Entries are only moved out
     * when the drain pops the matching position (prefetch never pops), so a missed deadline costs
     * an ordinary read.
     */
    private void maybePrefetch(long target, long now) {
        long lead = Math.max(prefetchLeadMillis, hostTickMillis);
        if (prefetchLeadMillis <= 0 || target == Long.MAX_VALUE || target - now > lead) {
            return;
        }
        // Index keys are 512ms-rounded, while nextDeliverAt can hold the raw deliverAt.
        long key = roundUp(target);
        if (key == Long.MAX_VALUE) {
            return;
        }
        DelayBucket bucket = earliestBucketForKey(key);
        if (bucket == null || !bucket.ledger.supportsReadEntriesRange()) {
            return;
        }
        List<Popped> keyEntries = snapshotKeyEntries(bucket, key);
        if (keyEntries.isEmpty()) {
            return;
        }
        CompletableFuture<Void> marker = new CompletableFuture<>();
        long generation;
        synchronized (prefetchLock) {
            if (prefetchInFlight != null) {
                if (key >= prefetchTarget) {
                    // An in-flight prefetch already targets an earlier or the same key.
                    return;
                }
                // The target moved earlier: discard the stale in-flight result when it lands.
                prefetchGeneration++;
            } else if (!prefetched.isEmpty() && key == prefetchTarget) {
                return;
            }
            releaseEntries(prefetched);
            prefetched.clear();
            prefetchTarget = key;
            generation = ++prefetchGeneration;
            prefetchInFlight = marker;
        }
        Map<Long, TreeMap<Long, RangeRead>> plan;
        try {
            plan = planRangeReads(bucket, keyEntries, false);
        } catch (Throwable t) {
            // A synchronous read submission failure never reaches the completion below; clear
            // the single-flight marker so a later lead wake can try again.
            log.debug().attr("topic", topic.getName()).exceptionMessage(t)
                    .log("Failed to start a delay read-ahead");
            synchronized (prefetchLock) {
                if (prefetchInFlight == marker) {
                    prefetchInFlight = null;
                }
                prefetchGeneration++;
            }
            return;
        }
        List<CompletableFuture<Map<Long, Entry>>> reads = new ArrayList<>();
        for (TreeMap<Long, RangeRead> byStart : plan.values()) {
            for (RangeRead range : byStart.values()) {
                reads.add(range.future);
            }
        }
        CompletableFuture.allOf(reads.toArray(new CompletableFuture[0]))
                .whenComplete((__, ex) -> completePrefetch(generation, marker, plan, ex));
    }

    private DelayBucket earliestBucketForKey(long key) {
        DelayBucket found = null;
        for (DelayBucket bucket : buckets.values()) {
            if (!bucket.indexLoaded || bucket.compacting || bucket.evictionPending
                    || bucket.firstBucketTs() != key) {
                continue;
            }
            if (found == null || bucket.seq < found.seq) {
                found = bucket;
            }
        }
        return found;
    }

    /** Snapshots up to {@link #DRAIN_MAX_BATCH} index positions of one key without popping them. */
    private List<Popped> snapshotKeyEntries(DelayBucket bucket, long key) {
        List<Popped> entries = new ArrayList<>();
        synchronized (bucket) {
            if (!bucket.indexLoaded || bucket.compacting || bucket.evictionPending) {
                return entries;
            }
            Long2ObjectRBTreeMap<LongBitmap> byLedger = bucket.index.get(key);
            if (byLedger == null) {
                return entries;
            }
            for (var ledgerEntry : byLedger.long2ObjectEntrySet()) {
                long ledgerId = ledgerEntry.getLongKey();
                ledgerEntry.getValue().forEachLong(entryId -> {
                    if (entries.size() < DRAIN_MAX_BATCH) {
                        entries.add(new Popped(key, ledgerId, entryId));
                    }
                });
                if (entries.size() >= DRAIN_MAX_BATCH) {
                    break;
                }
            }
        }
        return entries;
    }

    private void completePrefetch(long generation, CompletableFuture<Void> marker,
            Map<Long, TreeMap<Long, RangeRead>> plan, Throwable ex) {
        Map<Long, Map<Long, Entry>> collected = new HashMap<>();
        long bytes = 0;
        // Collect the ranges that did succeed even when a sibling failed (and release them below).
        for (var byLedger : plan.entrySet()) {
            for (RangeRead range : byLedger.getValue().values()) {
                Map<Long, Entry> entries = range.future.getNow(null);
                if (entries != null) {
                    for (Entry entry : entries.values()) {
                        bytes += entry.getDataBuffer().readableBytes();
                    }
                    collected.computeIfAbsent(byLedger.getKey(), k -> new HashMap<>())
                            .putAll(entries);
                }
            }
        }
        synchronized (prefetchLock) {
            if (prefetchInFlight == marker) {
                prefetchInFlight = null;
            }
            if (ex != null || generation != prefetchGeneration || closed.get()
                    || bytes > PREFETCH_MAX_BYTES) {
                // A failure, a stale target, or a key too large to keep resident: best-effort
                // prefetch, so drop what was read and let the drain read it itself.
                releaseEntries(collected);
                return;
            }
            for (var byLedger : collected.entrySet()) {
                prefetched.computeIfAbsent(byLedger.getKey(), k -> new HashMap<>())
                        .putAll(byLedger.getValue());
            }
        }
    }

    /** Moves one prefetched entry out of the cache, transferring its ownership to the drain. */
    private Entry takePrefetched(long ledgerId, long entryId) {
        synchronized (prefetchLock) {
            Map<Long, Entry> byId = prefetched.get(ledgerId);
            if (byId == null) {
                return null;
            }
            Entry entry = byId.remove(entryId);
            if (byId.isEmpty()) {
                prefetched.remove(ledgerId);
            }
            return entry;
        }
    }

    /** Releases the read-ahead cache and invalidates any in-flight prefetch. */
    private void clearPrefetch() {
        synchronized (prefetchLock) {
            releaseEntries(prefetched);
            prefetched.clear();
            prefetchGeneration++;
            // Abandon the marker so a read that never lands cannot disable prefetching forever;
            // a late result is dropped by the generation check in completePrefetch.
            prefetchInFlight = null;
        }
    }

    private static void releaseEntries(Map<Long, Map<Long, Entry>> entries) {
        for (Map<Long, Entry> byId : entries.values()) {
            for (Entry entry : byId.values()) {
                entry.release();
            }
        }
    }

    /**
     * The highest fully-successful key prefix given the per-write outcomes, or
     * {@link Long#MIN_VALUE} when the very first write failed.
     */
    private static long contiguousPrefixKey(List<Popped> popped, List<CompletableFuture<Void>> writes) {
        long watermark = Long.MIN_VALUE;
        for (int i = 0; i < writes.size(); i++) {
            if (writes.get(i).isCompletedExceptionally()) {
                break;
            }
            watermark = popped.get(i).bucketTs;
        }
        return watermark;
    }

    /** Rewrites the drained body directly to the business ledger (no routing, no dedup). */
    private CompletableFuture<Void> rewriteToBusinessLedger(ByteBuf body) {
        if (body == null) { // corrupt entry skipped by stripHeader
            return CompletableFuture.completedFuture(null);
        }
        int length = body.readableBytes();
        CompletableFuture<Void> future = new CompletableFuture<>();
        businessLedger.asyncAddEntry(body.duplicate(), new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                rewrittenBytes.add(length);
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
        if (!bucket.readyToReclaim() || !bucket.beginReclaim()) {
            return;
        }
        buckets.remove(bucket.seq);
        updateRegistry(reg -> reg.withoutBucket(bucket.seq)).whenComplete((__, ex) -> {
            if (ex != null) {
                // Do NOT delete the storage: the registry still references it. Restore the
                // bucket so the next round retries the reclaim.
                log.warn().attr("topic", topic.getName()).attr("bucket", bucket.seq)
                        .exceptionMessage(ex)
                        .log("Failed to drop the drained bucket from the registry; retrying");
                bucket.abortReclaim();
                if (!closed.get()) {
                    buckets.putIfAbsent(bucket.seq, bucket);
                }
                return;
            }
            deleteBucketStorage(bucket.seq);
        });
    }

    private void deleteBucketStorage(long seq) {
        mlFactory.asyncDelete(bucketName(seq), new AsyncCallbacks.DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                // reclaimed
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                log.warn().attr("bucket", seq).exceptionMessage(exception)
                        .log("Failed to delete a drained delay bucket;"
                                + " it is unreferenced and leaks until the next restart");
            }
        }, null);
    }

    // --------------------------------------------------------------------------------------------
    // Index memory cap
    // --------------------------------------------------------------------------------------------

    /**
     * Spills the in-memory index of sealed, not-yet-due buckets back to their bucket ledgers when
     * the cap is exceeded, oldest first. The durable registry records the index bounds and bytes
     * (the estimate recovery needs) <b>before</b> the index is dropped, so a crash here neither
     * loses the pending account nor leaves an unreferenced estimate.
     */
    private void enforceIndexMemoryCap(long now) {
        if (maxInMemoryIndexEntries <= 0 || closed.get()) {
            return;
        }
        long loaded = 0;
        List<DelayBucket> sealedBuckets = new ArrayList<>();
        for (DelayBucket bucket : buckets.values()) {
            loaded += bucket.indexCardinality();
            sealedBuckets.add(bucket);
        }
        if (loaded <= maxInMemoryIndexEntries) {
            return;
        }
        // Oldest sealed first (design §4.2.3): spill the longest-sealed buckets until under cap.
        sealedBuckets.sort(Comparator.comparingLong(DelayBucket::firstBucketTs)
                .thenComparingLong(bucket -> bucket.seq));
        for (DelayBucket bucket : sealedBuckets) {
            if (loaded <= maxInMemoryIndexEntries) {
                break;
            }
            EvictionPlan plan = bucket.beginEviction(now);
            if (plan == null) {
                continue;
            }
            loaded -= plan.cardinality();
            updateRegistry(reg -> reg.withMeta(bucket.seq, plan.minDeliverAt(),
                    plan.maxDeliverAt(), plan.bytes())).whenComplete((__, ex) -> {
                if (ex == null) {
                    bucket.evictIndex(plan.minDeliverAt(), plan.maxDeliverAt(), plan.bytes());
                } else {
                    bucket.abortEviction();
                }
            });
        }
    }

    // --------------------------------------------------------------------------------------------
    // Long-tail compaction
    // --------------------------------------------------------------------------------------------

    /**
     * Compacts a sealed bucket whose live long tail is small relative to everything it ever held
     * (e.g. a handful of far-future messages pinning a bucket that is otherwise fully drained):
     * the remaining entries are copied into a fresh bucket and the old ledger is released. The
     * bucket is frozen for the duration, so the drain and reclaim paths skip it.
     */
    private void maybeCompact(DelayBucket bucket) {
        long newSeq;
        synchronized (this) {
            if (closed.get() || compactionInFlight) {
                return;
            }
            if (!bucket.beginCompacting(compactionMinAliveRatio)) {
                return;
            }
            compactionInFlight = true;
            newSeq = nextBucketSeq.incrementAndGet();
        }
        updateRegistry(reg -> reg.withCompacting(newSeq, bucket.seq))
                .thenCompose(__ -> openCompactionTarget(newSeq))
                .thenCompose(target -> migrateEntries(bucket, target)
                        .thenCompose(__ -> finishCompaction(bucket, target)))
                .whenComplete((__, ex) -> {
                    if (ex != null) {
                        abortCompaction(bucket, newSeq);
                    }
                });
    }

    private CompletableFuture<DelayBucket> openCompactionTarget(long seq) {
        return openBucket(seq).thenCompose(target -> {
            synchronized (this) {
                if (!closed.get()) {
                    compactionTarget = target;
                    return CompletableFuture.completedFuture(target);
                }
            }
            closeBucket(target);
            return FutureUtil.failedFuture(new ManagedLedgerException("Delay router closed"));
        });
    }

    /**
     * Copies every remaining entry of the source bucket into the target verbatim (the frame already
     * carries its deliverAt header) and re-indexes it under the same 512ms key. The source index is
     * left untouched: if the migration fails halfway, it still describes every entry, so nothing is
     * lost and the next round retries.
     */
    private CompletableFuture<Void> migrateEntries(DelayBucket source, DelayBucket target) {
        List<Popped> entries = new ArrayList<>();
        synchronized (source) {
            for (var tsEntry : source.index.long2ObjectEntrySet()) {
                long ts = tsEntry.getLongKey();
                for (var byLedger : tsEntry.getValue().long2ObjectEntrySet()) {
                    long ledgerId = byLedger.getLongKey();
                    byLedger.getValue().forEachLong(entryId ->
                            entries.add(new Popped(ts, ledgerId, entryId)));
                }
            }
        }
        CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
        for (Popped pop : entries) {
            chain = chain.thenCompose(__ -> migrateEntry(source, target, pop));
        }
        return chain;
    }

    private CompletableFuture<Void> migrateEntry(DelayBucket source, DelayBucket target, Popped pop) {
        return readEntry(source.ledger, PositionFactory.create(pop.ledgerId(), pop.entryId()))
                .thenCompose(entry -> {
                    ByteBuf framed;
                    try {
                        ByteBuf data = entry.getDataBuffer();
                        framed = Unpooled.buffer(data.readableBytes());
                        framed.writeBytes(data, data.readerIndex(), data.readableBytes());
                    } finally {
                        entry.release();
                    }
                    long deliverAt = framed.readableBytes() >= Long.BYTES
                            ? framed.getLong(framed.readerIndex()) : pop.bucketTs();
                    int length = framed.readableBytes();
                    return addEntry(target.ledger, framed)
                            .thenAccept(position -> {
                                target.addIndex(deliverAt,
                                        position.getLedgerId(), position.getEntryId());
                                target.addPendingBytes(length);
                            })
                            .whenComplete((__, ___) -> framed.release());
                });
    }

    /**
     * Two-phase commit: the registry durably lists the target and drops the source before the
     * old ledger is deleted, so a crash in between recovers the committed target exactly once.
     */
    private CompletableFuture<Void> finishCompaction(DelayBucket source, DelayBucket target) {
        synchronized (target) {
            target.sealed = true;
        }
        return updateRegistry(reg -> reg.withSealed(target.seq).withoutBucket(source.seq)
                .withoutCompacting()).thenRun(() -> {
            boolean tracked;
            synchronized (this) {
                tracked = compactionTarget == target;
                if (tracked) {
                    compactionTarget = null;
                }
                compactionInFlight = false;
            }
            buckets.remove(source.seq);
            if (closed.get()) {
                // Committed even though the router is closing: the target was never added to the
                // live map, so close it here unless the shutdown path already did.
                if (tracked) {
                    closeBucket(target);
                }
            } else {
                buckets.put(target.seq, target);
                updateTimer();
            }
            deleteBucketStorage(source.seq);
            compactionEvents.increment();
        });
    }

    /**
     * Rolls a failed compaction back: the marker is cleared, the half-built target deleted, and
     * the source unfrozen. Its index was never touched, so it still owns every entry.
     */
    private void abortCompaction(DelayBucket source, long newSeq) {
        DelayBucket target;
        synchronized (this) {
            target = compactionTarget;
            compactionTarget = null;
            compactionInFlight = false;
        }
        if (target != null) {
            closeBucket(target);
        }
        source.endCompacting();
        updateRegistry(reg -> reg.withoutCompacting());
        deleteBucketStorage(newSeq);
    }

    private void closeBucket(DelayBucket bucket) {
        bucket.ledger.asyncClose(new AsyncCallbacks.CloseCallback() {
            @Override
            public void closeComplete(Object ctx) {
            }

            @Override
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                log.warn().attr("bucket", bucket.seq).exceptionMessage(exception)
                        .log("Failed to close a delay bucket after compaction");
            }
        }, null);
    }

    /**
     * Raises the next-due floor to what a completed round knows. A durable append that raced the
     * round (version changed) can only lower the floor to {@code cutoff + 1}: a racing append's
     * deliverAt is past the cutoff, so the timer fires no later than that append's due time.
     */
    private void recomputeFloor(long version, long cutoff, long drainedFloor) {
        for (;;) {
            long current = nextDeliverAt.get();
            // Raise the floor to what the round actually drained only when no append raced it:
            // either became durable during the round (version changed) or is still in flight
            // (inflightAppends > 0). Otherwise the round would forget an append's due time that
            // was lowered after the round snapshotted the version.
            boolean quiescent = appendVersion.get() == version && inflightAppends.get() == 0;
            long target = quiescent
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

    /**
     * Debounced flush of the delay-domain producer sequences: at most one flush is scheduled at a
     * time, {@code checkpointIntervalMillis} after the first producer that advanced.
     */
    private void scheduleDedupFlush() {
        synchronized (dedupLock) {
            if (dedupFlushScheduled || dedupDirty.isEmpty() || closed.get()) {
                return;
            }
            dedupFlushScheduled = true;
        }
        try {
            executor.schedule(this::flushDedup, checkpointIntervalMillis, TimeUnit.MILLISECONDS);
        } catch (Throwable t) {
            synchronized (dedupLock) {
                dedupFlushScheduled = false;
            }
        }
    }

    private void flushDedup() {
        synchronized (dedupLock) {
            dedupFlushScheduled = false;
        }
        List<Map.Entry<String, Long>> records = new ArrayList<>();
        synchronized (dedupLock) {
            if (closed.get() || dedupDirty.isEmpty()) {
                return;
            }
            for (String producerName : dedupDirty) {
                ProducerSeqState state = producerSeqs.get(producerName);
                if (state != null && state.durableSeq >= 0) {
                    records.add(Map.entry(producerName, state.durableSeq));
                }
            }
        }
        WriteHandle handle = checkpointHandle;
        if (handle == null) {
            // The first checkpoint record creates the ledger; retry the flush after that.
            ensureCheckpointLedger();
            scheduleDedupFlush();
            return;
        }
        for (Map.Entry<String, Long> record : records) {
            appendDedupRecord(handle, record.getKey(), record.getValue());
        }
    }

    private void appendDedupRecord(WriteHandle handle, String producerName, long sequenceId) {
        byte[] name = producerName.getBytes(StandardCharsets.UTF_8);
        if (name.length == 0 || name.length > 0xFFFF) {
            // Cannot be encoded; the sequence stays in memory only.
            return;
        }
        ByteBuf record = Unpooled.buffer(1 + 2 + name.length + 8);
        record.writeByte(DEDUP_RECORD_MARKER);
        record.writeShort(name.length);
        record.writeBytes(name);
        record.writeLong(sequenceId);
        handle.appendAsync(record).whenComplete((entryId, ex) -> {
            record.release();
            if (ex != null) {
                log.warn().attr("producer", producerName).exceptionMessage(ex)
                        .log("Failed to checkpoint the delay-domain producer sequence");
                return;
            }
            synchronized (dedupLock) {
                ProducerSeqState state = producerSeqs.get(producerName);
                // Keep it dirty if a newer sequence advanced after this flush snapshot.
                if (state != null && state.durableSeq <= sequenceId) {
                    dedupDirty.remove(producerName);
                }
            }
        });
    }

    private synchronized void ensureCheckpointLedger() {
        if (checkpointHandle != null || checkpointCreating || closed.get()) {
            return;
        }
        checkpointCreating = true;
        long supersededLedgerId = checkpointLedgerId;
        AtomicReference<WriteHandle> created = new AtomicReference<>();
        bookKeeper.newCreateLedgerOp()
                .withEnsembleSize(ensembleSize).withWriteQuorumSize(writeQuorum)
                .withAckQuorumSize(ackQuorum)
                .withDigestType(DigestType.CRC32C).withPassword(new byte[0])
                .execute()
                .thenCompose(writeHandle -> {
                    created.set(writeHandle);
                    // Only publish the new ledger id after it is durable in the registry: if the
                    // registry write fails, the ledger is unreferenced and must be deleted, not
                    // kept as the (permanently broken) checkpoint target.
                    return updateRegistry(reg -> reg.withCheckpointLedger(writeHandle.getId()))
                            .thenApply(__ -> {
                                checkpointHandle = writeHandle;
                                checkpointLedgerId = writeHandle.getId();
                                if (closed.get()) {
                                    closeCheckpointHandle();
                                } else if (supersededLedgerId >= 0 && supersededLedgerId != checkpointLedgerId) {
                                    // A restart created a fresh checkpoint ledger; the superseded
                                    // one is now garbage.
                                    deleteCheckpointLedger(supersededLedgerId);
                                }
                                return writeHandle;
                            });
                })
                .whenComplete((writeHandle, ex) -> {
                    checkpointCreating = false;
                    if (ex != null) {
                        checkpointHandle = null;
                        WriteHandle orphan = created.get();
                        if (orphan != null) {
                            // The in-memory registry was mutated before the durable write failed;
                            // revert it so the background retry never persists a reference to the
                            // ledger we are about to delete. Then delete the unreferenced ledger.
                            if (!closed.get()) {
                                updateRegistry(reg -> reg.withCheckpointLedger(supersededLedgerId))
                                        .exceptionally(e -> null);
                            }
                            orphan.closeAsync().whenComplete((___, closeEx) ->
                                    deleteCheckpointLedger(orphan.getId()));
                        }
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

    private void closeCheckpointHandle() {
        WriteHandle handle = checkpointHandle;
        if (handle != null) {
            checkpointHandle = null;
            handle.closeAsync().whenComplete((__, ex) -> {
                if (ex != null) {
                    log.warn().exceptionMessage(ex).log("Failed to close the checkpoint ledger");
                }
            });
        }
    }

    private void deleteCheckpointLedger(long ledgerId) {
        bookKeeper.newDeleteLedgerOp().withLedgerId(ledgerId).execute().whenComplete((__, ex) -> {
            if (ex != null) {
                log.warn().attr("ledgerId", ledgerId).exceptionMessage(ex)
                        .log("Failed to delete a checkpoint ledger; it leaks");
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
        try {
            if (buf.readableBytes() < 8) {
                log.error().attr("ledgerId", entry.getLedgerId()).attr("entryId", entry.getEntryId())
                        .log("Corrupt delay-storage entry shorter than the frame header; skipped");
                failedEntries.increment();
                return CompletableFuture.completedFuture(null);
            }
            buf.skipBytes(8);
            // Parse the metadata to strip deliverAtTime: a rewritten entry no longer needs a
            // delivery time, and keeping it would let a consumer re-delay it if its clock lags.
            ByteBuf metaAndPayload = buf.slice();
            MessageMetadata msgMetadata = Commands.parseMessageMetadata(metaAndPayload);
            if (!msgMetadata.hasDeliverAtTime()) {
                return CompletableFuture.completedFuture(buf.retainedSlice());
            }
            int payloadOffset = metaAndPayload.readerIndex();
            int payloadLength = metaAndPayload.readableBytes();
            msgMetadata.clearDeliverAtTime();
            int metadataSize = msgMetadata.getSerializedSize();
            ByteBuf rewritten = Unpooled.buffer(4 + metadataSize + payloadLength);
            rewritten.writeInt(metadataSize);
            msgMetadata.writeTo(rewritten);
            rewritten.writeBytes(buf, buf.readerIndex() + payloadOffset, payloadLength);
            return CompletableFuture.completedFuture(rewritten);
        } catch (Throwable t) {
            log.error().attr("ledgerId", entry.getLedgerId()).attr("entryId", entry.getEntryId())
                    .exceptionMessage(t)
                    .log("Corrupt delay-storage entry metadata; entry skipped");
            failedEntries.increment();
            return CompletableFuture.completedFuture(null);
        } finally {
            entry.release();
        }
    }

    // --------------------------------------------------------------------------------------------
    // Registry
    // --------------------------------------------------------------------------------------------

    private String bucketName(long seq) {
        return bucketNamePrefix + seq;
    }

    /**
     * Applies the mutation to the in-memory registry, then persists the whole state durably before
     * returning. The returned future completes when the mutated state is durable; concurrent
     * mutations are applied in memory immediately (so none is lost) and persisted in submission
     * order. A failed write is retried in the background with the latest state — by construction
     * the next successful write persists every earlier in-memory mutation too.
     */
    private CompletableFuture<Registry> updateRegistry(UnaryOperator<Registry> mutation) {
        CompletableFuture<Registry> result = new CompletableFuture<>();
        syncRegistry(() -> {
            registryState = mutation.apply(registryState);
            Registry applied = registryState;
            CompletableFuture<Void> write = enqueueRegistryWrite(applied);
            write.whenComplete((__, ex) -> {
                if (ex == null) {
                    registryDirty = false;
                    result.complete(applied);
                } else {
                    registryDirty = true;
                    log.warn().attr("topic", topic.getName()).exceptionMessage(ex)
                            .log("Failed to persist the delay-routing registry; retrying in 5s");
                    scheduleRegistryRetry();
                    result.completeExceptionally(FutureUtil.unwrapCompletionException(ex));
                }
            });
        });
        return result;
    }

    /** Serializes durable registry writes; must be called while holding {@link #registryLock}. */
    private CompletableFuture<Void> enqueueRegistryWrite(Registry registry) {
        registryWriteChain = registryWriteChain
                .handle((__, ___) -> null)
                .thenCompose(__ -> persistRegistry(registry));
        return registryWriteChain;
    }

    private CompletableFuture<Void> persistRegistry(Registry registry) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        businessLedger.asyncSetProperty(REGISTRY_PROPERTY, registry.encode(),
                new AsyncCallbacks.UpdatePropertiesCallback() {
                    @Override
                    public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                        future.complete(null);
                    }

                    @Override
                    public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                        future.completeExceptionally(exception);
                    }
                }, null);
        return future;
    }

    private void syncRegistry(Runnable action) {
        synchronized (registryLock) {
            action.run();
        }
    }

    private Registry currentRegistry() {
        synchronized (registryLock) {
            return registryState;
        }
    }

    /** Retries a failed registry write with the latest state, serialized behind the write chain. */
    private void scheduleRegistryRetry() {
        executor.schedule(this::retryRegistryWrite, 5, TimeUnit.SECONDS);
    }

    private void retryRegistryWrite() {
        if (closed.get() || !registryDirty) {
            return;
        }
        CompletableFuture<Void> write;
        synchronized (registryLock) {
            write = enqueueRegistryWrite(registryState);
        }
        write.whenComplete((__, ex) -> {
            if (ex == null) {
                registryDirty = false;
            } else if (!closed.get()) {
                executor.schedule(this::retryRegistryWrite, 5, TimeUnit.SECONDS);
            }
        });
    }

    /**
     * The bucket registry ({@code active=<seq>;sealed=<csv>;ckpt=<id>}), the only recovery anchor.
     */
    static final class Registry {
        static final String INITIAL = "active=-1;sealed=;ckpt=-1";
        final long activeSeq;
        final List<Long> sealed;
        final long checkpointLedgerId;
        /** Bucket being built by an interrupted-or-running compaction, or -1. */
        final long compactingNew;
        /** Sealed bucket whose long tail is being migrated away, or -1. */
        final long compactingOld;
        /**
         * seq → {minDeliverAt, maxDeliverAt, pendingBytes} for sealed buckets whose index was
         * spilled cold: recovery restores them metadata-only and scans lazily when they come due.
         */
        final Map<Long, long[]> sealedMeta;

        Registry(long activeSeq, List<Long> sealed, long checkpointLedgerId,
                long compactingNew, long compactingOld, Map<Long, long[]> sealedMeta) {
            this.activeSeq = activeSeq;
            this.sealed = sealed;
            this.checkpointLedgerId = checkpointLedgerId;
            this.compactingNew = compactingNew;
            this.compactingOld = compactingOld;
            this.sealedMeta = sealedMeta;
        }

        static Registry parse(String value) {
            long active = -1;
            List<Long> sealed = new ArrayList<>();
            long ckpt = -1;
            long compactingNew = -1;
            long compactingOld = -1;
            Map<Long, long[]> sealedMeta = new HashMap<>();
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
                } else if (part.startsWith("compacting=")) {
                    String pair = part.substring(11);
                    int colon = pair.indexOf(':');
                    if (colon > 0) {
                        compactingNew = Long.parseLong(pair.substring(0, colon));
                        compactingOld = Long.parseLong(pair.substring(colon + 1));
                    }
                } else if (part.startsWith("meta=")) {
                    parseSealedMeta(part.substring(5), sealedMeta);
                }
            }
            return new Registry(active, sealed, ckpt, compactingNew, compactingOld, sealedMeta);
        }

        /** Parses {@code seq:min:max:bytes,...}; malformed entries are skipped, not fatal. */
        private static void parseSealedMeta(String body, Map<Long, long[]> into) {
            if (body.isEmpty()) {
                return;
            }
            for (String entry : body.split(",")) {
                int c1 = entry.indexOf(':');
                int c2 = entry.indexOf(':', c1 + 1);
                int c3 = entry.indexOf(':', c2 + 1);
                if (c1 > 0 && c2 > c1 && c3 > c2) {
                    into.put(Long.parseLong(entry.substring(0, c1)), new long[]{
                            Long.parseLong(entry.substring(c1 + 1, c2)),
                            Long.parseLong(entry.substring(c2 + 1, c3)),
                            Long.parseLong(entry.substring(c3 + 1))});
                }
            }
        }

        String encode() {
            StringBuilder sb = new StringBuilder("active=").append(activeSeq).append(";sealed=");
            for (int i = 0; i < sealed.size(); i++) {
                if (i > 0) {
                    sb.append(',');
                }
                sb.append(sealed.get(i));
            }
            sb.append(";ckpt=").append(checkpointLedgerId);
            if (compactingNew >= 0) {
                sb.append(";compacting=").append(compactingNew).append(':').append(compactingOld);
            }
            if (!sealedMeta.isEmpty()) {
                sb.append(";meta=");
                // Deterministic order so the persisted string is stable across restarts.
                List<Long> seqs = new ArrayList<>(sealedMeta.keySet());
                seqs.sort(null);
                for (int i = 0; i < seqs.size(); i++) {
                    if (i > 0) {
                        sb.append(',');
                    }
                    long[] m = sealedMeta.get(seqs.get(i));
                    sb.append(seqs.get(i)).append(':').append(m[0]).append(':').append(m[1])
                            .append(':').append(m[2]);
                }
            }
            return sb.toString();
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
            // Dedupe: a seal recorded concurrently with this activation may already have put the
            // previous active bucket in the sealed list, and recovery must not open it twice.
            if (activeSeq >= 0 && activeSeq != seq && !next.contains(activeSeq)) {
                next.add(activeSeq);
            }
            return new Registry(seq, next, checkpointLedgerId, compactingNew, compactingOld,
                    sealedMeta);
        }

        Registry withSealed(long seq) {
            List<Long> next = new ArrayList<>(sealed);
            if (!next.contains(seq)) {
                next.add(seq);
            }
            return new Registry(activeSeq, next, checkpointLedgerId, compactingNew, compactingOld,
                    sealedMeta);
        }

        Registry withoutBucket(long seq) {
            List<Long> next = new ArrayList<>(sealed);
            next.remove(seq);
            Map<Long, long[]> nextMeta = sealedMeta;
            if (sealedMeta.containsKey(seq)) {
                nextMeta = new HashMap<>(sealedMeta);
                nextMeta.remove(seq);
            }
            return new Registry(activeSeq == seq ? -1 : activeSeq, next, checkpointLedgerId,
                    compactingNew, compactingOld, nextMeta);
        }

        Registry withCheckpointLedger(long ledgerId) {
            return new Registry(activeSeq, sealed, ledgerId, compactingNew, compactingOld,
                    sealedMeta);
        }

        /** Marks a compaction in flight so recovery discards the half-built target bucket. */
        Registry withCompacting(long newSeq, long oldSeq) {
            return new Registry(activeSeq, new ArrayList<>(sealed), checkpointLedgerId, newSeq,
                    oldSeq, sealedMeta);
        }

        /** Clears the compaction marker once the target is committed or discarded. */
        Registry withoutCompacting() {
            return new Registry(activeSeq, new ArrayList<>(sealed), checkpointLedgerId, -1, -1,
                    sealedMeta);
        }

        /** Records (or refreshes) the cold-index estimate for a spilled sealed bucket. */
        Registry withMeta(long seq, long minDeliverAt, long maxDeliverAt, long bytes) {
            Map<Long, long[]> next = new HashMap<>(sealedMeta);
            next.put(seq, new long[]{minDeliverAt, maxDeliverAt, bytes});
            return new Registry(activeSeq, sealed, checkpointLedgerId, compactingNew, compactingOld,
                    next);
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
     * Closes the router without waiting for the in-flight drain round: the timer stops and the
     * bucket managed ledgers close, but the buckets, the registry and the checkpoints stay — the
     * next owner recovers from them. A rewrite still running is abandoned with its watermark
     * unadvanced, so its entries are re-delivered (bounded by one checkpoint interval).
     */
    @Override
    public void close() {
        synchronized (this) {
            closed.set(true);
            cancelTimerLocked();
        }
        clearPrefetch();
        closeCheckpointHandle();
        closeRecoveredBuckets();
    }

    /**
     * Unload variant of {@link #close()}: refuses new drain rounds, waits at most
     * {@code timeoutMillis} for the in-flight round so its rewrites and checkpoint land (removing
     * the duplicate window on the next owner), then closes the handles. A timed-out round is
     * abandoned exactly like {@link #close()}.
     */
    public CompletableFuture<Void> closeAsync(long timeoutMillis) {
        CompletableFuture<Void> round;
        synchronized (this) {
            closed.set(true);
            cancelTimerLocked();
            round = currentRound;
        }
        clearPrefetch();
        CompletableFuture<Void> waited = round.handle((__, ___) -> null);
        if (timeoutMillis > 0) {
            waited = waited.orTimeout(timeoutMillis, TimeUnit.MILLISECONDS)
                    .exceptionally(ex -> null);
        }
        return waited.thenRun(() -> {
            closeCheckpointHandle();
            closeRecoveredBuckets();
        });
    }

    private void cancelTimerLocked() {
        synchronized (timerLock) {
            if (armedTimer != null) {
                armedTimer.cancel();
                armedTimer = null;
            }
            currentTarget = Long.MAX_VALUE;
        }
    }

    /** Closes the bucket managed ledgers currently held, e.g. before retrying a failed recovery. */
    private void closeRecoveredBuckets() {
        DelayBucket target;
        synchronized (this) {
            target = compactionTarget;
            compactionTarget = null;
            compactionInFlight = false;
        }
        if (target != null) {
            closeBucket(target);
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

    /**
     * Clears the delay storage on truncate while keeping the router usable: all buckets and the
     * checkpoint ledger are deleted and the registry is reset to its initial state. Best effort
     * against a concurrent drain (a truncate on a live, actively delayed topic is exceptional).
     */
    public CompletableFuture<Void> clear() {
        if (closed.get()) {
            return CompletableFuture.completedFuture(null);
        }
        Registry registry = currentRegistry();
        long checkpoint = registry.checkpointLedgerId >= 0
                ? registry.checkpointLedgerId : checkpointLedgerId;
        List<Long> seqs = new ArrayList<>(buckets.keySet());
        for (long seq : registry.allBuckets()) {
            if (!seqs.contains(seq)) {
                seqs.add(seq);
            }
        }
        // A half-built compaction target is not in the sealed list but still has storage.
        if (registry.compactingNew >= 0) {
            seqs.add(registry.compactingNew);
        }
        synchronized (this) {
            compactionInFlight = false;
            compactionTarget = null;
        }
        clearPrefetch();
        buckets.clear();
        activeSeq = -1;
        nextBucketSeq.set(0);
        checkpointLedgerId = -1;
        closeCheckpointHandle();
        pendingCheckpointRecord = null;
        synchronized (dedupLock) {
            producerSeqs.clear();
            dedupDirty.clear();
        }
        pendingDelayedBytes.set(0);
        for (long seq : seqs) {
            deleteBucketStorage(seq);
        }
        if (checkpoint >= 0) {
            deleteCheckpointLedger(checkpoint);
        }
        return updateRegistry(reg -> Registry.parse(Registry.INITIAL)).thenApply(__ -> null);
    }

    /** Deletes the whole delay storage on topic deletion (registry dies with the topic ledger). */
    public void delete() {
        // Enumerate from the durable registry too: on a router that was closed after an unload,
        // the bucket map is already empty but the storage still exists.
        Registry registry = currentRegistry();
        List<Long> seqs = new ArrayList<>(buckets.keySet());
        for (long seq : registry.allBuckets()) {
            if (!seqs.contains(seq)) {
                seqs.add(seq);
            }
        }
        // A half-built compaction target is not in the sealed list but still has storage.
        if (registry.compactingNew >= 0) {
            seqs.add(registry.compactingNew);
        }
        synchronized (this) {
            compactionInFlight = false;
            compactionTarget = null;
        }
        clearPrefetch();
        buckets.clear();
        for (long seq : seqs) {
            deleteBucketStorage(seq);
        }
        long checkpoint = registry.checkpointLedgerId >= 0
                ? registry.checkpointLedgerId : checkpointLedgerId;
        if (checkpoint >= 0) {
            deleteCheckpointLedger(checkpoint);
        }
        close();
    }

    // --------------------------------------------------------------------------------------------
    // Stats
    // --------------------------------------------------------------------------------------------

    /**
     * Whether the delay storage still holds entries that have not been rewritten to the business
     * ledger. Pending delayed messages are invisible to the subscription backlog, so a topic that
     * still holds them must not be collected by the inactive-topic GC.
     */
    public boolean hasPendingDelayedEntries() {
        if (!recoveryReady.isDone() || inflightAppends.get() > 0) {
            return true;
        }
        for (DelayBucket bucket : buckets.values()) {
            if (bucket.hasPendingEntries()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Estimated bytes of pending delayed messages: appended frame sizes minus the frame sizes of
     * entries successfully rewritten. Accounted into the topic backlog/stats so that delayed
     * messages are visible to quota enforcement before they reach the business ledger.
     */
    public long getPendingDelayedBytes() {
        return Math.max(0, pendingDelayedBytes.get());
    }

    /**
     * Snapshot of the delay-routing metrics, keyed like the bucket delayed-index stats
     * ({@link TopicMetricBean} maps) so the existing topic and namespace Prometheus aggregators
     * export them unchanged. Counters are cumulative; ratios are gauges reported as 0 until
     * there is traffic to divide by.
     */
    public Map<String, TopicMetricBean> genTopicMetricMap() {
        long now = System.currentTimeMillis();
        long activeBuckets = 0;
        long sealedBuckets = 0;
        long coldBuckets = 0;
        long indexEntries = 0;
        long stallAgeMs = 0;
        for (DelayBucket bucket : buckets.values()) {
            if (!bucket.indexLoaded) {
                coldBuckets++;
            }
            if (bucket.sealed) {
                sealedBuckets++;
            } else if (bucket.seq == activeSeq) {
                activeBuckets++;
            }
            indexEntries += bucket.indexCardinality();
            long stalledSince = bucket.stalledSince;
            if (stalledSince > 0) {
                stallAgeMs = Math.max(stallAgeMs, now - stalledSince);
            }
        }

        Map<String, TopicMetricBean> metrics = new HashMap<>();
        metrics.put(METRIC_ROUTE_IN_TOTAL,
                new TopicMetricBean(METRIC_ROUTE_IN_TOTAL, routedEntries.sum(), null));
        metrics.put(METRIC_ROUTE_IN_BYTES_TOTAL,
                new TopicMetricBean(METRIC_ROUTE_IN_BYTES_TOTAL, routedBytes.sum(), null));
        metrics.put(METRIC_ROUTE_DRAIN_TOTAL,
                new TopicMetricBean(METRIC_ROUTE_DRAIN_TOTAL, rewrittenEntries.sum(), null));
        metrics.put(METRIC_ROUTE_DRAIN_BYTES_TOTAL,
                new TopicMetricBean(METRIC_ROUTE_DRAIN_BYTES_TOTAL, rewrittenBytes.sum(), null));
        metrics.put(METRIC_ACTIVE_LEDGERS,
                new TopicMetricBean(METRIC_ACTIVE_LEDGERS, buckets.size(), null));
        metrics.put(METRIC_IN_MEMORY_INDEX_ENTRIES,
                new TopicMetricBean(METRIC_IN_MEMORY_INDEX_ENTRIES, indexEntries, null));
        metrics.put(METRIC_BUCKET_ACTIVE,
                new TopicMetricBean(METRIC_BUCKET_ACTIVE, activeBuckets, null));
        metrics.put(METRIC_BUCKET_SEALED,
                new TopicMetricBean(METRIC_BUCKET_SEALED, sealedBuckets, null));
        metrics.put(METRIC_BUCKET_COLD,
                new TopicMetricBean(METRIC_BUCKET_COLD, coldBuckets, null));
        metrics.put(METRIC_WATERMARK_STALL_AGE_MS,
                new TopicMetricBean(METRIC_WATERMARK_STALL_AGE_MS, stallAgeMs, null));
        metrics.put(METRIC_COMPACTION_EVENTS,
                new TopicMetricBean(METRIC_COMPACTION_EVENTS, compactionEvents.sum(), null));

        long drainBytes = rewrittenBytes.sum();
        metrics.put(METRIC_WRITE_AMPLIFICATION, new TopicMetricBean(METRIC_WRITE_AMPLIFICATION,
                drainBytes <= 0 ? 0 : (double) (routedBytes.sum() + drainBytes) / drainBytes, null));
        long coalescedEntries = rangeUsefulEntries.sum();
        metrics.put(METRIC_READ_COALESCE_RATIO, new TopicMetricBean(METRIC_READ_COALESCE_RATIO,
                coalescedEntries <= 0 ? 0 : 1 - (double) rangeReads.sum() / coalescedEntries, null));
        long usefulBytes = rangeUsefulBytes.sum();
        metrics.put(METRIC_READ_AMPLIFICATION, new TopicMetricBean(METRIC_READ_AMPLIFICATION,
                usefulBytes <= 0 ? 0 : (double) rangeReadBytes.sum() / usefulBytes, null));

        synchronized (statsLock) {
            deliveryLagMs.snapshot();
            long[] lagBuckets = deliveryLagMs.getBuckets();
            for (int i = 0; i < lagBuckets.length; i++) {
                if (lagBuckets[i] == 0) {
                    continue;
                }
                String quantile = i == DELIVERY_LAG_BOUNDARIES.length
                        ? "overflow" : Long.toString(DELIVERY_LAG_BOUNDARIES[i]);
                String[] labels = {"quantile", quantile};
                metrics.put(METRIC_DELIVERY_LAG_MS + joinKey(labels),
                        new TopicMetricBean(METRIC_DELIVERY_LAG_MS, lagBuckets[i], labels));
            }
            metrics.put(METRIC_DELIVERY_LAG_MS + "_count",
                    new TopicMetricBean(METRIC_DELIVERY_LAG_MS + "_count", deliveryLagMs.getCount(), null));
            metrics.put(METRIC_DELIVERY_LAG_MS + "_sum",
                    new TopicMetricBean(METRIC_DELIVERY_LAG_MS + "_sum", deliveryLagMs.getSum(), null));
        }
        return metrics;
    }

    private static String joinKey(String[] labelsAndValues) {
        return labelsAndValues.length == 0 ? "" : "_" + String.join("_", labelsAndValues);
    }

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

    long rangeReads() {
        return rangeReads.sum();
    }

    long rangeReadBytes() {
        return rangeReadBytes.sum();
    }

    long rangeUsefulBytes() {
        return rangeUsefulBytes.sum();
    }

    /** One popped index entry within a drain round. */
    private record Popped(long bucketTs, long ledgerId, long entryId) {
    }

    /** Captured state of a bucket about to be spilled cold (bounds, bytes, index size). */
    private record EvictionPlan(long minDeliverAt, long maxDeliverAt, long bytes, long cardinality) {
    }

    /** One coalesced range read and the entry-id → entry result it produces. */
    private record RangeRead(CompletableFuture<Map<Long, Entry>> future) {
    }

    /** Last sequence accepted per producer, plus the in-flight reservation. Guarded by dedupLock. */
    private static final class ProducerSeqState {
        long durableSeq = -1;
        long pendingSeq = -1;
        CompletableFuture<long[]> pending;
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
        /** When the watermark last failed to advance (ms), or -1 while it is making progress. */
        volatile long stalledSince = -1;
        /** True while this bucket's surviving long tail is being migrated to a fresh bucket. */
        volatile boolean compacting;
        /** True while the index is resident; false for a cold (spilled) sealed bucket. */
        volatile boolean indexLoaded = true;
        /** First 512ms key covered by the index while it is cold (valid when !indexLoaded). */
        long pendingFirstTs = Long.MAX_VALUE;
        /** Bytes of pending entries owned by this bucket: exact while loaded, estimate while cold. */
        long pendingBytes;
        /** In-flight lazy load of a cold bucket's index. Guarded by this. */
        CompletableFuture<Void> pendingLoad;
        /** True while a memory-cap eviction is spilling this bucket's index. */
        volatile boolean evictionPending;
        /** Appends that are durable but not yet indexed. Guarded by this. */
        private long inflightAppends;
        /** True while a reclaim is durably dropping the bucket from the registry. Guarded by this. */
        private boolean reclaiming;

        final long createdAt = System.currentTimeMillis();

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
            if (!indexLoaded) {
                return pendingFirstTs;
            }
            return index.isEmpty() ? Long.MAX_VALUE : index.firstLongKey();
        }

        synchronized boolean hasPendingEntries() {
            return indexLoaded ? !index.isEmpty() : pendingFirstTs != Long.MAX_VALUE;
        }

        /** Tracks the bytes of entries this bucket owns (framed length, pending rewrite). */
        synchronized void addPendingBytes(long delta) {
            pendingBytes += delta;
        }

        /** Restores a spilled sealed bucket metadata-only: no scan, the index stays unloaded. */
        synchronized void restoreCold(long minDeliverAt, long maxDeliverAt, long bytes) {
            indexLoaded = false;
            this.minDeliverAt = minDeliverAt;
            this.maxDeliverAt = maxDeliverAt;
            pendingFirstTs = roundUp(minDeliverAt);
            pendingBytes = bytes;
        }

        /**
         * Freezes a loaded sealed bucket for spilling when it is not yet due. Returns the captured
         * bounds/bytes/cardinality, or null when the bucket must stay resident.
         */
        synchronized EvictionPlan beginEviction(long now) {
            if (!indexLoaded || evictionPending || compacting || reclaiming || inflightAppends > 0
                    || !sealed || index.isEmpty() || firstBucketTs() <= now) {
                return null;
            }
            evictionPending = true;
            return new EvictionPlan(minDeliverAt, maxDeliverAt, pendingBytes, indexCardinality());
        }

        /** Spills the index once its cold estimate is durable; the bytes stay globally accounted. */
        synchronized void evictIndex(long minDeliverAt, long maxDeliverAt, long bytes) {
            index.clear();
            indexLoaded = false;
            this.minDeliverAt = minDeliverAt;
            this.maxDeliverAt = maxDeliverAt;
            pendingFirstTs = roundUp(minDeliverAt);
            pendingBytes = bytes;
            evictionPending = false;
        }

        synchronized void abortEviction() {
            evictionPending = false;
        }

        /** Number of entries currently in the in-memory index (all 512ms buckets). */
        synchronized long indexCardinality() {
            long count = 0;
            for (Long2ObjectRBTreeMap<LongBitmap> byLedger : index.values()) {
                for (LongBitmap bitmap : byLedger.values()) {
                    count += bitmap.cardinality();
                }
            }
            return count;
        }

        /** Reserves an in-flight append slot; false when frozen for compaction. */
        synchronized boolean beginAppend() {
            if (compacting) {
                return false;
            }
            inflightAppends++;
            return true;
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
            // A cold bucket is never reclaimed on its empty (unloaded) index: it must be loaded
            // and found fully drained, or its pending entries would be deleted unseen.
            return indexLoaded && sealed && !reclaiming && !compacting && !evictionPending
                    && index.isEmpty() && inflightAppends == 0
                    && drainedThroughBucketTs >= roundUp(maxDeliverAt);
        }

        /**
         * Starts compaction when this sealed bucket keeps almost nothing alive: fewer than
         * {@code minAliveRatio} of the entries it ever held remain pending. A ratio <= 0 disables
         * compaction; a bucket that is already compacted (or still mostly live) declines.
         */
        synchronized boolean beginCompacting(double minAliveRatio) {
            // An in-flight append may still index into this bucket after the snapshot is taken;
            // freezing now would let the migration miss it and delete the entry with the source.
            if (compacting || !sealed || index.isEmpty() || inflightAppends > 0
                    || minAliveRatio <= 0) {
                return false;
            }
            long alive = 0;
            for (var byLedger : index.values()) {
                for (LongBitmap bitmap : byLedger.values()) {
                    alive += bitmap.cardinality();
                }
            }
            long total = ledger.getNumberOfEntries();
            if (total <= 0 || alive >= minAliveRatio * total) {
                return false;
            }
            compacting = true;
            return true;
        }

        synchronized void endCompacting() {
            compacting = false;
        }

        synchronized boolean beginReclaim() {
            if (reclaiming) {
                return false;
            }
            reclaiming = true;
            return true;
        }

        synchronized void abortReclaim() {
            reclaiming = false;
        }

        synchronized boolean trySeal(int maxEntries, long maxBytes, long maxAgeMillis, long now) {
            if (sealed) {
                return false;
            }
            if (ledger.getNumberOfEntries() < maxEntries
                    && ledger.getTotalSize() < maxBytes
                    && now - createdAt < maxAgeMillis) {
                return false;
            }
            sealed = true;
            return true;
        }
    }
}
