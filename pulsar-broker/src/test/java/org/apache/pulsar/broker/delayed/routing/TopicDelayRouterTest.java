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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Answers.RETURNS_SELF;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.api.CreateBuilder;
import org.apache.bookkeeper.client.api.DeleteBuilder;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.OpenBuilder;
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
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;
import org.apache.pulsar.common.protocol.Commands;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Exercises {@link TopicDelayRouter} against in-memory managed-ledger and BookKeeper doubles:
 * the producer-visible position, the due-timer behavior, sealing, write-back failures with
 * bounded retry, recovery after "unload" (registry + scan + checkpoint watermark), reclaim
 * and delete.
 */
public class TopicDelayRouterTest {

    private static final String TOPIC_NAME = "persistent://tns/ns/topic";

    /** name → entries (framed bytes), standing in for the managed-ledger factory store. */
    private final Map<String, List<byte[]>> mlStore = new ConcurrentHashMap<>();
    /** name → properties, standing in for the managed-ledger metadata. */
    private final Map<String, Map<String, String>> mlProperties = new ConcurrentHashMap<>();
    /** name → the managed-ledger double the factory handed out (to reconfigure per test). */
    private final Map<String, ManagedLedger> ledgerMocks = new ConcurrentHashMap<>();
    private final List<String> deletedLedgers = new CopyOnWriteArrayList<>();
    /** Ledger names whose double reports no ranged-read support (exercises the per-entry path). */
    private final List<String> noRangeReads = new CopyOnWriteArrayList<>();
    private final AtomicLong ledgerIds = new AtomicLong();
    /** name → ledger id: a reopen of the same managed ledger keeps its id, like the real store. */
    private final Map<String, Long> ledgerIdByName = new ConcurrentHashMap<>();

    /** checkpoint ledger id → records, standing in for the BookKeeper checkpoint ledger. */
    private final Map<Long, List<byte[]>> checkpointStore = new ConcurrentHashMap<>();
    private final AtomicLong checkpointIds = new AtomicLong(100);

    private ScheduledExecutorService executor;
    private Timer hostTimer;
    private ManagedLedgerFactory factory;
    private ManagedLedger businessLedger;
    private List<byte[]> businessEntries;
    private TopicDelayRouter router;
    /** Overridable compaction threshold; routers built after a test sets it inherit the value. */
    private double compactionMinAliveRatio = 0.10;
    /** Overridable in-memory index cap; routers built after a test sets it inherit the value. */
    private int maxInMemoryIndexEntries = 500_000;
    /**
     * Overridable index-segment size; routers built after a test sets it inherit the value. The
     * default 0 keeps the whole-index (version 1) snapshot path, so the snapshot tests exercise it;
     * segmented tests raise it to a small value to force multiple segments.
     */
    private int indexSegmentEntries = 0;

    @BeforeMethod
    void setUp() throws Exception {
        // TestNG runs all methods on one instance: reset the fake stores per method.
        mlStore.clear();
        mlProperties.clear();
        ledgerMocks.clear();
        deletedLedgers.clear();
        noRangeReads.clear();
        ledgerIds.set(0);
        ledgerIdByName.clear();
        checkpointStore.clear();
        checkpointIds.set(100);
        compactionMinAliveRatio = 0.10;
        maxInMemoryIndexEntries = 500_000;
        indexSegmentEntries = 0;
        executor = Executors.newSingleThreadScheduledExecutor();
        hostTimer = new HashedWheelTimer(new DefaultThreadFactory("test-delay-wheel"), 100,
                TimeUnit.MILLISECONDS);

        factory = mock(ManagedLedgerFactory.class);
        doAnswer(inv -> {
            // A real factory creates the managed ledger when opening a name that does not exist.
            String name = inv.getArgument(0);
            AsyncCallbacks.OpenLedgerCallback cb = inv.getArgument(2);
            mlStore.computeIfAbsent(name, k -> new CopyOnWriteArrayList<>());
            mlProperties.computeIfAbsent(name, k -> new ConcurrentHashMap<>());
            ManagedLedger ledger = fakeLedger(name);
            ledgerMocks.put(name, ledger);
            cb.openLedgerComplete(ledger, null);
            return null;
        }).when(factory).asyncOpen(any(), any(ManagedLedgerConfig.class),
                any(AsyncCallbacks.OpenLedgerCallback.class), any(), any());
        doAnswer(inv -> {
            String name = inv.getArgument(0);
            AsyncCallbacks.DeleteLedgerCallback cb = inv.getArgument(1);
            if (mlStore.remove(name) != null) {
                mlProperties.remove(name);
                deletedLedgers.add(name);
                cb.deleteLedgerComplete(null);
            } else {
                cb.deleteLedgerFailed(new ManagedLedgerException("Managed ledger not found: " + name), null);
            }
            return null;
        }).when(factory).asyncDelete(any(), any(AsyncCallbacks.DeleteLedgerCallback.class), any());

        BookKeeper bookKeeper = mockBookKeeper();

        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getDefaultManagedLedgerFactory()).thenReturn(factory);
        when(pulsar.getBookKeeperClient()).thenReturn(bookKeeper);
        when(pulsar.getConfig()).thenReturn(serviceConfig());
        when(pulsar.getExecutor()).thenReturn(executor);

        businessEntries = mlStore.computeIfAbsent("business", k -> new CopyOnWriteArrayList<>());
        mlProperties.computeIfAbsent("business", k -> new ConcurrentHashMap<>());
        businessLedger = fakeLedger("business");

        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(TOPIC_NAME);
        when(topic.getManagedLedger()).thenReturn(businessLedger);

        router = new TopicDelayRouter(topic, pulsar, hostTimer);
        router.start();
    }

    @AfterMethod
    void tearDown() {
        router.close();
        hostTimer.stop();
        executor.shutdownNow();
    }

    // ---------------------------------------------------------------------------------------------
    // Write path
    // ---------------------------------------------------------------------------------------------

    @Test
    public void appendReturnsBucketPosition() throws Exception {
        long[] position = router.append(System.currentTimeMillis() + 60_000, payload("hello"))
                .get(5, TimeUnit.SECONDS);

        // ledgerId 1 is the business fake; the first bucket gets ledgerId 2.
        assertThat(position).containsExactly(2L, 0L);
        assertThat(router.routedEntries()).isEqualTo(1);
        assertThat(mlStore).containsKey(bucketName(1));
    }

    @Test
    public void rewritesToBusinessLedgerWhenDue() {
        router.append(System.currentTimeMillis() + 300, payload("hello"));

        ArgumentCaptor<ByteBuf> body = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(8000)).asyncAddEntry(body.capture(), any(), any());
        assertThat(payloadOf(body.getValue())).isEqualTo("hello");
        assertThat(router.rewrittenEntries()).isEqualTo(1);
    }

    @Test
    public void stripsDeliverAtTimeWhenRewriting() {
        long deliverAt = System.currentTimeMillis() + 200;
        router.append(deliverAt, delayedPayload("stripped", deliverAt));

        Awaitility.await().atMost(8, TimeUnit.SECONDS)
                .until(() -> !businessEntries.isEmpty());
        ByteBuf rewritten = Unpooled.wrappedBuffer(businessEntries.get(0));
        MessageMetadata metadata = Commands.parseMessageMetadata(rewritten);
        assertThat(metadata.hasDeliverAtTime()).isFalse();
        assertThat(payloadOf(Unpooled.wrappedBuffer(businessEntries.get(0)))).isEqualTo("stripped");
    }

    @Test
    public void holdsBackUntilDueThenDelivers() throws Exception {
        router.append(System.currentTimeMillis() + 1500, payload("later"));

        Thread.sleep(700);
        verify(businessLedger, org.mockito.Mockito.never())
                .asyncAddEntry(any(ByteBuf.class), any(), any());

        verify(businessLedger, timeout(8000)).asyncAddEntry(any(ByteBuf.class), any(), any());
    }

    @Test
    public void heldBackKeyRearmsTheTimer() {
        long now = System.currentTimeMillis();
        router.append(now + 200, payload("first"));
        router.append(now + 2500, payload("second"));

        ArgumentCaptor<ByteBuf> first = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(5000)).asyncAddEntry(first.capture(), any(), any());
        assertThat(payloadOf(first.getValue())).isEqualTo("first");

        // A fresh captor: the times(2) verification re-captures every matching invocation.
        ArgumentCaptor<ByteBuf> all = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(10000).times(2)).asyncAddEntry(all.capture(), any(), any());
        assertThat(all.getAllValues()).extracting(this::payloadOf)
                .containsExactly("first", "second");
    }

    @Test
    public void deduplicatesProducerRetriesOfDelayedMessages() throws Exception {
        ScheduledExecutorService silent = mock(ScheduledExecutorService.class);
        TopicDelayRouter local = newRouter(silent, true);
        long deliverAt = System.currentTimeMillis() + 60_000;

        local.append(deliverAt, payload("once", 7)).get(5, TimeUnit.SECONDS);
        long[] retry = local.append(deliverAt, payload("once", 7)).get(5, TimeUnit.SECONDS);

        // The retry of an already-routed sequence is acknowledged without a second bucket entry.
        assertThat(retry).containsExactly(-1L, -1L);
        assertThat(mlStore.get(bucketName(1))).hasSize(1);

        // A newer sequence from the same producer is still routed.
        local.append(deliverAt, payload("next", 8)).get(5, TimeUnit.SECONDS);
        assertThat(mlStore.get(bucketName(1))).hasSize(2);
        local.close();
    }

    // ---------------------------------------------------------------------------------------------
    // Sealing
    // ---------------------------------------------------------------------------------------------

    @Test
    public void sealsAndContinuesInANewBucket() {
        router.overrideBucketMaxEntriesForTest(2);
        long now = System.currentTimeMillis();
        router.append(now + 200, payload("a"));
        router.append(now + 200, payload("b"));
        router.append(now + 200, payload("c")); // seals bucket 1, lands in bucket 2

        ArgumentCaptor<ByteBuf> bodies = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(8000).times(3)).asyncAddEntry(bodies.capture(), any(), any());
        assertThat(bodies.getAllValues()).extracting(this::payloadOf)
                .containsExactlyInAnyOrder("a", "b", "c");
        // Only the sealed, fully drained bucket 1 is reclaimed; bucket 2 is still active
        // (one entry, cap 2) and stays until it seals and drains or the topic is deleted.
        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() ->
                deletedLedgers.contains(bucketName(1)));
        assertThat(deletedLedgers).doesNotContain(bucketName(2));
        assertThat(mlStore).containsKey(bucketName(2));
    }

    // ---------------------------------------------------------------------------------------------
    // Failure retry
    // ---------------------------------------------------------------------------------------------

    @Test
    public void failedRewriteIsRetriedOnTheNextRound() {
        doAnswer(inv -> {
            AsyncCallbacks.AddEntryCallback cb = inv.getArgument(1);
            cb.addFailed(new ManagedLedgerException("business ledger unavailable"), null);
            return null;
        }).doAnswer(inv -> {
            ByteBuf body = inv.getArgument(0);
            AsyncCallbacks.AddEntryCallback cb = inv.getArgument(1);
            captureBusiness(body);
            cb.addComplete(PositionFactory.create(999, 0), body, null);
            return null;
        }).when(businessLedger).asyncAddEntry(any(ByteBuf.class), any(), any());

        router.append(System.currentTimeMillis() + 200, payload("retry-me"));

        // The first rewrite fails, the entry re-enters the index and is retried on the next tick.
        verify(businessLedger, timeout(10000).times(2)).asyncAddEntry(any(ByteBuf.class), any(), any());
        assertThat(router.failedEntries()).isEqualTo(1);
        assertThat(router.rewrittenEntries()).isEqualTo(1);
    }

    // ---------------------------------------------------------------------------------------------
    // Coalesced reads
    // ---------------------------------------------------------------------------------------------

    @Test
    public void coalescesGappedReadsAndSkipsHoles() throws Exception {
        // A router whose timer never fires: the round is driven explicitly, so the three appends
        // are all durable and indexed before the drain starts.
        ScheduledExecutorService silent = mock(ScheduledExecutorService.class);
        TopicDelayRouter local = newRouter(silent);
        long now = System.currentTimeMillis();
        CompletableFuture<long[]> first = local.append(now - 1000, payload("due-a"));
        CompletableFuture<long[]> middle = local.append(now + 60_000, payload("future"));
        CompletableFuture<long[]> last = local.append(now - 900, payload("due-b"));
        CompletableFuture.allOf(first, middle, last).get(5, TimeUnit.SECONDS);

        local.rewriteDue().get(5, TimeUnit.SECONDS);

        // Entry ids 0 and 2 are due and share one range read across the far-future hole (id 1);
        // the hole is read but never rewritten.
        assertThat(local.rangeReads()).isEqualTo(1);
        assertThat(local.rangeReadBytes()).isGreaterThan(local.rangeUsefulBytes());
        assertThat(businessEntries).hasSize(2);
        assertThat(businessEntries)
                .extracting(body -> payloadOf(Unpooled.wrappedBuffer(body)))
                .containsExactly("due-a", "due-b");

        // One range read served two due entries across a hole read but not rewritten.
        Map<String, TopicMetricBean> metrics = local.genTopicMetricMap();
        assertThat(metrics.get(DelayRoutingStats.METRIC_READ_COALESCE_RATIO).value)
                .isBetween(0.0, 1.0);
        assertThat(metrics.get(DelayRoutingStats.METRIC_READ_AMPLIFICATION).value)
                .isGreaterThan(1.0);
        local.close();
    }

    @Test
    public void readAheadCachesTheDueBodies() {
        // A key-aligned due time keeps the prefetch lead wake and the due wake distinct, with a
        // single prefetch attempt (no 512ms round-up slip past the lead).
        long deliverAt = DelayBucket.roundUp(System.currentTimeMillis() + 1500);
        router.append(deliverAt, payload("ahead"));

        ArgumentCaptor<ByteBuf> body = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(10000)).asyncAddEntry(body.capture(), any(), any());
        assertThat(payloadOf(body.getValue())).isEqualTo("ahead");
        // The drain found the body in the read-ahead cache: it issued no range read of its own,
        // and the prefetch read is excluded from the drain's read-amplification metrics.
        assertThat(router.rangeReads()).isZero();
        assertThat(router.rewrittenEntries()).isEqualTo(1);
    }

    @Test
    public void readAheadFailureFallsBackToAnOrdinaryDrainRead() throws Exception {
        long deliverAt = DelayBucket.roundUp(System.currentTimeMillis() + 1500);
        router.append(deliverAt, payload("fallback")).get(5, TimeUnit.SECONDS);
        // Wait for the bucket ledger to be opened, then make the first range read (the prefetch,
        // which fires before the due time) never complete; the drain must read on its own.
        Awaitility.await().atMost(2, TimeUnit.SECONDS)
                .until(() -> ledgerMocks.containsKey(bucketName(1)));
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        AtomicLong calls = new AtomicLong();
        doAnswer(inv -> {
            if (calls.getAndIncrement() == 0) {
                return new CompletableFuture<List<Entry>>(); // the prefetch never lands
            }
            long ledgerId = inv.getArgument(0);
            long from = inv.getArgument(1);
            long to = inv.getArgument(2);
            List<Entry> entries = new ArrayList<>();
            List<byte[]> store = mlStore.get(bucketName(1));
            for (long id = from; id <= to && id < store.size(); id++) {
                entries.add(fakeMlEntry(ledgerId, id, store.get((int) id)));
            }
            return CompletableFuture.completedFuture(entries);
        }).when(bucketLedger).readEntriesRange(anyLong(), anyLong(), anyLong());

        ArgumentCaptor<ByteBuf> body = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(10000)).asyncAddEntry(body.capture(), any(), any());
        assertThat(payloadOf(body.getValue())).isEqualTo("fallback");
        // The drain read for itself and was counted; a missed prefetch only costs that read.
        assertThat(router.rangeReads()).isEqualTo(1);
    }

    @Test
    public void exportsRoutingMetrics() throws Exception {
        router.append(System.currentTimeMillis() - 10, payload("metrics")).get(5, TimeUnit.SECONDS);
        Awaitility.await().atMost(8, TimeUnit.SECONDS)
                .until(() -> router.rewrittenEntries() == 1);

        Map<String, TopicMetricBean> metrics = router.genTopicMetricMap();
        assertThat(metrics.get(DelayRoutingStats.METRIC_ROUTE_IN_TOTAL).value).isEqualTo(1);
        assertThat(metrics.get(DelayRoutingStats.METRIC_ROUTE_IN_BYTES_TOTAL).value).isGreaterThan(0);
        assertThat(metrics.get(DelayRoutingStats.METRIC_ROUTE_DRAIN_TOTAL).value).isEqualTo(1);
        assertThat(metrics.get(DelayRoutingStats.METRIC_ROUTE_DRAIN_BYTES_TOTAL).value).isGreaterThan(0);
        assertThat(metrics.get(DelayRoutingStats.METRIC_ACTIVE_LEDGERS).value).isEqualTo(1);
        assertThat(metrics.get(DelayRoutingStats.METRIC_IN_MEMORY_INDEX_ENTRIES).value).isZero();
        assertThat(metrics.get(DelayRoutingStats.METRIC_BUCKET_ACTIVE).value).isEqualTo(1);
        assertThat(metrics.get(DelayRoutingStats.METRIC_BUCKET_SEALED).value).isZero();
        assertThat(metrics.get(DelayRoutingStats.METRIC_WRITE_AMPLIFICATION).value).isGreaterThan(1.0);
        assertThat(metrics.get(DelayRoutingStats.METRIC_DELIVERY_LAG_MS + "_count").value).isEqualTo(1);
        assertThat(metrics.get(DelayRoutingStats.METRIC_DELIVERY_LAG_MS + "_sum").value)
                .isGreaterThanOrEqualTo(10);
    }

    // ---------------------------------------------------------------------------------------------
    // Recovery
    // ---------------------------------------------------------------------------------------------

    @Test
    public void recoveryAfterUnloadDeliversPendingEntries() throws Exception {
        long due = System.currentTimeMillis() + 5000;
        assertThat(router.append(due, payload("survivor")).get(5, TimeUnit.SECONDS)).isNotNull();

        router.close(); // unload: buckets, registry and checkpoints stay in the fake factory

        TopicDelayRouter recovered = newRouter();
        recovered.start();
        assertThat(recovered.recoveredBuckets()).isEqualTo(1);

        ArgumentCaptor<ByteBuf> bodies = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(15000)).asyncAddEntry(bodies.capture(), any(), any());
        assertThat(payloadOf(bodies.getValue())).isEqualTo("survivor");
    }

    @Test
    public void checkpointSuppressesRedeliveryAfterRecovery() throws Exception {
        router.append(System.currentTimeMillis() + 200, payload("once")).get(5, TimeUnit.SECONDS);
        verify(businessLedger, timeout(8000)).asyncAddEntry(any(ByteBuf.class), any(), any());
        // Let the checkpoint append land (it is async and best-effort).
        awaitCheckpointRecorded();

        router.close();
        TopicDelayRouter recovered = newRouter();
        recovered.start();

        // The watermark from the checkpoint ledger skips the delivered entry on the recovery scan.
        verify(businessLedger, timeout(3000).times(1)).asyncAddEntry(any(ByteBuf.class), any(), any());
    }

    @Test
    public void recoveredDrainedSealedBucketIsReclaimed() throws Exception {
        router.close(); // not used: the state below simulates a crash after delivery, before reclaim
        long deliverAt = System.currentTimeMillis() - 60_000; // long due
        ByteBuf framed = Unpooled.buffer(8 + 4);
        framed.writeLong(deliverAt);
        framed.writeBytes("done".getBytes(StandardCharsets.UTF_8));
        byte[] entry = new byte[framed.readableBytes()];
        framed.getBytes(0, entry);
        framed.release();
        mlStore.put(bucketName(1), new CopyOnWriteArrayList<>(List.of(entry)));

        // The checkpoint says bucket 1 is drained through the entry's bucket key.
        long checkpointLedger = 99;
        java.nio.ByteBuffer record = java.nio.ByteBuffer.allocate(16);
        record.putLong(1).putLong(DelayBucket.roundUp(deliverAt));
        checkpointStore.put(checkpointLedger,
                new CopyOnWriteArrayList<>(List.of(record.array())));
        mlProperties.get("business").put(TopicDelayRouter.REGISTRY_PROPERTY,
                "active=1;sealed=1;ckpt=" + checkpointLedger);

        TopicDelayRouter recovered = newRouter();
        recovered.start();
        assertThat(recovered.recoveredBuckets()).isEqualTo(1);

        // The index comes up empty (the watermark covers the only entry) and the bucket is
        // sealed: the recovery-completion round must reclaim it — otherwise it leaks forever —
        // and the covered entry must not be redelivered.
        Awaitility.await().atMost(8, TimeUnit.SECONDS)
                .until(() -> deletedLedgers.contains(bucketName(1)));
        verify(businessLedger, org.mockito.Mockito.never())
                .asyncAddEntry(any(ByteBuf.class), any(), any());
    }

    @Test
    public void recoveryReadsBucketEntriesInScanBatches() throws Exception {
        long due = System.currentTimeMillis() + 60_000;
        // More entries than one scan batch: the walk must chain several ranged reads.
        int count = TopicDelayRouter.SCAN_READ_BATCH + 3;
        List<byte[]> entries = new ArrayList<>();
        long expectedBytes = 0;
        for (int i = 0; i < count; i++) {
            byte[] framed = framedDelayed(due + i, "m" + i);
            entries.add(framed);
            expectedBytes += framed.length;
        }
        mlStore.put(bucketName(1), new CopyOnWriteArrayList<>(entries));
        mlProperties.get("business").put(TopicDelayRouter.REGISTRY_PROPERTY,
                "active=1;sealed=;ckpt=-1");

        TopicDelayRouter recovered = newRouter();
        recovered.start();

        assertThat(recovered.recoveredBuckets()).isEqualTo(1);
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        // ceil(count / batch) ranged reads, and never one read per entry.
        verify(bucketLedger, times(2)).readEntriesRange(anyLong(), anyLong(), anyLong());
        verify(bucketLedger, never()).asyncReadEntry(any(), any(), any());
        assertThat(recovered.getPendingDelayedBytes()).isEqualTo(expectedBytes);
        recovered.close();
    }

    @Test
    public void recoveryFallsBackToPerEntryReadsWithoutRangeSupport() throws Exception {
        long due = System.currentTimeMillis() + 60_000;
        byte[] entry = framedDelayed(due, "legacy");
        mlStore.put(bucketName(1), new CopyOnWriteArrayList<>(List.of(entry)));
        mlProperties.get("business").put(TopicDelayRouter.REGISTRY_PROPERTY,
                "active=1;sealed=;ckpt=-1");
        // A managed-ledger double (or a shadow ledger) without ranged reads must still recover.
        noRangeReads.add(bucketName(1));

        TopicDelayRouter recovered = newRouter();
        recovered.start();

        assertThat(recovered.recoveredBuckets()).isEqualTo(1);
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        verify(bucketLedger).asyncReadEntry(any(), any(), any());
        verify(bucketLedger, never()).readEntriesRange(anyLong(), anyLong(), anyLong());
        assertThat(recovered.getPendingDelayedBytes()).isEqualTo(entry.length);
        recovered.close();
    }

    // ---------------------------------------------------------------------------------------------
    // Cold (spilled) index: metadata-only recovery and lazy load
    // ---------------------------------------------------------------------------------------------

    @Test
    public void restoresSpilledSealedBucketsColdAndScansThemWhenDue() throws Exception {
        long deliverAt = System.currentTimeMillis() + 1500;
        byte[] entry = framedDelayed(deliverAt, "cold");
        mlStore.put(bucketName(1), new CopyOnWriteArrayList<>(List.of(entry)));
        // A spilled bucket carries its index bounds/bytes in the registry: recovery must not scan.
        mlProperties.get("business").put(TopicDelayRouter.REGISTRY_PROPERTY,
                "active=-1;sealed=1;ckpt=-1;meta=1:" + deliverAt + ":" + deliverAt + ":"
                        + entry.length);

        TopicDelayRouter recovered = newRouter();
        recovered.start();

        // Recovered metadata-only: no index in memory, the estimate is still accounted pending.
        assertThat(recovered.recoveredBuckets()).isEqualTo(1);
        assertThat(recovered.genTopicMetricMap().get(DelayRoutingStats.METRIC_BUCKET_COLD).value)
                .isEqualTo(1);
        assertThat(recovered.genTopicMetricMap()
                .get(DelayRoutingStats.METRIC_IN_MEMORY_INDEX_ENTRIES).value).isZero();
        assertThat(recovered.getPendingDelayedBytes()).isEqualTo(entry.length);
        assertThat(recovered.hasPendingDelayedEntries()).isTrue();

        // Once the first key comes due the bucket is scanned back and delivered.
        ArgumentCaptor<ByteBuf> bodies = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(8000)).asyncAddEntry(bodies.capture(), any(), any());
        assertThat(payloadOf(bodies.getValue())).isEqualTo("cold");
        recovered.close();
    }

    // ---------------------------------------------------------------------------------------------
    // Index snapshots: persisted at seal, decoded at recovery
    // ---------------------------------------------------------------------------------------------

    @Test
    public void sealedBucketPersistsIndexSnapshotAndRecoversWithoutScanning() throws Exception {
        router.overrideBucketMaxEntriesForTest(1);
        long due = System.currentTimeMillis() + 60_000;
        long frameBytes = framedDelayed(due, "snapshot").length;
        assertThat(router.append(due, payload("snapshot")).get(5, TimeUnit.SECONDS)).isNotNull();

        // The seal appended a marked snapshot entry after the frame, and the registry names it.
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY)
                        .contains("snap=1:"));
        List<byte[]> store = mlStore.get(bucketName(1));
        assertThat(store).hasSize(2);
        assertThat(store.get(1)[0]).isEqualTo(TopicDelayRouter.SNAPSHOT_MARKER);

        router.close();
        TopicDelayRouter recovered = newRouter();
        recovered.start();

        assertThat(recovered.recoveredBuckets()).isEqualTo(1);
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        // Exactly one read, of the snapshot entry itself: the bucket ledger is never scanned.
        verify(bucketLedger, times(1)).asyncReadEntry(any(), any(), any());
        verify(bucketLedger, never()).readEntriesRange(anyLong(), anyLong(), anyLong());
        // The snapshot entry is metadata, not a delayed message: only the frame is pending.
        assertThat(recovered.getPendingDelayedBytes()).isEqualTo(frameBytes);
        recovered.close();
    }

    @Test
    public void snapshotRecoverySkipsKeysCoveredByTheCheckpointWatermark() throws Exception {
        ScheduledExecutorService silent = mock(ScheduledExecutorService.class);
        TopicDelayRouter local = newRouter(silent);
        local.overrideBucketMaxEntriesForTest(2);
        // More than one 512ms key in the past, so its rounded key is due when the round runs.
        long due = System.currentTimeMillis() - 1000;
        long later = System.currentTimeMillis() + 1500;
        long laterBytes = framedDelayed(later, "later").length;
        local.append(due, payload("done")).get(5, TimeUnit.SECONDS);
        local.append(later, payload("later")).get(5, TimeUnit.SECONDS); // seals bucket 1
        assertThat(mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY))
                .contains("sealed=1").contains("snap=1:");

        local.rewriteDue().get(5, TimeUnit.SECONDS);
        verify(businessLedger, timeout(3000)).asyncAddEntry(any(ByteBuf.class), any(), any());
        awaitCheckpointRecorded();
        local.close();

        TopicDelayRouter recovered = newRouter();
        recovered.start();

        assertThat(recovered.recoveredBuckets()).isEqualTo(1);
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        verify(bucketLedger, times(1)).asyncReadEntry(any(), any(), any());
        verify(bucketLedger, never()).readEntriesRange(anyLong(), anyLong(), anyLong());
        // The delivered key is filtered out by the watermark; only the still-pending key remains.
        assertThat(recovered.getPendingDelayedBytes()).isEqualTo(laterBytes);

        ArgumentCaptor<ByteBuf> bodies = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(8000).times(2)).asyncAddEntry(bodies.capture(), any(), any());
        assertThat(bodies.getAllValues()).extracting(this::payloadOf)
                .containsExactly("done", "later");
        recovered.close();
    }

    @Test
    public void unreadableSnapshotFallsBackToAFullScan() throws Exception {
        router.overrideBucketMaxEntriesForTest(1);
        long due = System.currentTimeMillis() + 60_000;
        long frameBytes = framedDelayed(due, "fallback").length;
        router.append(due, payload("fallback")).get(5, TimeUnit.SECONDS);
        router.close();

        List<byte[]> store = mlStore.get(bucketName(1));
        assertThat(store).hasSize(2);
        // Corrupt the snapshot version: decoding must fail and the recovery rescan the bucket.
        byte[] corrupted = store.get(1).clone();
        corrupted[1] = (byte) 0x7F;
        store.set(1, corrupted);

        TopicDelayRouter recovered = newRouter();
        recovered.start();

        assertThat(recovered.recoveredBuckets()).isEqualTo(1);
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        verify(bucketLedger, times(1)).asyncReadEntry(any(), any(), any());
        verify(bucketLedger, times(1)).readEntriesRange(anyLong(), anyLong(), anyLong());
        // The scan skips the snapshot entry, so only the frame's bytes are pending.
        assertThat(recovered.getPendingDelayedBytes()).isEqualTo(frameBytes);
        recovered.close();
    }

    @Test
    public void coldSealedBucketLoadsItsIndexFromTheSnapshotWhenDue() throws Exception {
        router.overrideBucketMaxEntriesForTest(1);
        long due = System.currentTimeMillis() + 1500;
        long frameBytes = framedDelayed(due, "cold-snap").length;
        router.append(due, payload("cold-snap")).get(5, TimeUnit.SECONDS);
        String sealedState = mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY);
        assertThat(sealedState).contains("snap=1:");
        String snapRef = sealedState.substring(sealedState.indexOf("snap="));
        router.close();

        // Simulate a spill: the registry keeps the snapshot reference and gains the cold estimate.
        mlProperties.get("business").put(TopicDelayRouter.REGISTRY_PROPERTY,
                "active=-1;sealed=1;ckpt=-1;meta=1:" + due + ":" + due + ":" + frameBytes
                        + ";" + snapRef);

        TopicDelayRouter recovered = newRouter();
        recovered.start();

        assertThat(recovered.recoveredBuckets()).isEqualTo(1);
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        // Cold: nothing is read until the bucket comes due.
        verify(bucketLedger, never()).asyncReadEntry(any(), any(), any());
        verify(bucketLedger, never()).readEntriesRange(anyLong(), anyLong(), anyLong());
        assertThat(recovered.getPendingDelayedBytes()).isEqualTo(frameBytes);

        // Once due, the lazy load decodes the snapshot (one read) instead of scanning.
        ArgumentCaptor<ByteBuf> bodies = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(8000)).asyncAddEntry(bodies.capture(), any(), any());
        assertThat(payloadOf(bodies.getValue())).isEqualTo("cold-snap");
        // One read of the snapshot for the load, then one ranged read of the due frame itself:
        // the lazy load never scans the bucket.
        verify(bucketLedger, times(1)).asyncReadEntry(any(), any(), any());
        verify(bucketLedger, times(1)).readEntriesRange(anyLong(), anyLong(), anyLong());
        recovered.close();
    }

    @Test
    public void recoveredSealedSnapshotBucketDoesNotBecomeActive() throws Exception {
        router.overrideBucketMaxEntriesForTest(1);
        long due = System.currentTimeMillis() + 60_000;
        router.append(due, payload("original")).get(5, TimeUnit.SECONDS);
        String state = mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY);
        assertThat(state).contains("snap=1:");
        router.close();

        // A pre-fix (or crash-interrupted) registry can list the sealed bucket as active. A
        // snapshot-bearing bucket rejects every append, so a recovered active pointer would loop.
        mlProperties.get("business").put(TopicDelayRouter.REGISTRY_PROPERTY,
                "active=1;" + state.substring(state.indexOf(';') + 1));

        TopicDelayRouter recovered = newRouter();
        recovered.start();
        assertThat(recovered.recoveredBuckets()).isEqualTo(1);

        // The append must complete by opening a fresh bucket, never by looping on the sealed one.
        assertThat(recovered.append(System.currentTimeMillis() + 60_000, payload("fresh"))
                .get(5, TimeUnit.SECONDS)).isNotNull();
        assertThat(mlStore.get(bucketName(2))).isNotEmpty();
        recovered.close();
    }

    @Test
    public void evictsSealedIndexUnderTheMemoryCap() throws Exception {
        maxInMemoryIndexEntries = 2;
        ScheduledExecutorService silent = mock(ScheduledExecutorService.class);
        TopicDelayRouter local = newRouter(silent);
        local.overrideBucketMaxEntriesForTest(2);
        long deliverAt = System.currentTimeMillis() + 60_000;
        // Sequential appends: the second seals bucket 1, the third opens bucket 2.
        local.append(deliverAt, payload("a")).get(5, TimeUnit.SECONDS);
        local.append(deliverAt, payload("b")).get(5, TimeUnit.SECONDS);
        local.append(deliverAt, payload("c")).get(5, TimeUnit.SECONDS);
        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() ->
                mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY)
                        .contains("sealed=1"));

        // 3 resident entries over a cap of 2: the oldest sealed, not-yet-due bucket is spilled.
        local.rewriteDue().get(5, TimeUnit.SECONDS);

        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() ->
                local.genTopicMetricMap().get(DelayRoutingStats.METRIC_BUCKET_COLD).value == 1);
        assertThat(local.genTopicMetricMap()
                .get(DelayRoutingStats.METRIC_IN_MEMORY_INDEX_ENTRIES).value).isEqualTo(1);
        // The cold estimate is durable so a crash neither loses nor double-counts the backlog.
        assertThat(mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY))
                .contains("meta=1:");
        // Index snapshots live in the bucket ledgers too, but they are not pending data.
        long storedBytes = mlStore.get(bucketName(1)).stream()
                .filter(entry -> entry.length == 0 || entry[0] != TopicDelayRouter.SNAPSHOT_MARKER)
                .mapToLong(entry -> entry.length).sum()
                + mlStore.get(bucketName(2)).stream()
                .filter(entry -> entry.length == 0 || entry[0] != TopicDelayRouter.SNAPSHOT_MARKER)
                .mapToLong(entry -> entry.length).sum();
        assertThat(local.getPendingDelayedBytes()).isEqualTo(storedBytes);
        local.close();
    }

    @Test
    public void registryRoundTripsSpilledIndexMetadata() {
        BucketRegistry parsed = BucketRegistry.parse(
                "active=-1;sealed=1,2;ckpt=7;meta=1:100:200:300,2:400:500:600");
        assertThat(parsed.sealedMeta.get(1L)).containsExactly(100, 200, 300);
        assertThat(BucketRegistry.parse(parsed.encode()).sealedMeta.get(2L))
                .containsExactly(400, 500, 600);
        // The initial state still encodes without the optional meta section.
        assertThat(BucketRegistry.parse(BucketRegistry.INITIAL).encode())
                .isEqualTo(BucketRegistry.INITIAL);
    }

    @Test
    public void registryRoundTripsIndexSnapshotReferences() {
        BucketRegistry parsed = BucketRegistry.parse(
                "active=-1;sealed=1,2;ckpt=7;snap=1:300:5,2:300:9");
        assertThat(parsed.snapshots.get(1L)).containsExactly(300, 5);
        assertThat(BucketRegistry.parse(parsed.encode()).snapshots.get(2L))
                .containsExactly(300, 9);
        // A reclaimed bucket takes its snapshot reference with it.
        assertThat(parsed.withoutBucket(1L).snapshots).doesNotContainKey(1L);
    }

    @Test
    public void registryRoundTripsIndexSegmentReferences() {
        BucketRegistry parsed = BucketRegistry.parse(
                "active=-1;sealed=1,2;ckpt=7;seg=1:300:5:1000:900,2:300:9:1500:400");
        assertThat(parsed.segments.get(1L)).containsExactly(300, 5, 1000, 900);
        assertThat(BucketRegistry.parse(parsed.encode()).segments.get(2L))
                .containsExactly(300, 9, 1500, 400);
        // The initial state still encodes without the optional seg section.
        assertThat(BucketRegistry.parse(BucketRegistry.INITIAL).encode())
                .isEqualTo(BucketRegistry.INITIAL);
        // A reclaimed bucket takes its segment reference with it.
        assertThat(parsed.withoutBucket(1L).segments).doesNotContainKey(1L);
    }

    @Test
    public void sealedBucketPersistsIndexSegmentsAndRecoversWithoutReading() throws Exception {
        indexSegmentEntries = 2; // three keys split into two segments
        ScheduledExecutorService silent = mock(ScheduledExecutorService.class);
        TopicDelayRouter local = newRouter(silent);
        local.overrideBucketMaxEntriesForTest(3);
        long base = System.currentTimeMillis();
        long k1 = base + 2000;
        long k2 = base + 2600;
        long k3 = base + 3200;
        long bytes = framedDelayed(k1, "a").length + framedDelayed(k2, "b").length
                + framedDelayed(k3, "c").length;
        local.append(k1, payload("a")).get(5, TimeUnit.SECONDS);
        local.append(k2, payload("b")).get(5, TimeUnit.SECONDS);
        local.append(k3, payload("c")).get(5, TimeUnit.SECONDS); // seals bucket 1
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY)
                        .contains("seg=1:"));

        // 3 frames, then 2 segment entries, then the manifest.
        List<byte[]> store = mlStore.get(bucketName(1));
        assertThat(store).hasSize(6);
        assertThat(store.get(3)[0]).isEqualTo(TopicDelayRouter.SNAPSHOT_MARKER);
        assertThat(store.get(3)[1]).isEqualTo((byte) TopicDelayRouter.SEGMENT_VERSION);
        assertThat(store.get(4)[0]).isEqualTo(TopicDelayRouter.SNAPSHOT_MARKER);
        assertThat(store.get(4)[1]).isEqualTo((byte) TopicDelayRouter.SEGMENT_VERSION);
        assertThat(store.get(5)[0]).isEqualTo(TopicDelayRouter.SNAPSHOT_MARKER);
        assertThat(store.get(5)[1]).isEqualTo((byte) TopicDelayRouter.SNAPSHOT_MANIFEST_VERSION);
        local.close();

        TopicDelayRouter recovered = newRouter();
        recovered.start();

        assertThat(recovered.recoveredBuckets()).isEqualTo(1);
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        // Metadata-only recovery: not one entry of the bucket ledger is read.
        verify(bucketLedger, never()).asyncReadEntry(any(), any(), any());
        verify(bucketLedger, never()).readEntriesRange(anyLong(), anyLong(), anyLong());
        // The registry aggregate accounts the whole backlog before any segment is loaded.
        assertThat(recovered.getPendingDelayedBytes()).isEqualTo(bytes);
        recovered.close();
    }

    @Test
    public void segmentedRecoveryLoadsOnlyDueSegmentsAndDeliversInOrder() throws Exception {
        indexSegmentEntries = 2; // segment 1 holds k1,k2; segment 2 holds the far-future k3
        TopicDelayRouter local = newRouter();
        local.overrideBucketMaxEntriesForTest(3);
        long base = System.currentTimeMillis();
        long k1 = base + 1000;
        long k2 = base + 1600;
        long k3 = base + 60_000;
        local.append(k1, payload("a")).get(5, TimeUnit.SECONDS);
        local.append(k2, payload("b")).get(5, TimeUnit.SECONDS);
        local.append(k3, payload("c")).get(5, TimeUnit.SECONDS); // seals bucket 1
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY)
                        .contains("seg=1:"));
        local.close();

        TopicDelayRouter recovered = newRouter();
        recovered.start();
        assertThat(recovered.recoveredBuckets()).isEqualTo(1);

        // The two due keys are delivered; only the manifest and the first segment are read.
        ArgumentCaptor<ByteBuf> bodies = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(8000).times(2)).asyncAddEntry(bodies.capture(), any(), any());
        assertThat(bodies.getAllValues()).extracting(this::payloadOf).containsExactly("a", "b");
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        verify(bucketLedger, times(2)).asyncReadEntry(any(), any(), any());
        assertThat(recovered.hasPendingDelayedEntries()).isTrue();
        recovered.close();
    }

    @Test
    public void corruptedSegmentManifestFallsBackToAFullScan() throws Exception {
        indexSegmentEntries = 2; // segment 1 holds k1,k2; segment 2 holds the far-future k3
        TopicDelayRouter local = newRouter();
        local.overrideBucketMaxEntriesForTest(3);
        long base = System.currentTimeMillis();
        long k1 = base + 1000;
        long k2 = base + 1600;
        long k3 = base + 60_000;
        local.append(k1, payload("a")).get(5, TimeUnit.SECONDS);
        local.append(k2, payload("b")).get(5, TimeUnit.SECONDS);
        local.append(k3, payload("c")).get(5, TimeUnit.SECONDS);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY)
                        .contains("seg=1:"));
        local.close();

        List<byte[]> store = mlStore.get(bucketName(1));
        // Corrupt the manifest version: its lazy decode must fail and the bucket be rescanned.
        byte[] corrupted = store.get(5).clone();
        corrupted[1] = (byte) 0x7F;
        store.set(5, corrupted);

        TopicDelayRouter recovered = newRouter();
        recovered.start();
        assertThat(recovered.recoveredBuckets()).isEqualTo(1);

        // Once due, the manifest read fails and the whole bucket is scanned; the two due keys are
        // delivered and the far-future key stays pending with its exact frame bytes.
        ArgumentCaptor<ByteBuf> bodies = ArgumentCaptor.forClass(ByteBuf.class);
        verify(businessLedger, timeout(8000).times(2)).asyncAddEntry(bodies.capture(), any(), any());
        assertThat(bodies.getAllValues()).extracting(this::payloadOf).containsExactly("a", "b");
        ManagedLedger bucketLedger = ledgerMocks.get(bucketName(1));
        verify(bucketLedger, times(1)).asyncReadEntry(any(), any(), any()); // the failed manifest read
        verify(bucketLedger, atLeast(1)).readEntriesRange(anyLong(), anyLong(), anyLong());
        assertThat(recovered.getPendingDelayedBytes())
                .isEqualTo(framedDelayed(k3, "c").length);
        recovered.close();
    }

    @Test
    public void sealingClearsTheActivePointer() {
        BucketRegistry sealed = BucketRegistry.parse("active=1;sealed=;ckpt=-1").withSealed(1L);
        assertThat(sealed.activeSeq).isEqualTo(-1);
        assertThat(sealed.sealed).containsExactly(1L);
    }

    // ---------------------------------------------------------------------------------------------
    // Lifecycle
    // ---------------------------------------------------------------------------------------------

    @Test
    public void reclaimDeletesFullyDrainedSealedBucket() {
        router.overrideBucketMaxEntriesForTest(1);
        long now = System.currentTimeMillis();
        router.append(now + 200, payload("short"));
        router.append(now + 200, payload("sealer")); // seals bucket 1

        verify(businessLedger, timeout(8000).times(2)).asyncAddEntry(any(ByteBuf.class), any(), any());
        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() ->
                deletedLedgers.contains(bucketName(1)));
    }

    @Test
    public void closeAsyncWaitsForTheInFlightRewriteRound() throws Exception {
        AtomicReference<AsyncCallbacks.AddEntryCallback> pending = new AtomicReference<>();
        AtomicReference<ByteBuf> pendingBody = new AtomicReference<>();
        doAnswer(inv -> {
            pendingBody.set(inv.getArgument(0));
            pending.set(inv.getArgument(1));
            return null; // hold the rewrite in flight to observe the unload wait
        }).when(businessLedger).asyncAddEntry(any(ByteBuf.class), any(), any());

        router.append(System.currentTimeMillis() + 200, payload("slow"));
        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() -> pending.get() != null);

        CompletableFuture<Void> closed = router.closeAsync(5000);
        assertThat(closed).isNotDone();

        // Completing the rewrite lets the round finish; only then does the unload complete.
        pending.get().addComplete(PositionFactory.create(999, 0), pendingBody.get(), null);
        closed.get(5, TimeUnit.SECONDS);
        assertThat(router.getPendingDelayedBytes()).isZero();
    }

    @Test
    public void closeAsyncAbandonsTheRoundAfterTimeout() throws Exception {
        AtomicReference<AsyncCallbacks.AddEntryCallback> pending = new AtomicReference<>();
        doAnswer(inv -> {
            pending.set(inv.getArgument(1));
            return null; // never completes: the round stays in flight forever
        }).when(businessLedger).asyncAddEntry(any(ByteBuf.class), any(), any());

        router.append(System.currentTimeMillis() + 200, payload("stuck"));
        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() -> pending.get() != null);

        // The bounded wait gives up and the unload proceeds; the watermark stays unadvanced.
        router.closeAsync(100).get(5, TimeUnit.SECONDS);
    }

    @Test
    public void reportsPendingDelayedEntriesForGcAndBacklog() throws Exception {
        router.append(System.currentTimeMillis() + 200, payload("pending")).get(5, TimeUnit.SECONDS);

        assertThat(router.hasPendingDelayedEntries()).isTrue();
        assertThat(router.getPendingDelayedBytes()).isPositive();

        Awaitility.await().atMost(8, TimeUnit.SECONDS)
                .until(() -> !router.hasPendingDelayedEntries());
        Awaitility.await().atMost(8, TimeUnit.SECONDS)
                .until(() -> router.getPendingDelayedBytes() == 0);
    }

    @Test
    public void deleteRemovesEveryBucket() throws Exception {
        long now = System.currentTimeMillis();
        router.append(now + 60_000, payload("pending")).get(5, TimeUnit.SECONDS);
        router.delete();

        assertThat(deletedLedgers)
                .contains(bucketName(1));
        assertThat(router.routedEntries()).isEqualTo(1);
    }

    // ---------------------------------------------------------------------------------------------
    // Long-tail compaction
    // ---------------------------------------------------------------------------------------------

    @Test
    public void compactsASealedBucketWithATinyLiveTail() throws Exception {
        compactionMinAliveRatio = 0.5;
        ScheduledExecutorService silent = mock(ScheduledExecutorService.class);
        TopicDelayRouter local = newRouter(silent);
        local.overrideBucketMaxEntriesForTest(10);
        long now = System.currentTimeMillis();
        List<CompletableFuture<long[]>> appends = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            appends.add(local.append(now - 1000, payload("due-" + i)));
        }
        // The tenth entry seals bucket 1 and is far in the future: a tiny live tail.
        appends.add(local.append(now + 60_000, payload("far-future")));
        CompletableFuture.allOf(appends.toArray(new CompletableFuture[0])).get(5, TimeUnit.SECONDS);

        local.rewriteDue().get(5, TimeUnit.SECONDS);

        // The nine due entries are written back; the far-future entry is migrated into a fresh
        // bucket and the old ledger released.
        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() ->
                local.genTopicMetricMap().get(DelayRoutingStats.METRIC_COMPACTION_EVENTS).value == 1);
        assertThat(deletedLedgers).contains(bucketName(1));
        assertThat(mlStore).containsKey(bucketName(2));
        assertThat(businessEntries)
                .extracting(body -> payloadOf(Unpooled.wrappedBuffer(body)))
                .containsExactlyInAnyOrder("due-0", "due-1", "due-2", "due-3", "due-4",
                        "due-5", "due-6", "due-7", "due-8");

        // The migrated entry is still pending, now owned by the fresh bucket, and nothing is lost.
        assertThat(local.getPendingDelayedBytes()).isPositive();
        assertThat(local.genTopicMetricMap()
                .get(DelayRoutingStats.METRIC_IN_MEMORY_INDEX_ENTRIES).value).isEqualTo(1);
        local.close();
    }

    @Test
    public void abortsCompactionWhenTheTargetAppendFails() throws Exception {
        compactionMinAliveRatio = 0.5;
        ScheduledExecutorService silent = mock(ScheduledExecutorService.class);
        TopicDelayRouter local = newRouter(silent);
        local.overrideBucketMaxEntriesForTest(10);
        // Make appends into the compaction target (bucket 2) fail; the source keeps working.
        doAnswer(inv -> {
            String name = inv.getArgument(0);
            AsyncCallbacks.OpenLedgerCallback cb = inv.getArgument(2);
            mlStore.computeIfAbsent(name, k -> new CopyOnWriteArrayList<>());
            mlProperties.computeIfAbsent(name, k -> new ConcurrentHashMap<>());
            ManagedLedger ledger = fakeLedger(name);
            if (name.equals(bucketName(2))) {
                doAnswer(failInv -> {
                    AsyncCallbacks.AddEntryCallback acb = failInv.getArgument(1);
                    acb.addFailed(new ManagedLedgerException("target unavailable"), null);
                    return null;
                }).when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
            }
            cb.openLedgerComplete(ledger, null);
            return null;
        }).when(factory).asyncOpen(any(), any(ManagedLedgerConfig.class),
                any(AsyncCallbacks.OpenLedgerCallback.class), any(), any());

        long now = System.currentTimeMillis();
        List<CompletableFuture<long[]>> appends = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            appends.add(local.append(now - 1000, payload("due-" + i)));
        }
        appends.add(local.append(now + 60_000, payload("far-future")));
        CompletableFuture.allOf(appends.toArray(new CompletableFuture[0])).get(5, TimeUnit.SECONDS);
        local.rewriteDue().get(5, TimeUnit.SECONDS);

        // Rolled back: the half-built target is deleted, the marker cleared, the source intact.
        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() ->
                deletedLedgers.contains(bucketName(2))
                        && !mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY)
                        .contains("compacting"));
        assertThat(mlStore).containsKey(bucketName(1));
        assertThat(local.genTopicMetricMap().get(DelayRoutingStats.METRIC_COMPACTION_EVENTS).value)
                .isZero();
        assertThat(local.genTopicMetricMap()
                .get(DelayRoutingStats.METRIC_IN_MEMORY_INDEX_ENTRIES).value).isEqualTo(1);
        local.close();
    }

    @Test
    public void abortsCompactionWhenTheTargetAppendThrowsSynchronously() throws Exception {
        compactionMinAliveRatio = 0.5;
        ScheduledExecutorService silent = mock(ScheduledExecutorService.class);
        TopicDelayRouter local = newRouter(silent);
        local.overrideBucketMaxEntriesForTest(10);
        // The add executor rejects the append synchronously (e.g. it is shutting down): the
        // migration must fail the chain rather than throw out of it.
        doAnswer(inv -> {
            String name = inv.getArgument(0);
            AsyncCallbacks.OpenLedgerCallback cb = inv.getArgument(2);
            mlStore.computeIfAbsent(name, k -> new CopyOnWriteArrayList<>());
            mlProperties.computeIfAbsent(name, k -> new ConcurrentHashMap<>());
            ManagedLedger ledger = fakeLedger(name);
            if (name.equals(bucketName(2))) {
                doThrow(new IllegalStateException("add executor rejected the append"))
                        .when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
            }
            cb.openLedgerComplete(ledger, null);
            return null;
        }).when(factory).asyncOpen(any(), any(ManagedLedgerConfig.class),
                any(AsyncCallbacks.OpenLedgerCallback.class), any(), any());

        long now = System.currentTimeMillis();
        List<CompletableFuture<long[]>> appends = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            appends.add(local.append(now - 1000, payload("due-" + i)));
        }
        appends.add(local.append(now + 60_000, payload("far-future")));
        CompletableFuture.allOf(appends.toArray(new CompletableFuture[0])).get(5, TimeUnit.SECONDS);
        local.rewriteDue().get(5, TimeUnit.SECONDS);

        // Same rollback as an asynchronous failure: target deleted, marker cleared, source intact.
        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() ->
                deletedLedgers.contains(bucketName(2))
                        && !mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY)
                        .contains("compacting"));
        assertThat(mlStore).containsKey(bucketName(1));
        assertThat(local.genTopicMetricMap().get(DelayRoutingStats.METRIC_COMPACTION_EVENTS).value)
                .isZero();
        assertThat(local.genTopicMetricMap()
                .get(DelayRoutingStats.METRIC_IN_MEMORY_INDEX_ENTRIES).value).isEqualTo(1);
        local.close();
    }

    @Test
    public void recoveryDiscardsTheHalfBuiltCompactionTarget() throws Exception {
        long now = System.currentTimeMillis();
        router.close(); // simulate a crash: the registry and bucket storages survive
        mlStore.computeIfAbsent(bucketName(1), k -> new CopyOnWriteArrayList<>())
                .add(framedDelayed(now + 60_000, "survivor"));
        mlStore.computeIfAbsent(bucketName(2), k -> new CopyOnWriteArrayList<>())
                .add(framedDelayed(now + 60_000, "half-built"));
        mlProperties.get("business").put(TopicDelayRouter.REGISTRY_PROPERTY,
                "active=-1;sealed=1;ckpt=-1;compacting=2:1");

        TopicDelayRouter recovered = newRouter();
        recovered.start();

        Awaitility.await().atMost(8, TimeUnit.SECONDS).until(() ->
                deletedLedgers.contains(bucketName(2))
                        && !mlProperties.get("business").get(TopicDelayRouter.REGISTRY_PROPERTY)
                        .contains("compacting"));
        // The source bucket was recovered and still owns the pending entry.
        Awaitility.await().atMost(8, TimeUnit.SECONDS)
                .until(() -> recovered.getPendingDelayedBytes() > 0);
        assertThat(mlStore).containsKey(bucketName(1));
        recovered.close();
    }

    @Test
    public void registryRoundTripsTheCompactionMarker() {
        BucketRegistry parsed = BucketRegistry.parse(
                "active=-1;sealed=1,3;ckpt=7;compacting=4:3");
        assertThat(parsed.compactingNew).isEqualTo(4);
        assertThat(parsed.compactingOld).isEqualTo(3);
        assertThat(BucketRegistry.parse(parsed.encode()).compactingNew).isEqualTo(4);

        // Histories without the optional marker parse to no compaction.
        assertThat(BucketRegistry.parse("active=1;sealed=;ckpt=-1").compactingNew)
                .isEqualTo(-1);
    }

    // ---------------------------------------------------------------------------------------------
    // Index math
    // ---------------------------------------------------------------------------------------------

    @Test
    public void roundsUpStrictly() {
        assertThat(DelayBucket.roundUp(0)).isEqualTo(0);
        assertThat(DelayBucket.roundUp(1)).isEqualTo(512);
        assertThat(DelayBucket.roundUp(512)).isEqualTo(512);
        assertThat(DelayBucket.roundUp(513)).isEqualTo(1024);
    }

    // ---------------------------------------------------------------------------------------------
    // Fakes
    // ---------------------------------------------------------------------------------------------

    private TopicDelayRouter newRouter() {
        return newRouter(executor, false, hostTimer);
    }

    /**
     * Tests that hand a mock executor drive the rewrite rounds manually; give the router a timer
     * that never fires so background retries do not interleave with the assertions.
     */
    private TopicDelayRouter newRouter(ScheduledExecutorService routerExecutor) {
        return newRouter(routerExecutor, false, mock(Timer.class));
    }

    private TopicDelayRouter newRouter(ScheduledExecutorService routerExecutor, boolean dedupEnabled) {
        return newRouter(routerExecutor, dedupEnabled, mock(Timer.class));
    }

    private TopicDelayRouter newRouter(ScheduledExecutorService routerExecutor, boolean dedupEnabled,
                                       Timer timer) {
        BookKeeper bookKeeper = mockBookKeeper();
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getDefaultManagedLedgerFactory()).thenReturn(factory);
        when(pulsar.getBookKeeperClient()).thenReturn(bookKeeper);
        when(pulsar.getConfig()).thenReturn(serviceConfig());
        when(pulsar.getExecutor()).thenReturn(routerExecutor);
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(TOPIC_NAME);
        when(topic.getManagedLedger()).thenReturn(businessLedger);
        when(topic.isDeduplicationEnabled()).thenReturn(dedupEnabled);
        return new TopicDelayRouter(topic, pulsar, timer);
    }

    private ServiceConfiguration serviceConfig() {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setManagedLedgerDefaultEnsembleSize(1);
        config.setManagedLedgerDefaultWriteQuorum(1);
        config.setManagedLedgerDefaultAckQuorum(1);
        config.setDelayedDeliveryTickTimeMillis(100);
        config.setDelayedDeliveryWriteRoutingCompactionMinAliveRatio(compactionMinAliveRatio);
        config.setDelayedDeliveryWriteRoutingMaxInMemoryIndexEntries(maxInMemoryIndexEntries);
        config.setDelayedDeliveryWriteRoutingIndexSegmentEntries(indexSegmentEntries);
        return config;
    }

    private BookKeeper mockBookKeeper() {
        BookKeeper bookKeeper = mock(BookKeeper.class);

        CreateBuilder createBuilder = mock(CreateBuilder.class, RETURNS_SELF);
        when(createBuilder.execute()).thenAnswer(inv -> {
            long id = checkpointIds.incrementAndGet();
            checkpointStore.put(id, new CopyOnWriteArrayList<>());
            WriteHandle handle = mock(WriteHandle.class);
            when(handle.getId()).thenReturn(id);
            when(handle.appendAsync(any(ByteBuf.class))).thenAnswer(appendInv -> {
                ByteBuf record = appendInv.getArgument(0);
                byte[] copy = new byte[record.readableBytes()];
                record.getBytes(record.readerIndex(), copy);
                checkpointStore.get(id).add(copy);
                return CompletableFuture.completedFuture((long) checkpointStore.get(id).size() - 1);
            });
            return CompletableFuture.completedFuture(handle);
        });
        when(bookKeeper.newCreateLedgerOp()).thenReturn(createBuilder);

        AtomicLong openRequested = new AtomicLong(-1);
        OpenBuilder openBuilder = mock(OpenBuilder.class);
        when(openBuilder.withLedgerId(anyLong())).thenAnswer(inv -> {
            openRequested.set(inv.getArgument(0));
            return openBuilder;
        });
        when(openBuilder.withDigestType(any())).thenReturn(openBuilder);
        when(openBuilder.withPassword(any())).thenReturn(openBuilder);
        when(openBuilder.execute()).thenAnswer(inv -> {
            long id = openRequested.get();
            List<byte[]> records = checkpointStore.getOrDefault(id, List.of());
            ReadHandle readHandle = mock(ReadHandle.class);
            when(readHandle.getLastAddConfirmed())
                    .thenReturn((long) records.size() - 1);
            when(readHandle.readAsync(anyLong(), anyLong())).thenAnswer(readInv -> {
                long from = readInv.getArgument(0);
                long to = readInv.getArgument(1);
                List<LedgerEntry> entries = new ArrayList<>();
                for (long i = from; i <= to && i < records.size(); i++) {
                    entries.add(fakeCheckpointEntry(id, i, records.get((int) i)));
                }
                return CompletableFuture.completedFuture(fakeLedgerEntries(entries));
            });
            return CompletableFuture.completedFuture(readHandle);
        });
        when(bookKeeper.newOpenLedgerOp()).thenReturn(openBuilder);

        DeleteBuilder deleteBuilder = mock(DeleteBuilder.class);
        AtomicLong deleteRequested = new AtomicLong(-1);
        when(deleteBuilder.withLedgerId(anyLong())).thenAnswer(inv -> {
            deleteRequested.set(inv.getArgument(0));
            return deleteBuilder;
        });
        when(deleteBuilder.execute()).thenAnswer(inv -> {
            checkpointStore.remove(deleteRequested.get());
            return CompletableFuture.completedFuture(null);
        });
        when(bookKeeper.newDeleteLedgerOp()).thenReturn(deleteBuilder);

        return bookKeeper;
    }

    private void awaitCheckpointRecorded() throws Exception {
        for (int i = 0; i < 50 && checkpointStore.isEmpty(); i++) {
            Thread.sleep(100);
        }
        assertThat(checkpointStore).isNotEmpty();
        // The checkpoint append itself is async: give it a moment to land.
        Thread.sleep(300);
    }

    private void captureBusiness(ByteBuf body) {
        byte[] copy = new byte[body.readableBytes()];
        body.getBytes(body.readerIndex(), copy);
        businessEntries.add(copy);
    }

    /** Builds the managed-ledger double the factory hands out for the given name. */
    private ManagedLedger fakeLedger(String name) {
        // Same name, same id across reopens: snapshot references and ledger info must agree.
        long ledgerId = ledgerIdByName.computeIfAbsent(name, k -> ledgerIds.incrementAndGet());
        List<byte[]> store = mlStore.computeIfAbsent(name, k -> new CopyOnWriteArrayList<>());
        Map<String, String> properties = mlProperties.computeIfAbsent(name, k -> new ConcurrentHashMap<>());
        ManagedLedger ledger = mock(ManagedLedger.class);
        when(ledger.getName()).thenReturn(name);
        when(ledger.getNumberOfEntries()).thenAnswer(inv -> (long) store.size());
        doAnswer(inv -> {
            NavigableMap<Long, ManagedLedgerInfo.LedgerInfo> ledgers = new TreeMap<>();
            ManagedLedgerInfo.LedgerInfo info = new ManagedLedgerInfo.LedgerInfo();
            info.setLedgerId(ledgerId);
            info.setEntries(store.size());
            ledgers.put(ledgerId, info);
            return ledgers;
        }).when(ledger).getLedgersInfo();
        when(ledger.getProperties()).thenReturn(properties);
        when(ledger.supportsReadEntriesRange()).thenReturn(!noRangeReads.contains(name));
        when(ledger.readEntriesRange(anyLong(), anyLong(), anyLong())).thenAnswer(inv -> {
            long readLedgerId = inv.getArgument(0);
            long from = inv.getArgument(1);
            long to = inv.getArgument(2);
            List<Entry> entries = new ArrayList<>();
            for (long entryId = from; entryId <= to && entryId < store.size(); entryId++) {
                entries.add(fakeMlEntry(readLedgerId, entryId, store.get((int) entryId)));
            }
            return CompletableFuture.completedFuture(entries);
        });
        doAnswer(inv -> {
            String key = inv.getArgument(0);
            String value = inv.getArgument(1);
            AsyncCallbacks.UpdatePropertiesCallback cb = inv.getArgument(2);
            properties.put(key, value);
            cb.updatePropertiesComplete(properties, null);
            return null;
        }).when(ledger).asyncSetProperty(any(), any(), any(AsyncCallbacks.UpdatePropertiesCallback.class), any());
        doAnswer(inv -> {
            ByteBuf framed = inv.getArgument(0);
            AsyncCallbacks.AddEntryCallback cb = inv.getArgument(1);
            byte[] copy = new byte[framed.readableBytes()];
            framed.getBytes(framed.readerIndex(), copy);
            store.add(copy);
            cb.addComplete(PositionFactory.create(ledgerId, store.size() - 1), framed, null);
            return null;
        }).when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
        doAnswer(inv -> {
            Position position = inv.getArgument(0);
            AsyncCallbacks.ReadEntryCallback cb = inv.getArgument(1);
            byte[] framed = store.get((int) position.getEntryId());
            if (framed == null) {
                cb.readEntryFailed(new ManagedLedgerException("entry not found"), null);
            } else {
                cb.readEntryComplete(fakeMlEntry(position.getLedgerId(), position.getEntryId(), framed), null);
            }
            return null;
        }).when(ledger).asyncReadEntry(any(), any(AsyncCallbacks.ReadEntryCallback.class), any());
        doAnswer(inv -> {
            AsyncCallbacks.CloseCallback cb = inv.getArgument(0);
            cb.closeComplete(null);
            return null;
        }).when(ledger).asyncClose(any(AsyncCallbacks.CloseCallback.class), any());
        return ledger;
    }

    private static Entry fakeMlEntry(long ledgerId, long entryId, byte[] framed) {
        Entry entry = mock(Entry.class);
        when(entry.getLedgerId()).thenReturn(ledgerId);
        when(entry.getEntryId()).thenReturn(entryId);
        when(entry.getDataBuffer()).thenReturn(Unpooled.wrappedBuffer(framed));
        return entry;
    }

    private static LedgerEntry fakeCheckpointEntry(long ledgerId, long entryId, byte[] record) {
        LedgerEntry entry = mock(LedgerEntry.class);
        when(entry.getLedgerId()).thenReturn(ledgerId);
        when(entry.getEntryId()).thenReturn(entryId);
        when(entry.getEntryBuffer()).thenReturn(Unpooled.wrappedBuffer(record));
        return entry;
    }

    private static LedgerEntries fakeLedgerEntries(List<LedgerEntry> entries) {
        LedgerEntries ledgerEntries = mock(LedgerEntries.class);
        when(ledgerEntries.iterator()).thenReturn(entries.iterator());
        return ledgerEntries;
    }

    /** Same encoding as the router: scheme-free persistence naming, a valid ML name. */
    private static String bucketName(long seq) {
        return TopicDelayRouter.BUCKET_NAME_PREFIX
                + TopicName.get(TOPIC_NAME).getPersistenceNamingEncoding() + "/" + seq;
    }

    /** A real headers-and-payload frame: metadata (no deliverAt) followed by the raw payload. */
    private static ByteBuf payload(String value) {
        return frame(validMetadata(), value);
    }

    /** A headers-and-payload frame carrying the given producer sequence id. */
    private static ByteBuf payload(String value, long sequenceId) {
        return frame(validMetadata().setSequenceId(sequenceId), value);
    }

    /** A headers-and-payload frame whose metadata carries the given deliverAtTime. */
    private static ByteBuf delayedPayload(String value, long deliverAtTime) {
        return frame(validMetadata().setDeliverAtTime(deliverAtTime), value);
    }

    /** A stored delay-ledger entry: the 8-byte deliverAt header followed by the body frame. */
    private static byte[] framedDelayed(long deliverAt, String value) {
        ByteBuf body = payload(value);
        ByteBuf framed = Unpooled.buffer(8 + body.readableBytes());
        framed.writeLong(deliverAt);
        framed.writeBytes(body);
        byte[] copy = new byte[framed.readableBytes()];
        framed.getBytes(framed.readerIndex(), copy);
        body.release();
        framed.release();
        return copy;
    }

    private static MessageMetadata validMetadata() {
        return new MessageMetadata().setProducerName("test-producer").setSequenceId(1L).setPublishTime(0L);
    }

    private static ByteBuf frame(MessageMetadata metadata, String value) {
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeInt(metadata.getSerializedSize());
        metadata.writeTo(buffer);
        buffer.writeBytes(value.getBytes(StandardCharsets.UTF_8));
        return buffer;
    }

    /** Extracts the payload after the metadata block from a rewritten business-ledger body. */
    private String payloadOf(ByteBuf body) {
        ByteBuf copy = body.duplicate();
        Commands.parseMessageMetadata(copy);
        byte[] bytes = new byte[copy.readableBytes()];
        copy.getBytes(copy.readerIndex(), bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
