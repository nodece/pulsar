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
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectRBTreeMap;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.pulsar.common.util.collections.LongBitmap;
import org.apache.pulsar.common.util.collections.LongBitmaps;

/**
 * One delay bucket: its managed ledger plus the time-bucketed bitmap index and watermark.
 *
 * <p>The index granularity is 512ms (a power of two), decoupled from the tick; the strict round-up
 * key guarantees entries are never delivered early.
 */
final class DelayBucket {

    /** Index bucket granularity: 512ms (power of two), decoupled from the tick. */
    static final int GRANULARITY_BITS = 9;
    static final long GRANULARITY_MS = 1L << GRANULARITY_BITS;

    final long seq;
    final ManagedLedger ledger;
    /** bucketTs -> delayLedgerId -> entryId bitmap. Guarded by this. */
    final Long2ObjectRBTreeMap<Long2ObjectRBTreeMap<LongBitmap>> index =
            new Long2ObjectRBTreeMap<>();
    /** bucketTs -> pending bytes of the entries indexed under it. Guarded by this. */
    final Long2LongOpenHashMap keyBytes = new Long2LongOpenHashMap();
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
    /** Popped entries whose rewrite has not settled yet. Guarded by this. */
    private long pendingPops;
    /** Entry of this bucket's index snapshot (in its own ledger), or -1. Guarded by this. */
    private long snapshotEntryId = -1;
    /** Ledger of this bucket's index snapshot, or -1. Guarded by this. */
    private long snapshotLedgerId = -1;
    /** True while a snapshot append/registration is in flight. Guarded by this. */
    volatile boolean snapshotPending;
    /** Ledger of this bucket's index segment manifest, or -1. Guarded by this. */
    private long manifestLedgerId = -1;
    /** Entry of this bucket's index segment manifest, or -1. Guarded by this. */
    private long manifestEntryId = -1;
    /**
     * Segments not yet loaded into the index, ordered by first key, or null when the manifest is
     * not yet decoded or every segment is loaded. Guarded by this.
     */
    private List<SegmentRef> pendingSegments;
    /** True while a reclaim is durably dropping the bucket from the registry. Guarded by this. */
    private boolean reclaiming;

    final long createdAt = System.currentTimeMillis();

    DelayBucket(long seq, ManagedLedger ledger) {
        this.seq = seq;
        this.ledger = ledger;
    }

    synchronized void addIndex(long deliverAt, long ledgerId, long entryId, long length) {
        long key = roundUp(deliverAt);
        index.computeIfAbsent(key, k -> new Long2ObjectRBTreeMap<>())
                .computeIfAbsent(ledgerId, k -> LongBitmaps.create()).checkedAdd(entryId);
        keyBytes.put(key, keyBytes.get(key) + length);
        minDeliverAt = Math.min(minDeliverAt, deliverAt);
        maxDeliverAt = Math.max(maxDeliverAt, deliverAt);
    }

    synchronized void reinsert(Popped pop) {
        index.computeIfAbsent(pop.bucketTs(), k -> new Long2ObjectRBTreeMap<>())
                .computeIfAbsent(pop.ledgerId(), k -> LongBitmaps.create())
                .checkedAdd(pop.entryId());
    }

    synchronized long firstBucketTs() {
        long loadedFirst = index.isEmpty() ? Long.MAX_VALUE : index.firstLongKey();
        if (indexLoaded) {
            return loadedFirst;
        }
        if (pendingSegments != null && !pendingSegments.isEmpty()) {
            return Math.min(loadedFirst, pendingSegments.get(0).firstKey());
        }
        return Math.min(loadedFirst, pendingFirstTs);
    }

    synchronized boolean hasPendingEntries() {
        return indexLoaded ? !index.isEmpty() : firstBucketTs() != Long.MAX_VALUE;
    }

    /** True when the loaded part of the index already holds an entry due by {@code cutoff}. */
    synchronized boolean hasDueLoadedKey(long cutoff) {
        return !index.isEmpty() && index.firstLongKey() <= cutoff;
    }

    /** Tracks the bytes of entries this bucket owns (framed length, pending rewrite). */
    synchronized void addPendingBytes(long delta) {
        pendingBytes += delta;
    }

    /**
     * Settles a rewritten entry: drops its bytes from the bucket total and from the 512ms key it
     * was indexed under. The per-key totals are what a snapshot persists, so their sum must stay
     * equal to {@link #pendingBytes}.
     */
    synchronized void completePending(long deliverAt, long length) {
        pendingBytes -= length;
        long key = roundUp(deliverAt);
        long remaining = keyBytes.get(key) - length;
        if (remaining > 0) {
            keyBytes.put(key, remaining);
        } else {
            keyBytes.remove(key);
        }
    }

    /** Bytes of the entries indexed under the given 512ms key (0 when none). */
    synchronized long keyBytes(long key) {
        return keyBytes.get(key);
    }

    /** Restores one snapshot key into the index, with its captured pending bytes. */
    synchronized void restoreSnapshotKey(long key, Long2ObjectRBTreeMap<LongBitmap> byLedger,
            long bytes) {
        restoreSnapshotKey(key, byLedger, bytes, true);
    }

    /**
     * Restores one snapshot key into the index. When {@code countBytes} is false the key's byte
     * total is recorded for later per-key settlement but not added to {@link #pendingBytes}; the
     * segment loader adjusts the bucket total once after a whole segment is decoded.
     */
    synchronized void restoreSnapshotKey(long key, Long2ObjectRBTreeMap<LongBitmap> byLedger,
            long bytes, boolean countBytes) {
        index.put(key, byLedger);
        keyBytes.put(key, bytes);
        if (countBytes) {
            pendingBytes += bytes;
        }
        // Only the rounded key survived the snapshot, which is what reclaim compares against
        // ({@code roundUp(maxDeliverAt)}) and eviction stores as the cold estimate.
        minDeliverAt = Math.min(minDeliverAt, key);
        maxDeliverAt = Math.max(maxDeliverAt, key);
    }

    /** Discards a partial index rebuild and its byte accounting. */
    synchronized void resetIndex() {
        index.clear();
        keyBytes.clear();
        pendingSegments = null;
        pendingBytes = 0;
        pendingFirstTs = Long.MAX_VALUE;
        minDeliverAt = Long.MAX_VALUE;
        maxDeliverAt = Long.MIN_VALUE;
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
        if (!indexLoaded || evictionPending || snapshotPending || compacting || reclaiming
                || inflightAppends > 0 || !sealed || index.isEmpty() || firstBucketTs() <= now) {
            return null;
        }
        evictionPending = true;
        return new EvictionPlan(minDeliverAt, maxDeliverAt, pendingBytes, indexCardinality());
    }

    /** Spills the index once its cold estimate is durable; the bytes stay globally accounted. */
    synchronized void evictIndex(long minDeliverAt, long maxDeliverAt, long bytes) {
        index.clear();
        keyBytes.clear();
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

    /**
     * Reserves an in-flight append slot; false when the bucket is frozen for compaction or for a
     * snapshot. A rejected append re-routes to the active bucket (the delay frame carries its own
     * due time, so its bucket placement is free).
     */
    synchronized boolean beginAppend() {
        if (compacting || snapshotPending || snapshotEntryId >= 0 || manifestEntryId >= 0) {
            return false;
        }
        inflightAppends++;
        return true;
    }

    synchronized void endAppend() {
        inflightAppends--;
    }

    /** Accounts for popped entries whose rewrite has not settled yet. */
    synchronized void beginPops(int count) {
        pendingPops += count;
    }

    synchronized void endPops(int count) {
        pendingPops -= count;
    }

    /**
     * Freezes the bucket for a snapshot when it is quiescent: sealed, loaded, with no append or
     * unsolved pop in flight. While frozen no append or pop starts, so the index the snapshot
     * captures cannot change under it.
     */
    synchronized boolean beginSnapshot() {
        if (!sealed || !indexLoaded || snapshotPending || snapshotEntryId >= 0
                || manifestEntryId >= 0 || compacting || reclaiming || evictionPending
                || inflightAppends > 0 || pendingPops > 0 || index.isEmpty()) {
            return false;
        }
        snapshotPending = true;
        return true;
    }

    /** Records the durably appended snapshot entry and releases the freeze. */
    synchronized void snapshotWritten(long ledgerId, long entryId) {
        snapshotPending = false;
        snapshotLedgerId = ledgerId;
        snapshotEntryId = entryId;
    }

    /** Records the durably appended segment manifest and releases the freeze. */
    synchronized void segmentedSnapshotWritten(long ledgerId, long entryId) {
        snapshotPending = false;
        manifestLedgerId = ledgerId;
        manifestEntryId = entryId;
    }

    synchronized void abortSnapshot() {
        snapshotPending = false;
    }

    /** Restores the snapshot reference learned from the registry. */
    synchronized void restoreSnapshotRef(long ledgerId, long entryId) {
        snapshotLedgerId = ledgerId;
        snapshotEntryId = entryId;
    }

    synchronized long snapshotEntryId() {
        return snapshotEntryId;
    }

    synchronized long snapshotLedgerId() {
        return snapshotLedgerId;
    }

    /**
     * Restores the segment manifest reference and cold accounting from the registry. The index
     * stays unloaded; its segments are read lazily as their keys come due. {@code firstKey} is the
     * first segment's leading key and seeds the next-due watermark.
     */
    synchronized void restoreSegments(long manifestLedgerId, long manifestEntryId,
            long firstKey, long totalBytes) {
        indexLoaded = false;
        pendingSegments = null;
        this.manifestLedgerId = manifestLedgerId;
        this.manifestEntryId = manifestEntryId;
        this.minDeliverAt = firstKey;
        this.maxDeliverAt = Long.MIN_VALUE;
        pendingFirstTs = firstKey;
        pendingBytes = totalBytes;
    }

    synchronized long manifestLedgerId() {
        return manifestLedgerId;
    }

    synchronized long manifestEntryId() {
        return manifestEntryId;
    }

    /** True when the bucket is backed by a segment manifest that has not been decoded yet. */
    synchronized boolean needsManifest() {
        return manifestEntryId >= 0 && pendingSegments == null && !indexLoaded;
    }

    /** Marks the index fully loaded after a full-scan fallback replaced any segment state. */
    synchronized void pendingSegmentsLoaded() {
        pendingSegments = null;
        indexLoaded = true;
    }

    /** Rebases the pending-byte account to the manifest's declared segment total (segment mode). */
    synchronized void rebaseSegments(long declaredBytes) {
        pendingBytes = declaredBytes;
    }

    /**
     * Installs the decoded manifest's pending segments, ordered by first key. An empty manifest
     * means nothing is left to load, so the index is immediately considered fully loaded.
     */
    synchronized void setPendingSegments(List<SegmentRef> segments) {
        if (segments.isEmpty()) {
            pendingSegments = null;
            indexLoaded = true;
        } else {
            pendingSegments = new ArrayList<>(segments);
        }
    }

    /** Pending segments whose leading key might hold entries due by {@code cutoff}, oldest first. */
    synchronized List<SegmentRef> duePendingSegments(long cutoff) {
        List<SegmentRef> due = new ArrayList<>();
        if (pendingSegments != null) {
            for (SegmentRef segment : pendingSegments) {
                if (segment.firstKey() > cutoff) {
                    break;
                }
                due.add(segment);
            }
        }
        return due;
    }

    /** Leading key of the next not-yet-loaded segment, or {@link Long#MAX_VALUE} when none. */
    synchronized long nextPendingSegmentKey() {
        return pendingSegments != null && !pendingSegments.isEmpty()
                ? pendingSegments.get(0).firstKey() : Long.MAX_VALUE;
    }

    /** Drops a loaded segment; the index becomes fully loaded once none stay pending. */
    synchronized void removePendingSegment(SegmentRef segment) {
        if (pendingSegments == null) {
            return;
        }
        pendingSegments.remove(segment);
        if (pendingSegments.isEmpty()) {
            pendingSegments = null;
            indexLoaded = true;
        }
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
                && !snapshotPending && index.isEmpty() && inflightAppends == 0
                && pendingPops == 0 && drainedThroughBucketTs >= roundUp(maxDeliverAt);
    }

    /**
     * Starts compaction when this sealed bucket keeps almost nothing alive: fewer than
     * {@code minAliveRatio} of the entries it ever held remain pending. A ratio <= 0 disables
     * compaction; a bucket that is already compacted (or still mostly live) declines.
     */
    synchronized boolean beginCompacting(double minAliveRatio) {
        // An in-flight append may still index into this bucket after the snapshot is taken;
        // freezing now would let the migration miss it and delete the entry with the source.
        // A partially loaded index is never compacted: migrating unseen segments would delete
        // entries that never made it into the target bucket.
        if (compacting || !sealed || !indexLoaded || index.isEmpty() || inflightAppends > 0
                || snapshotPending || minAliveRatio <= 0) {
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

    /** Strict round-up to the 512ms bucket key: never delivers early. */
    static long roundUp(long deliverAt) {
        long rounded = deliverAt + (GRANULARITY_MS - 1);
        if (rounded < deliverAt) {
            return Long.MAX_VALUE;
        }
        return (rounded >> GRANULARITY_BITS) << GRANULARITY_BITS;
    }
}

/** One popped index entry within a drain round. */
record Popped(long bucketTs, long ledgerId, long entryId) {
}

/** Captured state of a bucket about to be spilled cold (bounds, bytes, index size). */
record EvictionPlan(long minDeliverAt, long maxDeliverAt, long bytes, long cardinality) {
}

/** A persisted index segment: its leading key, declared bytes, and its entry within the bucket. */
record SegmentRef(long firstKey, long bytes, long ledgerId, long entryId) {
}

/** A captured segment buffer about to be appended, with its leading key and declared bytes. */
record SegmentPlan(ByteBuf data, long firstKey, long bytes) {
}
