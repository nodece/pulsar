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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The bucket registry ({@code active=<seq>;sealed=<csv>;ckpt=<id>}), the only recovery anchor.
 */
final class BucketRegistry {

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

    BucketRegistry(long activeSeq, List<Long> sealed, long checkpointLedgerId,
            long compactingNew, long compactingOld, Map<Long, long[]> sealedMeta) {
        this.activeSeq = activeSeq;
        this.sealed = sealed;
        this.checkpointLedgerId = checkpointLedgerId;
        this.compactingNew = compactingNew;
        this.compactingOld = compactingOld;
        this.sealedMeta = sealedMeta;
    }

    static BucketRegistry parse(String value) {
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
        return new BucketRegistry(active, sealed, ckpt, compactingNew, compactingOld, sealedMeta);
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

    BucketRegistry withActive(long seq) {
        List<Long> next = new ArrayList<>(sealed);
        // Dedupe: a seal recorded concurrently with this activation may already have put the
        // previous active bucket in the sealed list, and recovery must not open it twice.
        if (activeSeq >= 0 && activeSeq != seq && !next.contains(activeSeq)) {
            next.add(activeSeq);
        }
        return new BucketRegistry(seq, next, checkpointLedgerId, compactingNew, compactingOld,
                sealedMeta);
    }

    BucketRegistry withSealed(long seq) {
        List<Long> next = new ArrayList<>(sealed);
        if (!next.contains(seq)) {
            next.add(seq);
        }
        return new BucketRegistry(activeSeq, next, checkpointLedgerId, compactingNew, compactingOld,
                sealedMeta);
    }

    BucketRegistry withoutBucket(long seq) {
        List<Long> next = new ArrayList<>(sealed);
        next.remove(seq);
        Map<Long, long[]> nextMeta = sealedMeta;
        if (sealedMeta.containsKey(seq)) {
            nextMeta = new HashMap<>(sealedMeta);
            nextMeta.remove(seq);
        }
        return new BucketRegistry(activeSeq == seq ? -1 : activeSeq, next, checkpointLedgerId,
                compactingNew, compactingOld, nextMeta);
    }

    BucketRegistry withCheckpointLedger(long ledgerId) {
        return new BucketRegistry(activeSeq, sealed, ledgerId, compactingNew, compactingOld,
                sealedMeta);
    }

    /** Marks a compaction in flight so recovery discards the half-built target bucket. */
    BucketRegistry withCompacting(long newSeq, long oldSeq) {
        return new BucketRegistry(activeSeq, new ArrayList<>(sealed), checkpointLedgerId, newSeq,
                oldSeq, sealedMeta);
    }

    /** Clears the compaction marker once the target is committed or discarded. */
    BucketRegistry withoutCompacting() {
        return new BucketRegistry(activeSeq, new ArrayList<>(sealed), checkpointLedgerId, -1, -1,
                sealedMeta);
    }

    /** Records (or refreshes) the cold-index estimate for a spilled sealed bucket. */
    BucketRegistry withMeta(long seq, long minDeliverAt, long maxDeliverAt, long bytes) {
        Map<Long, long[]> next = new HashMap<>(sealedMeta);
        next.put(seq, new long[]{minDeliverAt, maxDeliverAt, bytes});
        return new BucketRegistry(activeSeq, sealed, checkpointLedgerId, compactingNew, compactingOld,
                next);
    }
}
