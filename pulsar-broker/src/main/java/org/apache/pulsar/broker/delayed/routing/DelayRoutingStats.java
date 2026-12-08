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

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;
import org.apache.bookkeeper.mledger.util.StatsBuckets;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;

/**
 * Counters and gauges behind the delay-routing metrics. Counters are cumulative; ratios are
 * gauges reported as 0 until there is traffic to divide by.
 */
final class DelayRoutingStats {

    /** Delivery-lag histogram boundaries in milliseconds (rewrite time minus deliverAt). */
    static final long[] DELIVERY_LAG_BOUNDARIES = new long[]{50, 100, 500, 1_000, 5_000, 30_000, 60_000};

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

    private final LongAdder routedEntries = new LongAdder();
    private final LongAdder rewrittenEntries = new LongAdder();
    private final LongAdder failedEntries = new LongAdder();
    private final LongAdder recoveredBuckets = new LongAdder();
    private final LongAdder rangeReads = new LongAdder();
    private final LongAdder rangeReadBytes = new LongAdder();
    private final LongAdder rangeUsefulBytes = new LongAdder();
    private final LongAdder rangeUsefulEntries = new LongAdder();
    private final LongAdder routedBytes = new LongAdder();
    private final LongAdder rewrittenBytes = new LongAdder();
    private final LongAdder compactionEvents = new LongAdder();
    private final StatsBuckets deliveryLagMs = new StatsBuckets(DELIVERY_LAG_BOUNDARIES);
    /** Guards {@link StatsBuckets#snapshot()}, which is not safe against concurrent snapshots. */
    private final Object statsLock = new Object();

    void messageRouted(long bytes) {
        routedEntries.increment();
        routedBytes.add(bytes);
    }

    void messageFailed() {
        failedEntries.increment();
    }

    void messagesFailed(int count) {
        failedEntries.add(count);
    }

    void messagesRewritten(int count) {
        rewrittenEntries.add(count);
    }

    void bytesRewritten(long bytes) {
        rewrittenBytes.add(bytes);
    }

    void recordDeliveryLag(long lagMs) {
        deliveryLagMs.addValue(Math.max(0, lagMs));
    }

    void rangeRead(long readBytes, long usefulBytes, long usefulEntries) {
        rangeReads.increment();
        rangeReadBytes.add(readBytes);
        rangeUsefulBytes.add(usefulBytes);
        rangeUsefulEntries.add(usefulEntries);
    }

    void bucketRecovered() {
        recoveredBuckets.increment();
    }

    void compactionFinished() {
        compactionEvents.increment();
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

    /**
     * Snapshot of the delay-routing metrics, keyed like the bucket delayed-index stats
     * ({@link TopicMetricBean} maps) so the existing topic and namespace Prometheus aggregators
     * export them unchanged. Bucket gauges are computed from the live bucket set passed in.
     */
    Map<String, TopicMetricBean> genTopicMetricMap(Collection<DelayBucket> buckets, long activeSeq) {
        long now = System.currentTimeMillis();
        long activeBuckets = 0;
        long sealedBuckets = 0;
        long coldBuckets = 0;
        long indexEntries = 0;
        long stallAgeMs = 0;
        for (DelayBucket bucket : buckets) {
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
}
