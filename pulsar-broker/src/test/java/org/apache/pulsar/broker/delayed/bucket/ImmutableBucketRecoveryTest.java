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
package org.apache.pulsar.broker.delayed.bucket;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.delayed.proto.DelayedIndex;
import org.apache.pulsar.broker.delayed.proto.SnapshotMetadata;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegment;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegmentMetadata;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.LongBitmap;
import org.apache.pulsar.common.util.collections.LongBitmaps;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class ImmutableBucketRecoveryTest {

    @Test
    public void testCorruptBitmapDoesNotFailBucketRecovery() throws Exception {
        LongBitmap validBitmap = LongBitmaps.create();
        validBitmap.add(1);
        validBitmap.add(2);
        validBitmap.add(3);

        LongBitmap wouldBeCorruptBitmap = LongBitmaps.create();
        wouldBeCorruptBitmap.add(7);
        wouldBeCorruptBitmap.add(8);
        // Truncating the RoaringBitmap serialization makes LongBitmaps.deserialize throw.
        byte[] corruptBitmap = Arrays.copyOf(wouldBeCorruptBitmap.serialize(), 4);

        SnapshotMetadata metadata = new SnapshotMetadata();
        SnapshotSegmentMetadata firstMetadata = metadata.addMetadata();
        firstMetadata.setMaxScheduleTimestamp(1000L).setMinScheduleTimestamp(1L);
        firstMetadata.putDelayedIndexBitMap(101L, validBitmap.serialize());
        SnapshotSegmentMetadata secondMetadata = metadata.addMetadata();
        secondMetadata.setMaxScheduleTimestamp(2000L).setMinScheduleTimestamp(1001L);
        secondMetadata.putDelayedIndexBitMap(102L, corruptBitmap);

        SnapshotSegment firstSegment = new SnapshotSegment();
        for (int i = 1; i <= 3; i++) {
            firstSegment.addIndexe().setTimestamp(100 + i).setLedgerId(101L).setEntryId(i);
        }

        BucketContext ctx = new BucketContext("test-dispatcher", null, FutureUtil.Sequencer.create(),
                new FixedSnapshotStorage(metadata, firstSegment));
        ImmutableBucket bucket = new ImmutableBucket(ctx, 101L, 102L);
        bucket.setBucketId(1L);

        // Before the fix this throws java.nio.BufferUnderflowException and fails the whole recovery.
        List<DelayedIndex> recovered = bucket.asyncRecoverBucketSnapshotEntry(() -> 0L)
                .get(10, TimeUnit.SECONDS);

        assertThat(recovered).hasSize(3);
        assertThat(bucket.getNumberBucketDelayedMessages()).isEqualTo(3);
        assertThat(bucket.getDelayedIndexBitMap()).containsOnlyKeys(101L);
        assertThat(bucket.getDelayedIndexBitMap().get(101L).cardinality()).isEqualTo(3);

        BucketDelayedMessageIndex index = new BucketDelayedMessageIndex();
        index.restore(bucket.getDelayedIndexBitMap());
        assertThat(index.size()).isEqualTo(3);
        assertThat(index.contains(102L, 7L)).isFalse();
    }

    private static final class FixedSnapshotStorage implements BucketSnapshotStorage {
        private final SnapshotMetadata metadata;
        private final SnapshotSegment firstSegment;

        private FixedSnapshotStorage(SnapshotMetadata metadata, SnapshotSegment firstSegment) {
            this.metadata = metadata;
            this.firstSegment = firstSegment;
        }

        @Override
        public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                            List<SnapshotSegment> bucketSnapshotSegments,
                                                            String bucketKey, String topicName,
                                                            String cursorName) {
            return FutureUtil.failedFuture(new UnsupportedOperationException());
        }

        @Override
        public CompletableFuture<SnapshotMetadata> getBucketSnapshotMetadata(long bucketId) {
            return CompletableFuture.completedFuture(metadata);
        }

        @Override
        public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                                                                                 long firstSegmentEntryId,
                                                                                 long lastSegmentEntryId) {
            if (firstSegmentEntryId == 1 && lastSegmentEntryId == 1) {
                return CompletableFuture.completedFuture(List.of(firstSegment));
            }
            return CompletableFuture.completedFuture(List.of());
        }

        @Override
        public CompletableFuture<Long> getBucketSnapshotLength(long bucketId) {
            return CompletableFuture.completedFuture(100L);
        }

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void start() {
        }

        @Override
        public void close() {
        }
    }
}
