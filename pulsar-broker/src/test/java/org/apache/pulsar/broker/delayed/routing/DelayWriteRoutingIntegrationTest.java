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
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * End-to-end coverage of the delay write-routing path on a real broker: a delayed message is
 * routed into the delay storage instead of the business ledger, then rewritten to the business
 * ledger when due and delivered to the consumer.
 */
@Test(groups = "broker")
public class DelayWriteRoutingIntegrationTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setDelayedDeliveryEnabled(true);
        conf.setDelayedDeliveryWriteRoutingEnabled(true);
        conf.setDelayedDeliveryTickTimeMillis(100);
        // Small enough to force chunking in the chunked-delayed-message test.
        conf.setMaxMessageSize(64 * 1024);
        // Small enough that two routed messages seal a bucket (and persist its index snapshot).
        conf.setDelayedDeliveryWriteRoutingBucketMaxEntries(2);
        // One key per segment, so a sealed bucket with two distinct keys persists two segments.
        conf.setDelayedDeliveryWriteRoutingIndexSegmentEntries(1);
        baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @Test(timeOut = 30000)
    public void routesDelayedMessageIntoDelayStorageThenRewritesAtDue() throws Exception {
        String topic = newTopicName();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();

        long deliverAt = System.currentTimeMillis() + 1500;
        producer.newMessage().deliverAt(deliverAt)
                .value("hello".getBytes(StandardCharsets.UTF_8)).send();

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get(10, TimeUnit.SECONDS).orElseThrow();
        ManagedLedger businessLedger = persistentTopic.getManagedLedger();
        // The delayed message went to the delay storage: the registry exists, the business
        // ledger is still empty.
        assertThat(businessLedger.getProperties()).containsKey(TopicDelayRouter.REGISTRY_PROPERTY);
        assertThat(businessLedger.getNumberOfEntries()).isZero();

        // Never delivered early, delivered once due.
        assertThat(consumer.receive(500, TimeUnit.MILLISECONDS)).isNull();
        Message<byte[]> received = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        assertThat(new String(received.getValue(), StandardCharsets.UTF_8)).isEqualTo("hello");
        consumer.acknowledge(received);

        // The rewrite appended exactly the message body to the business ledger.
        assertThat(businessLedger.getNumberOfEntries()).isEqualTo(1);
    }

    @Test(timeOut = 30000)
    public void unloadRecoversSealedBucketFromItsIndexSnapshot() throws Exception {
        String topic = newTopicName();
        // No batching: each send must be its own routed entry so the second one seals the bucket.
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(false)
                .create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();

        // Distinct due keys (over one 512ms granularity apart) force one index segment each.
        long base = System.currentTimeMillis();
        producer.newMessage().deliverAt(base + 3000)
                .value("a".getBytes(StandardCharsets.UTF_8)).send();
        producer.newMessage().deliverAt(base + 3600)
                .value("b".getBytes(StandardCharsets.UTF_8)).send();

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get(10, TimeUnit.SECONDS).orElseThrow();
        ManagedLedger businessLedger = persistentTopic.getManagedLedger();
        // The second routed message seals bucket 1, which persists its index as segments + manifest.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(businessLedger.getProperties().get(TopicDelayRouter.REGISTRY_PROPERTY))
                        .contains("sealed=1").contains("seg=1:"));
        assertThat(businessLedger.getNumberOfEntries()).isZero();

        // Unload and reopen the topic: recovery decodes the snapshot instead of scanning.
        admin.topics().unload(topic);

        Message<byte[]> first = consumer.receive(10, TimeUnit.SECONDS);
        Message<byte[]> second = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(first).isNotNull();
        assertThat(second).isNotNull();
        assertThat(Arrays.asList(
                new String(first.getValue(), StandardCharsets.UTF_8),
                new String(second.getValue(), StandardCharsets.UTF_8)))
                .containsExactlyInAnyOrder("a", "b");
        consumer.acknowledge(first);
        consumer.acknowledge(second);
    }

    @Test(timeOut = 30000)
    public void chunkedDelayedMessageStaysOnTheNativePath() throws Exception {
        String topic = newTopicName();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(false)
                .enableChunking(true)
                .create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();

        byte[] payload = new byte[200 * 1024];
        Arrays.fill(payload, (byte) 'x');
        long deliverAt = System.currentTimeMillis() + 1500;
        producer.newMessage().deliverAt(deliverAt).value(payload).send();

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get(10, TimeUnit.SECONDS).orElseThrow();
        // Chunked delayed messages are not routed into the delay storage.
        assertThat(persistentTopic.getManagedLedger().getProperties())
                .doesNotContainKey(TopicDelayRouter.REGISTRY_PROPERTY);

        Message<byte[]> received = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        assertThat(received.getValue()).isEqualTo(payload);
    }

    @Test(timeOut = 30000)
    public void truncateClearsPendingDelayedMessages() throws Exception {
        String topic = newTopicName();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();

        long deliverAt = System.currentTimeMillis() + 5000;
        producer.newMessage().deliverAt(deliverAt)
                .value("gone".getBytes(StandardCharsets.UTF_8)).send();

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get(10, TimeUnit.SECONDS).orElseThrow();
        ManagedLedger businessLedger = persistentTopic.getManagedLedger();
        assertThat(businessLedger.getProperties()).containsKey(TopicDelayRouter.REGISTRY_PROPERTY);

        admin.topics().truncate(topic);

        // The delay storage is cleared and its registry reset before the business ledger truncate.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(businessLedger.getProperties().get(TopicDelayRouter.REGISTRY_PROPERTY))
                        .isEqualTo(BucketRegistry.INITIAL));
        // The pending delayed message must never surface, even past its original due time.
        assertThat(consumer.receive(7000, TimeUnit.MILLISECONDS)).isNull();
    }

    @Test(timeOut = 30000)
    public void topicPolicyOverridesTheBrokerWriteRoutingSwitch() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        // The broker enables write routing; a topic policy turns it off for this topic only.
        admin.topicPolicies().setDelayedDeliveryPolicy(topic, DelayedDeliveryPolicies.builder()
                .active(true)
                .tickTime(100)
                .maxDeliveryDelayInMillis(Long.MAX_VALUE)
                .writeRoutingEnabled(false)
                .build());

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();
        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get(10, TimeUnit.SECONDS).orElseThrow();
        assertThat(persistentTopic.isDelayedDeliveryWriteRoutingEnabled()).isFalse();

        producer.newMessage().deliverAt(System.currentTimeMillis() + 1500)
                .value("native".getBytes(StandardCharsets.UTF_8)).send();

        // With routing disabled the message stays on the native delayed path: no delay storage.
        assertThat(persistentTopic.getManagedLedger().getProperties())
                .doesNotContainKey(TopicDelayRouter.REGISTRY_PROPERTY);
        Message<byte[]> received = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        assertThat(new String(received.getValue(), StandardCharsets.UTF_8)).isEqualTo("native");
        consumer.acknowledge(received);

        admin.topicPolicies().removeDelayedDeliveryPolicy(topic);
    }

    @Test(timeOut = 30000)
    public void topicPolicyTurningRoutingOffStopsNewPublishesFromRouting() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();
        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get(10, TimeUnit.SECONDS).orElseThrow();
        ManagedLedger businessLedger = persistentTopic.getManagedLedger();

        // The broker enables write routing: the first delayed message opens the delay storage.
        producer.newMessage().deliverAt(System.currentTimeMillis() + 8000)
                .value("first".getBytes(StandardCharsets.UTF_8)).send();
        assertThat(businessLedger.getProperties()).containsKey(TopicDelayRouter.REGISTRY_PROPERTY);
        assertThat(businessLedger.getNumberOfEntries()).isZero();

        // Turning routing off for this topic keeps the existing storage draining, but a policy
        // override must apply to new publishes even though the broker-wide switch is still on.
        admin.topicPolicies().setDelayedDeliveryPolicy(topic, DelayedDeliveryPolicies.builder()
                .active(true)
                .tickTime(100)
                .maxDeliveryDelayInMillis(Long.MAX_VALUE)
                .writeRoutingEnabled(false)
                .build());
        assertThat(persistentTopic.isDelayedDeliveryWriteRoutingEnabled()).isFalse();

        // The second delayed message falls back to the native path: it is appended to the
        // business ledger right away instead of the delay storage.
        producer.newMessage().deliverAt(System.currentTimeMillis() + 1500)
                .value("second".getBytes(StandardCharsets.UTF_8)).send();
        assertThat(businessLedger.getNumberOfEntries()).isEqualTo(1);

        // Native delayed delivery still holds it back until due, and the first message is
        // rewritten into the business ledger when its own due time comes.
        Message<byte[]> second = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(second).isNotNull();
        assertThat(new String(second.getValue(), StandardCharsets.UTF_8)).isEqualTo("second");
        consumer.acknowledge(second);

        Message<byte[]> first = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(first).isNotNull();
        assertThat(new String(first.getValue(), StandardCharsets.UTF_8)).isEqualTo("first");
        consumer.acknowledge(first);

        admin.topicPolicies().removeDelayedDeliveryPolicy(topic);
    }
}
