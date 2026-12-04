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
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * The delay router rewrites entries directly into the business ledger, bypassing the normal
 * publish path that advances the transaction buffer's max-read position. On a transaction-enabled
 * broker the rewritten entry is then invisible to the dispatchers unless the read boundary is
 * advanced explicitly.
 */
@Test(groups = "broker")
public class DelayWriteRoutingTxnIntegrationTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setTransactionCoordinatorEnabled(true);
        conf.setDelayedDeliveryEnabled(true);
        conf.setDelayedDeliveryWriteRoutingEnabled(true);
        conf.setDelayedDeliveryTickTimeMillis(100);
        baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @Test(timeOut = 30000)
    public void rewrittenDelayedMessageIsVisibleOnTxnEnabledTopic() throws Exception {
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
                .value("txn-visible".getBytes(StandardCharsets.UTF_8)).send();

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get(10, TimeUnit.SECONDS).orElseThrow();
        assertThat(persistentTopic.getManagedLedger().getProperties())
                .containsKey(TopicDelayRouter.REGISTRY_PROPERTY);

        // The rewrite is behind the max-read position; the router advances it after appending.
        Message<byte[]> received = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        assertThat(new String(received.getValue(), StandardCharsets.UTF_8)).isEqualTo("txn-visible");
        consumer.acknowledge(received);
    }
}
