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
package org.apache.pulsar.broker.service;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.testng.annotations.Test;

/**
 * Startup validation for delayed-delivery write routing: the router arms due wake-ups on the
 * timer exposed by the configured factory, so enabling routing with a factory that has none must
 * fail the broker rather than silently leave every topic on the native delayed path.
 */
@Test(groups = "broker")
public class BrokerServiceDelayWriteRoutingValidationTest {

    @Test
    public void failsStartupWhenRoutingIsEnabledAndFactoryHasNoTimer() {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setDelayedDeliveryWriteRoutingEnabled(true);
        config.setDelayedDeliveryTrackerFactoryClassName(NoTimerFactory.class.getName());

        assertThatThrownBy(() ->
                BrokerService.validateDelayedDeliveryWriteRouting(config, new NoTimerFactory()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("delayedDeliveryWriteRoutingEnabled=true")
                .hasMessageContaining(NoTimerFactory.class.getName());
    }

    @Test
    public void ignoresTheMissingTimerWhenRoutingIsDisabled() {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setDelayedDeliveryWriteRoutingEnabled(false);
        config.setDelayedDeliveryTrackerFactoryClassName(NoTimerFactory.class.getName());

        assertThatCode(() ->
                BrokerService.validateDelayedDeliveryWriteRouting(config, new NoTimerFactory()))
                .doesNotThrowAnyException();
    }

    @Test
    public void acceptsAFactoryThatExposesATimerWhenRoutingIsEnabled() {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setDelayedDeliveryWriteRoutingEnabled(true);
        config.setDelayedDeliveryTrackerFactoryClassName(TimerFactory.class.getName());
        Timer timer = new HashedWheelTimer(new DefaultThreadFactory("delay-validation-test"),
                100, TimeUnit.MILLISECONDS);
        try {
            assertThatCode(() -> BrokerService.validateDelayedDeliveryWriteRouting(
                    config, new TimerFactory(timer))).doesNotThrowAnyException();
        } finally {
            timer.stop();
        }
    }

    /** A custom factory compiled against the interface default: it exposes no timer. */
    static class NoTimerFactory implements DelayedDeliveryTrackerFactory {
        @Override
        public void initialize(PulsarService pulsarService) {
        }

        @Override
        public DelayedDeliveryTracker newTracker(
                AbstractPersistentDispatcherMultipleConsumers dispatcher) {
            return null;
        }

        @Override
        public void close() {
        }
    }

    static class TimerFactory extends NoTimerFactory {
        private final Timer timer;

        TimerFactory(Timer timer) {
            this.timer = timer;
        }

        @Override
        public Timer getTimer() {
            return timer;
        }
    }
}
