// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.observability;

import java.util.concurrent.TimeUnit;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link MicrometerNatsMetricsRecorder} 与 {@link NatsMetricsRecorder} 行为测试。
 */
class MicrometerNatsMetricsRecorderTest {

    @Test
    void shouldRejectNullRegistry() {
        assertThatThrownBy(() -> new MicrometerNatsMetricsRecorder(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void shouldProvideNoopRecorderSingleton() {
        NatsMetricsRecorder noop = NatsMetricsRecorder.noop();
        assertThat(noop).isSameAs(NatsMetricsRecorder.noop());
        assertThatCode(() -> {
            noop.recordCorePublish("success", 10L);
            noop.recordCoreRequest("timeout", 20L);
            noop.recordCoreConsume("l1", "listener", "success", 30L);
            noop.recordCoreOverload("l1", "responder");
            noop.recordJetStreamPublish("error", 40L);
            noop.recordJetStreamConsume("j1", "S1", "D1", "auto", "success", 50L);
            noop.recordJetStreamRetry("j1", "S1", "D1");
            noop.recordJetStreamAck("j1", "S1", "D1", "ack");
        }).doesNotThrowAnyException();
    }

    @Test
    void shouldRecordAllEightMetricsWithLowCardinalityTags() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerNatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);

        recorder.recordCorePublish("success", TimeUnit.MILLISECONDS.toNanos(5));
        recorder.recordCoreRequest("no_responders", TimeUnit.MILLISECONDS.toNanos(12));
        recorder.recordCoreConsume("orderListener", "listener", "success", TimeUnit.MILLISECONDS.toNanos(8));
        recorder.recordCoreOverload("invResponder", "responder");
        recorder.recordJetStreamPublish("timeout", TimeUnit.MILLISECONDS.toNanos(25));
        recorder.recordJetStreamConsume("jsOrder", "ORDERS", "orders-svc", "auto", "error", TimeUnit.MILLISECONDS.toNanos(15));
        recorder.recordJetStreamRetry("jsOrder", "ORDERS", "orders-svc");
        recorder.recordJetStreamAck("jsOrder", "ORDERS", "orders-svc", "nak_delay");

        Timer corePublish = registry.find("nats.core.publish").tag("outcome", "success").timer();
        assertThat(corePublish).isNotNull();
        assertThat(corePublish.count()).isEqualTo(1);
        assertThat(corePublish.totalTime(TimeUnit.MILLISECONDS)).isGreaterThanOrEqualTo(5.0);

        Timer coreRequest = registry.find("nats.core.request").tag("outcome", "no_responders").timer();
        assertThat(coreRequest).isNotNull();
        assertThat(coreRequest.count()).isEqualTo(1);

        Timer coreConsume = registry.find("nats.core.consume")
                .tags("listener", "orderListener", "mode", "listener", "outcome", "success")
                .timer();
        assertThat(coreConsume).isNotNull();
        assertThat(coreConsume.count()).isEqualTo(1);

        Counter coreOverload = registry.find("nats.core.overload")
                .tags("listener", "invResponder", "mode", "responder")
                .counter();
        assertThat(coreOverload).isNotNull();
        assertThat(coreOverload.count()).isEqualTo(1.0);

        Timer jsPublish = registry.find("nats.jetstream.publish").tag("outcome", "timeout").timer();
        assertThat(jsPublish).isNotNull();
        assertThat(jsPublish.count()).isEqualTo(1);

        Timer jsConsume = registry.find("nats.jetstream.consume")
                .tags("listener", "jsOrder", "stream", "ORDERS", "durable", "orders-svc",
                        "ack_mode", "auto", "outcome", "error")
                .timer();
        assertThat(jsConsume).isNotNull();
        assertThat(jsConsume.count()).isEqualTo(1);

        Counter jsRetry = registry.find("nats.jetstream.retry")
                .tags("listener", "jsOrder", "stream", "ORDERS", "durable", "orders-svc")
                .counter();
        assertThat(jsRetry).isNotNull();
        assertThat(jsRetry.count()).isEqualTo(1.0);

        Counter jsAck = registry.find("nats.jetstream.ack")
                .tags("listener", "jsOrder", "stream", "ORDERS", "durable", "orders-svc", "action", "nak_delay")
                .counter();
        assertThat(jsAck).isNotNull();
        assertThat(jsAck.count()).isEqualTo(1.0);

        assertThat(registry.getMeters()).hasSize(8);
        for (Meter meter : registry.getMeters()) {
            assertThat(meter.getId().getTags())
                    .extracting(io.micrometer.core.instrument.Tag::getKey)
                    .doesNotContain("subject");
        }
    }

    @Test
    void shouldSanitizeBlankAndNullTagsAndClampNegativeDuration() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerNatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);

        recorder.recordCorePublish("   ", -500L);
        recorder.recordJetStreamConsume(null, "", "  ", null, "", -100L);
        recorder.recordJetStreamAck(null, "", " ", null);

        Timer corePublish = registry.find("nats.core.publish").tag("outcome", "unknown").timer();
        assertThat(corePublish).isNotNull();
        assertThat(corePublish.count()).isEqualTo(1);
        assertThat(corePublish.totalTime(TimeUnit.NANOSECONDS)).isEqualTo(0.0);

        Timer jsConsume = registry.find("nats.jetstream.consume")
                .tags("listener", "unknown", "stream", "unknown", "durable", "unknown",
                        "ack_mode", "unknown", "outcome", "unknown")
                .timer();
        assertThat(jsConsume).isNotNull();
        assertThat(jsConsume.count()).isEqualTo(1);
        assertThat(jsConsume.totalTime(TimeUnit.NANOSECONDS)).isEqualTo(0.0);

        Counter jsAck = registry.find("nats.jetstream.ack")
                .tags("listener", "unknown", "stream", "unknown", "durable", "unknown", "action", "unknown")
                .counter();
        assertThat(jsAck).isNotNull();
        assertThat(jsAck.count()).isEqualTo(1.0);
    }

    @Test
    void shouldSwallowRuntimeExceptionsFromMeterRegistry() {
        MeterRegistry broken = mock(MeterRegistry.class);
        when(broken.timer(anyString(), any(String[].class))).thenThrow(new IllegalStateException("registry boom"));
        when(broken.counter(anyString(), any(String[].class))).thenThrow(new IllegalStateException("registry boom"));

        MicrometerNatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(broken);

        assertThatCode(() -> {
            recorder.recordCorePublish("success", 100L);
            recorder.recordCoreRequest("success", 100L);
            recorder.recordCoreConsume("l", "listener", "success", 100L);
            recorder.recordCoreOverload("l", "listener");
            recorder.recordJetStreamPublish("success", 100L);
            recorder.recordJetStreamConsume("l", "s", "d", "auto", "success", 100L);
            recorder.recordJetStreamRetry("l", "s", "d");
            recorder.recordJetStreamAck("l", "s", "d", "ack");
        }).doesNotThrowAnyException();
    }
}
