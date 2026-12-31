// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.github.codingox.nats.annotation.AckMode;
import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.JetStreamException;
import io.github.codingox.nats.exception.NatsSerializationException;
import io.github.codingox.nats.jetstream.support.DefaultJetStreamAcknowledgment;
import io.github.codingox.nats.jetstream.support.PullFetchSource;
import io.github.codingox.nats.listener.support.ListenerInvocationMode;
import io.github.codingox.nats.listener.support.NatsListenerMethodInvoker;
import io.github.codingox.nats.observability.MicrometerNatsMetricsRecorder;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.Message;
import io.nats.client.PublishOptions;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.PublishAck;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsJetStreamMetaData;
import org.junit.jupiter.api.Test;
import org.springframework.core.ResolvableType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * JetStream 发布、手动确认句柄与消费容器可观测性埋点测试。
 */
class JetStreamObservabilityMetricsTest {

    private static final NatsMessageCodec CODEC = new NatsMessageCodec() {
        @Override
        public byte[] encode(Object payload) {
            return payload == null ? new byte[0] : String.valueOf(payload).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Object decode(byte[] data, ResolvableType targetType) {
            String text = new String(data, StandardCharsets.UTF_8);
            if ("bad-json".equals(text)) {
                throw new NatsSerializationException("bad payload");
            }
            return text;
        }
    };

    @Test
    void shouldRecordJetStreamSyncAndAsyncPublishOutcomes() throws Exception {
        JetStream js = mock(JetStream.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);
        DefaultJetStreamTemplate template = new DefaultJetStreamTemplate(
                js, CODEC, Duration.ofMillis(80), recorder);

        PublishAck ack = mock(PublishAck.class);

        // sync success
        when(js.publish(anyString(), any(), any(byte[].class), any(PublishOptions.class))).thenReturn(ack);
        assertThat(template.publish("orders.created", "ok")).isSameAs(ack);

        // sync timeout
        when(js.publish(anyString(), any(), any(byte[].class), any(PublishOptions.class)))
                .thenThrow(new IOException("timed out", new java.util.concurrent.TimeoutException("boom")));
        assertThatThrownBy(() -> template.publish("orders.timeout", "x"))
                .isInstanceOf(JetStreamException.class);

        // sync error
        when(js.publish(anyString(), any(), any(byte[].class), any(PublishOptions.class)))
                .thenThrow(new IOException("io failure"));
        assertThatThrownBy(() -> template.publish("orders.error", "x"))
                .isInstanceOf(JetStreamException.class);

        // async success
        when(js.publishAsync(anyString(), any(), any(byte[].class), any(PublishOptions.class)))
                .thenReturn(CompletableFuture.completedFuture(ack));
        assertThat(template.publishAsync("orders.async.ok", "ok").get(2, TimeUnit.SECONDS)).isSameAs(ack);

        // async timeout
        when(js.publishAsync(anyString(), any(), any(byte[].class), any(PublishOptions.class)))
                .thenReturn(new CompletableFuture<>());
        assertThatThrownBy(() -> template.publishAsync("orders.async.timeout", "x", null,
                PublishOptions.builder().streamTimeout(Duration.ofMillis(40)).build()).get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(JetStreamException.class);

        // async sync-throw error
        when(js.publishAsync(anyString(), any(), any(byte[].class), any(PublishOptions.class)))
                .thenThrow(new IllegalStateException("closed"));
        assertThatThrownBy(() -> template.publishAsync("orders.async.err", "x"))
                .isInstanceOf(IllegalStateException.class);

        // async prepare validation error
        assertThatThrownBy(() -> template.publishAsync("invalid..subject", "x"))
                .isInstanceOf(IllegalArgumentException.class);

        assertThat(timerCount(registry, "nats.jetstream.publish", "outcome", "success")).isEqualTo(2);
        assertThat(timerCount(registry, "nats.jetstream.publish", "outcome", "timeout")).isEqualTo(2);
        assertThat(timerCount(registry, "nats.jetstream.publish", "outcome", "error")).isEqualTo(3);
    }

    @Test
    void shouldNotifyAckOutcomeCallbackOnceOnTerminalTransition() {
        Message msg = mock(Message.class);
        Queue<String> actions = new ConcurrentLinkedQueue<>();
        DefaultJetStreamAcknowledgment ackHandle = new DefaultJetStreamAcknowledgment(msg, () -> false, actions::add);
        ackHandle.ack();
        assertThat(actions).containsExactly("ack");

        DefaultJetStreamAcknowledgment nakHandle = new DefaultJetStreamAcknowledgment(msg, () -> false, actions::add);
        nakHandle.nak();
        assertThat(actions).containsExactly("ack", "nak");

        DefaultJetStreamAcknowledgment nakDelayHandle = new DefaultJetStreamAcknowledgment(msg, () -> false, actions::add);
        nakDelayHandle.nakWithDelay(Duration.ofSeconds(1));
        assertThat(actions).containsExactly("ack", "nak", "nak_delay");

        DefaultJetStreamAcknowledgment termHandle = new DefaultJetStreamAcknowledgment(msg, () -> false, actions::add);
        termHandle.term();
        assertThat(actions).containsExactly("ack", "nak", "nak_delay", "term");
    }

    @Test
    void shouldRecordAutoModeOutcomesAndRetriesAndPreventSubjectCardinality() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        try {
            Queue<Message> queue = new ConcurrentLinkedQueue<>();
            for (int i = 0; i < 30; i++) {
                queue.add(mockJsMessage("orders.dyn." + i, "ok", i + 1, 1));
            }
            queue.add(mockJsMessage("orders.err.delay", "delay", 31, 1));
            queue.add(mockJsMessage("orders.err.nak", "nak", 32, 1));       // not exhausted -> retry
            queue.add(mockJsMessage("orders.err.exhausted", "nak", 33, 3)); // exhausted (maxDeliver=3) -> no retry
            queue.add(mockJsMessage("orders.err.term", "term", 34, 1));

            CountDownLatch processed = new CountDownLatch(34);
            AutoTarget target = new AutoTarget(processed);
            JetStreamFailureHandler failureHandler = ctx -> {
                String subject = ctx.subject();
                if (subject.endsWith(".delay")) {
                    return FailureAction.nakWithDelay(Duration.ofMillis(50));
                }
                if (subject.endsWith(".nak") || subject.endsWith(".exhausted")) {
                    return FailureAction.nak();
                }
                return FailureAction.term();
            };

            JetStreamListenerContainer container = buildContainer(
                    "autoObs",
                    AckMode.AUTO,
                    target,
                    "onMessage",
                    queue,
                    failureHandler,
                    Duration.ofMinutes(1),
                    timer,
                    recorder);
            container.start();
            assertThat(processed.await(5, TimeUnit.SECONDS)).isTrue();
            waitUntil(() -> counterVal(registry, "nats.jetstream.ack",
                    "listener", "autoObs", "stream", "ORDERS", "durable", "d1", "action", "term") == 1.0, 3000);
            waitUntil(() -> timerCount(registry, "nats.jetstream.consume",
                    "listener", "autoObs", "stream", "ORDERS", "durable", "d1", "ack_mode", "auto", "outcome", "error") == 4, 3000);
            container.stop(Duration.ofSeconds(2));

            assertThat(timerCount(registry, "nats.jetstream.consume",
                    "listener", "autoObs", "stream", "ORDERS", "durable", "d1", "ack_mode", "auto", "outcome", "success"))
                    .isEqualTo(30);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "autoObs", "stream", "ORDERS", "durable", "d1", "action", "ack"))
                    .isEqualTo(30.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "autoObs", "stream", "ORDERS", "durable", "d1", "action", "nak_delay"))
                    .isEqualTo(1.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "autoObs", "stream", "ORDERS", "durable", "d1", "action", "nak"))
                    .isEqualTo(2.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "autoObs", "stream", "ORDERS", "durable", "d1", "action", "term"))
                    .isEqualTo(1.0);
            // Retry count = 1 (nak_delay) + 1 (non-exhausted nak); exhausted nak MUST NOT increment retry
            assertThat(counterVal(registry, "nats.jetstream.retry",
                    "listener", "autoObs", "stream", "ORDERS", "durable", "d1"))
                    .isEqualTo(2.0);

            for (Meter meter : registry.getMeters()) {
                for (Tag tag : meter.getId().getTags()) {
                    assertThat(tag.getKey()).isNotEqualTo("subject");
                    assertThat(tag.getValue()).doesNotContain("orders.dyn.");
                }
            }
        } finally {
            timer.shutdownNow();
        }
    }

    @Test
    void shouldRecordAutoModeRevokedOnMaxDuration() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        try {
            Queue<Message> queue = new ConcurrentLinkedQueue<>();
            Message slow = mockJsMessage("orders.slow", "slow", 1, 1);
            queue.add(slow);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            SlowAutoTarget target = new SlowAutoTarget(entered, release);
            JetStreamListenerContainer container = buildContainer(
                    "autoRevoke",
                    AckMode.AUTO,
                    target,
                    "onMessage",
                    queue,
                    ctx -> FailureAction.nak(),
                    Duration.ofMillis(60),
                    timer,
                    recorder);
            container.start();
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            waitUntil(() -> counterVal(registry, "nats.jetstream.ack",
                    "listener", "autoRevoke", "stream", "ORDERS", "durable", "d1", "action", "revoked") == 1.0, 2000);
            release.countDown();
            waitUntil(() -> timerCount(registry, "nats.jetstream.consume",
                    "listener", "autoRevoke", "stream", "ORDERS", "durable", "d1", "ack_mode", "auto", "outcome", "revoked") == 1, 2000);
            container.stop(Duration.ofSeconds(2));
        } finally {
            timer.shutdownNow();
        }
    }

    @Test
    void shouldRecordManualModeAckOutcomesUnacknowledgedAndArgErrorTerm() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        try {
            Queue<Message> queue = new ConcurrentLinkedQueue<>();
            queue.add(mockJsMessage("orders.m", "ack", 1, 1));
            queue.add(mockJsMessage("orders.m", "nak", 2, 1));
            queue.add(mockJsMessage("orders.m", "delay", 3, 1));
            queue.add(mockJsMessage("orders.m", "term", 4, 1));
            queue.add(mockJsMessage("orders.m", "forget", 5, 1));
            Message badMsg = mockJsMessage("orders.m", "bad-json", 6, 1);
            queue.add(badMsg);

            CountDownLatch handled = new CountDownLatch(5);
            ManualTarget target = new ManualTarget(handled);
            JetStreamListenerContainer container = buildContainer(
                    "manualObs",
                    AckMode.MANUAL,
                    target,
                    "onMessage",
                    queue,
                    ctx -> FailureAction.nak(),
                    Duration.ofMinutes(1),
                    timer,
                    recorder);
            container.start();
            assertThat(handled.await(3, TimeUnit.SECONDS)).isTrue();
            waitUntil(() -> timerCount(registry, "nats.jetstream.consume",
                    "listener", "manualObs", "stream", "ORDERS", "durable", "d1", "ack_mode", "manual", "outcome", "error") == 1, 3000);
            waitUntil(() -> timerCount(registry, "nats.jetstream.consume",
                    "listener", "manualObs", "stream", "ORDERS", "durable", "d1", "ack_mode", "manual", "outcome", "success") == 5, 3000);
            container.stop(Duration.ofSeconds(2));

            verify(badMsg).term();
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "manualObs", "stream", "ORDERS", "durable", "d1", "action", "ack")).isEqualTo(1.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "manualObs", "stream", "ORDERS", "durable", "d1", "action", "nak")).isEqualTo(1.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "manualObs", "stream", "ORDERS", "durable", "d1", "action", "nak_delay")).isEqualTo(1.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "manualObs", "stream", "ORDERS", "durable", "d1", "action", "term")).isEqualTo(2.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "manualObs", "stream", "ORDERS", "durable", "d1", "action", "unacknowledged")).isEqualTo(1.0);
            assertThat(counterVal(registry, "nats.jetstream.retry",
                    "listener", "manualObs", "stream", "ORDERS", "durable", "d1")).isEqualTo(2.0);
        } finally {
            timer.shutdownNow();
        }
    }

    @Test
    void shouldRecordRevokedOnceForManualShutdownWithAckHandle() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        try {
            Queue<Message> queue = new ConcurrentLinkedQueue<>();
            queue.add(mockJsMessage("orders.m", "block", 1, 1));
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            BlockingManualTarget target = new BlockingManualTarget(entered, release);
            JetStreamListenerContainer container = buildContainer(
                    "manualRevokeAck",
                    AckMode.MANUAL,
                    target,
                    "onMessage",
                    queue,
                    ctx -> FailureAction.nak(),
                    Duration.ofMinutes(1),
                    timer,
                    recorder,
                    Duration.ofMillis(80));
            container.start();
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            container.stop(Duration.ofMillis(80));
            release.countDown();

            assertThat(timerCount(registry, "nats.jetstream.consume",
                    "listener", "manualRevokeAck", "stream", "ORDERS", "durable", "d1",
                    "ack_mode", "manual", "outcome", "revoked")).isEqualTo(1);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "manualRevokeAck", "stream", "ORDERS", "durable", "d1",
                    "action", "revoked")).isEqualTo(1.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "manualRevokeAck", "stream", "ORDERS", "durable", "d1",
                    "action", "ack")).isEqualTo(0.0);
        } finally {
            timer.shutdownNow();
        }
    }

    @Test
    void shouldRecordRevokedOnceForManualShutdownWithoutAckHandle() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        try {
            Queue<Message> queue = new ConcurrentLinkedQueue<>();
            queue.add(mockJsMessage("orders.m", "block", 1, 1));
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            BlockingManualNoHandleTarget target = new BlockingManualNoHandleTarget(entered, release);
            JetStreamListenerContainer container = buildContainer(
                    "manualRevokeNoHandle",
                    AckMode.MANUAL,
                    target,
                    "onMessage",
                    queue,
                    ctx -> FailureAction.nak(),
                    Duration.ofMinutes(1),
                    timer,
                    recorder,
                    Duration.ofMillis(80));
            container.start();
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            container.stop(Duration.ofMillis(80));
            release.countDown();

            assertThat(timerCount(registry, "nats.jetstream.consume",
                    "listener", "manualRevokeNoHandle", "stream", "ORDERS", "durable", "d1",
                    "ack_mode", "manual", "outcome", "revoked")).isEqualTo(1);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "manualRevokeNoHandle", "stream", "ORDERS", "durable", "d1",
                    "action", "revoked")).isEqualTo(1.0);
        } finally {
            timer.shutdownNow();
        }
    }

    @Test
    void shouldRecordRevokedOnArgErrorWhenHandleAlreadyRevokedOrExpiredWithoutHandle() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        try {
            // 1. with handle, external revoke triggers before argError calls acknowledgment.term()
            AtomicBoolean graceExpiredWithHandle = new AtomicBoolean(false);
            Message msgWithHandle = mockJsMessage("orders.m", "bad-json", 1, 1);
            NatsMessageCodec flipRevokeCodec = new NatsMessageCodec() {
                @Override
                public byte[] encode(Object payload) {
                    return new byte[0];
                }

                @Override
                public Object decode(byte[] data, ResolvableType targetType) {
                    graceExpiredWithHandle.set(true);
                    throw new NatsSerializationException("bad payload");
                }
            };
            Method mWithHandle = findMethod(ManualTarget.class, "onMessage");
            DefaultJetStreamAcknowledgment revokedHandle = new DefaultJetStreamAcknowledgment(
                    msgWithHandle,
                    graceExpiredWithHandle::get,
                    action -> recorder.recordJetStreamAck("argErrWithHandle", "ORDERS", "d1", action));
            NatsListenerMethodInvoker invoker1 = new NatsListenerMethodInvoker(
                    new ManualTarget(new CountDownLatch(1)), mWithHandle, ManualTarget.class,
                    ListenerInvocationMode.JETSTREAM_MANUAL, flipRevokeCodec, s -> s);
            invoker1.invoke(msgWithHandle, revokedHandle, (r, e) -> {
            }, argErr -> {
                assertThatThrownBy(revokedHandle::term).isInstanceOf(IllegalStateException.class);
            });
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "argErrWithHandle", "stream", "ORDERS", "durable", "d1",
                    "action", "revoked")).isEqualTo(1.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "argErrWithHandle", "stream", "ORDERS", "durable", "d1",
                    "action", "term")).isEqualTo(0.0);

            // 2. without handle in container: argError fires after session grace expired
            Queue<Message> queue = new ConcurrentLinkedQueue<>();
            Message badMsg = mockJsMessage("orders.m", "bad-json", 2, 1);
            queue.add(badMsg);
            CountDownLatch enteredDecode = new CountDownLatch(1);
            CountDownLatch releaseDecode = new CountDownLatch(1);
            NatsMessageCodec slowBadCodec = new NatsMessageCodec() {
                @Override
                public byte[] encode(Object payload) {
                    return new byte[0];
                }

                @Override
                public Object decode(byte[] data, ResolvableType targetType) {
                    enteredDecode.countDown();
                    try {
                        releaseDecode.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException ex) {
                        // expected on shutdown expire
                    }
                    throw new NatsSerializationException("bad payload after expire");
                }
            };
            JetStreamListenerContainer container = buildContainer(
                    "argErrNoHandle",
                    AckMode.MANUAL,
                    new BlockingManualNoHandleTarget(new CountDownLatch(1), new CountDownLatch(0)),
                    "onMessage",
                    queue,
                    ctx -> FailureAction.nak(),
                    Duration.ofMinutes(1),
                    timer,
                    recorder,
                    Duration.ofMillis(80),
                    slowBadCodec);
            container.start();
            assertThat(enteredDecode.await(2, TimeUnit.SECONDS)).isTrue();
            container.stop(Duration.ofMillis(80));
            releaseDecode.countDown();
            waitUntil(() -> counterVal(registry, "nats.jetstream.ack",
                    "listener", "argErrNoHandle", "stream", "ORDERS", "durable", "d1",
                    "action", "revoked") >= 1.0, 2000);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "argErrNoHandle", "stream", "ORDERS", "durable", "d1",
                    "action", "revoked")).isEqualTo(1.0);
            assertThat(counterVal(registry, "nats.jetstream.ack",
                    "listener", "argErrNoHandle", "stream", "ORDERS", "durable", "d1",
                    "action", "term")).isEqualTo(0.0);
        } finally {
            timer.shutdownNow();
        }
    }

    @Test
    void shouldReportOnlyAckWhenRevokeRacesWithSuccessfulInFlightAck() throws Exception {
        Message msg = mock(Message.class);
        CountDownLatch enteredAck = new CountDownLatch(1);
        CountDownLatch releaseAck = new CountDownLatch(1);
        org.mockito.Mockito.doAnswer(inv -> {
            enteredAck.countDown();
            releaseAck.await(3, TimeUnit.SECONDS);
            return null;
        }).when(msg).ack();

        List<String> callbacks = new CopyOnWriteArrayList<>();
        DefaultJetStreamAcknowledgment handle = new DefaultJetStreamAcknowledgment(msg, () -> false, callbacks::add);

        AtomicReference<Throwable> ackErr = new AtomicReference<>();
        Thread threadA = Thread.ofVirtual().start(() -> {
            try {
                handle.ack();
            } catch (Throwable ex) {
                ackErr.set(ex);
            }
        });
        assertThat(enteredAck.await(2, TimeUnit.SECONDS)).isTrue();

        boolean revokeReturned = handle.revoke();
        assertThat(revokeReturned).isTrue();
        releaseAck.countDown();
        threadA.join(3000);

        assertThat(ackErr.get()).isNull();
        assertThat(callbacks).containsExactly("ack");
    }

    @Test
    void shouldReportOnlyRevokedWhenRevokeRacesWithFailingInFlightAck() throws Exception {
        Message msg = mock(Message.class);
        CountDownLatch enteredAck = new CountDownLatch(1);
        CountDownLatch releaseAck = new CountDownLatch(1);
        org.mockito.Mockito.doAnswer(inv -> {
            enteredAck.countDown();
            releaseAck.await(3, TimeUnit.SECONDS);
            throw new IllegalStateException("ack network failure");
        }).when(msg).ack();

        List<String> callbacks = new CopyOnWriteArrayList<>();
        DefaultJetStreamAcknowledgment handle = new DefaultJetStreamAcknowledgment(msg, () -> false, callbacks::add);

        AtomicReference<Throwable> ackErr = new AtomicReference<>();
        Thread threadA = Thread.ofVirtual().start(() -> {
            try {
                handle.ack();
            } catch (Throwable ex) {
                ackErr.set(ex);
            }
        });
        assertThat(enteredAck.await(2, TimeUnit.SECONDS)).isTrue();

        boolean revokeReturned = handle.revoke();
        assertThat(revokeReturned).isTrue();
        releaseAck.countDown();
        threadA.join(3000);

        assertThat(ackErr.get()).isInstanceOf(IllegalStateException.class);
        assertThat(callbacks).containsExactly("revoked");
    }

    private static JetStreamListenerContainer buildContainer(
            String id,
            AckMode ackMode,
            Object target,
            String methodName,
            Queue<Message> queue,
            JetStreamFailureHandler failureHandler,
            Duration maxDuration,
            ScheduledExecutorService timer,
            NatsMetricsRecorder recorder) throws Exception {
        return buildContainer(id, ackMode, target, methodName, queue, failureHandler, maxDuration,
                timer, recorder, Duration.ofSeconds(2), CODEC);
    }

    private static JetStreamListenerContainer buildContainer(
            String id,
            AckMode ackMode,
            Object target,
            String methodName,
            Queue<Message> queue,
            JetStreamFailureHandler failureHandler,
            Duration maxDuration,
            ScheduledExecutorService timer,
            NatsMetricsRecorder recorder,
            Duration stopTimeout) throws Exception {
        return buildContainer(id, ackMode, target, methodName, queue, failureHandler, maxDuration,
                timer, recorder, stopTimeout, CODEC);
    }

    private static JetStreamListenerContainer buildContainer(
            String id,
            AckMode ackMode,
            Object target,
            String methodName,
            Queue<Message> queue,
            JetStreamFailureHandler failureHandler,
            Duration maxDuration,
            ScheduledExecutorService timer,
            NatsMetricsRecorder recorder,
            Duration stopTimeout,
            NatsMessageCodec codec) throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        JetStreamResourceManager resourceManager = mock(JetStreamResourceManager.class);
        ConsumerConfiguration cfg = ConsumerConfiguration.builder()
                .durable("d1")
                .ackPolicy(AckPolicy.Explicit)
                .filterSubject("orders.>")
                .ackWait(Duration.ofSeconds(10))
                .maxDeliver(3)
                .build();
        StreamInfo streamInfo = mock(StreamInfo.class);
        when(streamInfo.getConfiguration()).thenReturn(
                StreamConfiguration.builder().name("ORDERS").subjects("orders.>").build());
        ConsumerInfo consumerInfo = mock(ConsumerInfo.class);
        when(consumerInfo.getConsumerConfiguration()).thenReturn(cfg);
        JetStreamBinding binding = new JetStreamBinding("ORDERS", "d1", "orders.>", streamInfo, consumerInfo, false, false);
        JetStreamResourceSpec spec = new JetStreamResourceSpec(id, "orders.>", "ORDERS", "d1", null, null, StartPolicy.ALL);

        ListenerInvocationMode mode = ackMode == AckMode.MANUAL
                ? ListenerInvocationMode.JETSTREAM_MANUAL
                : ListenerInvocationMode.JETSTREAM_AUTO;
        Method method = findMethod(target.getClass(), methodName);
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, method, target.getClass(), mode, codec, s -> s);
        PullFetchSource source = new PullFetchSource() {
            @Override
            public PullBatch openFetch(String stream, String durable, int maxMessages, Duration expiresIn) {
                return new PullBatch() {
                    @Override
                    public Message nextMessage() throws InterruptedException {
                        Message next = queue.poll();
                        if (next == null) {
                            Thread.sleep(20);
                        }
                        return next;
                    }

                    @Override
                    public void stop() {
                    }

                    @Override
                    public void close() {
                    }
                };
            }

            @Override
            public void invalidate() {
            }
        };
        DefaultJetStreamFailureHandler fallback = new DefaultJetStreamFailureHandler(
                Duration.ofMillis(50), 2.0, Duration.ofSeconds(1));
        return new JetStreamListenerContainer(
                id, spec, binding, ackMode, true, 1, 2, true, maxDuration,
                stopTimeout, conn, resourceManager, source, invoker,
                failureHandler, fallback, timer, recorder);
    }

    private static Method findMethod(Class<?> type, String name) {
        for (Method m : type.getDeclaredMethods()) {
            if (m.getName().equals(name)) {
                return m;
            }
        }
        throw new IllegalArgumentException("Method not found: " + name);
    }

    private static Message mockJsMessage(String subject, String payload, long streamSeq, long deliveredCount) {
        Message msg = mock(Message.class);
        NatsJetStreamMetaData meta = mock(NatsJetStreamMetaData.class);
        when(meta.streamSequence()).thenReturn(streamSeq);
        when(meta.deliveredCount()).thenReturn(deliveredCount);
        when(msg.getSubject()).thenReturn(subject);
        when(msg.getData()).thenReturn(payload.getBytes(StandardCharsets.UTF_8));
        when(msg.hasHeaders()).thenReturn(false);
        when(msg.getHeaders()).thenReturn(new Headers());
        when(msg.isJetStream()).thenReturn(true);
        when(msg.metaData()).thenReturn(meta);
        return msg;
    }

    private static long timerCount(MeterRegistry registry, String name, String... tags) {
        Timer timer = registry.find(name).tags(tags).timer();
        return timer == null ? 0L : timer.count();
    }

    private static double counterVal(MeterRegistry registry, String name, String... tags) {
        Counter counter = registry.find(name).tags(tags).counter();
        return counter == null ? 0.0 : counter.count();
    }

    private static void waitUntil(java.util.function.BooleanSupplier condition, long timeoutMs)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(15);
        }
    }

    static class AutoTarget {
        private final CountDownLatch processed;

        AutoTarget(CountDownLatch processed) {
            this.processed = processed;
        }

        void onMessage(String payload) {
            processed.countDown();
            if (!"ok".equals(payload)) {
                throw new IllegalStateException("fail:" + payload);
            }
        }
    }

    static class SlowAutoTarget {
        private final CountDownLatch entered;
        private final CountDownLatch release;

        SlowAutoTarget(CountDownLatch entered, CountDownLatch release) {
            this.entered = entered;
            this.release = release;
        }

        void onMessage(String payload) {
            entered.countDown();
            try {
                release.await(3, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                // expected on max-duration revoke
            }
        }
    }

    static class ManualTarget {
        private final CountDownLatch handled;

        ManualTarget(CountDownLatch handled) {
            this.handled = handled;
        }

        void onMessage(String payload, JetStreamAcknowledgment ack) {
            switch (payload) {
                case "ack" -> ack.ack();
                case "nak" -> ack.nak();
                case "delay" -> ack.nakWithDelay(Duration.ofMillis(50));
                case "term" -> ack.term();
                case "forget" -> {
                    // intentionally left unacknowledged
                }
                default -> throw new IllegalArgumentException("unexpected: " + payload);
            }
            handled.countDown();
        }
    }

    static class BlockingManualTarget {
        private final CountDownLatch entered;
        private final CountDownLatch release;

        BlockingManualTarget(CountDownLatch entered, CountDownLatch release) {
            this.entered = entered;
            this.release = release;
        }

        void onMessage(String payload, JetStreamAcknowledgment ack) {
            entered.countDown();
            try {
                release.await(3, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                // expected on shutdown expire
            }
        }
    }

    static class BlockingManualNoHandleTarget {
        private final CountDownLatch entered;
        private final CountDownLatch release;

        BlockingManualNoHandleTarget(CountDownLatch entered, CountDownLatch release) {
            this.entered = entered;
            this.release = release;
        }

        void onMessage(String payload, Message message) {
            entered.countDown();
            try {
                release.await(3, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                // expected on shutdown expire
            }
        }
    }
}
