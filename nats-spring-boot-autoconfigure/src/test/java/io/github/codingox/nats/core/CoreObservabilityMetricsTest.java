// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.github.codingox.nats.annotation.NatsListener;
import io.github.codingox.nats.annotation.NatsResponder;
import io.github.codingox.nats.autoconfigure.NatsAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsCodecAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsMetricsAutoConfiguration;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.NatsConnectionException;
import io.github.codingox.nats.exception.NatsNoRespondersException;
import io.github.codingox.nats.exception.NatsRemoteException;
import io.github.codingox.nats.exception.NatsRequestTimeoutException;
import io.github.codingox.nats.observability.MicrometerNatsMetricsRecorder;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.nats.client.Connection;
import io.nats.client.Dispatcher;
import io.nats.client.Message;
import io.nats.client.MessageHandler;
import io.nats.client.impl.Headers;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.ResolvableType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Core NATS 发布、请求与监听/响应容器可观测性埋点测试。
 */
class CoreObservabilityMetricsTest {

    private static final NatsMessageCodec UTF8_CODEC = new NatsMessageCodec() {
        @Override
        public byte[] encode(Object payload) {
            return payload == null ? new byte[0] : String.valueOf(payload).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Object decode(byte[] data, ResolvableType targetType) {
            if (targetType.resolve() == String.class) {
                return new String(data, StandardCharsets.UTF_8);
            }
            return new String(data, StandardCharsets.UTF_8);
        }
    };

    @Test
    void shouldRecordCorePublishSuccessAndError() {
        Connection connection = mock(Connection.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);
        DefaultNatsTemplate template = new DefaultNatsTemplate(
                connection, UTF8_CODEC, Duration.ofSeconds(1), recorder);

        template.publish("orders.created", "ok");

        doThrow(new IllegalStateException("closed")).when(connection).publish(anyString(), any(byte[].class));
        assertThatThrownBy(() -> template.publish("orders.created", "boom"))
                .isInstanceOf(NatsConnectionException.class);

        Timer success = registry.find("nats.core.publish").tag("outcome", "success").timer();
        Timer error = registry.find("nats.core.publish").tag("outcome", "error").timer();
        assertThat(success).isNotNull();
        assertThat(success.count()).isEqualTo(1);
        assertThat(error).isNotNull();
        assertThat(error.count()).isEqualTo(1);
    }

    @Test
    void shouldRecordCoreRequestOutcomesExactlyOnce() {
        Connection connection = mock(Connection.class);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NatsMetricsRecorder recorder = new MicrometerNatsMetricsRecorder(registry);
        DefaultNatsTemplate template = new DefaultNatsTemplate(
                connection, UTF8_CODEC, Duration.ofMillis(200), recorder);

        // 1. success
        Message okMsg = mock(Message.class);
        when(okMsg.getData()).thenReturn("pong".getBytes(StandardCharsets.UTF_8));
        when(okMsg.hasHeaders()).thenReturn(false);
        when(okMsg.isStatusMessage()).thenReturn(false);
        when(connection.requestWithTimeout(anyString(), any(), any(byte[].class), any()))
                .thenReturn(CompletableFuture.completedFuture(okMsg));
        assertThat(template.request("svc.ping", "ping", String.class)).isEqualTo("pong");

        // 2. remote_error
        Headers errHeaders = new Headers();
        errHeaders.put(ResponderError.HEADER_ERROR_CODE, "BAD_INPUT");
        Message errMsg = mock(Message.class);
        when(errMsg.getData()).thenReturn("bad".getBytes(StandardCharsets.UTF_8));
        when(errMsg.hasHeaders()).thenReturn(true);
        when(errMsg.getHeaders()).thenReturn(errHeaders);
        when(connection.requestWithTimeout(anyString(), any(), any(byte[].class), any()))
                .thenReturn(CompletableFuture.completedFuture(errMsg));
        assertThatThrownBy(() -> template.request("svc.err", "x", String.class))
                .isInstanceOf(NatsRemoteException.class);

        // 3. no_responders
        CompletableFuture<Message> cancelledByJnats = new CompletableFuture<>();
        cancelledByJnats.cancel(true);
        when(connection.requestWithTimeout(anyString(), any(), any(byte[].class), any()))
                .thenReturn(cancelledByJnats);
        assertThatThrownBy(() -> template.request("svc.missing", "x", String.class))
                .isInstanceOf(NatsNoRespondersException.class);

        // 4. timeout
        when(connection.requestWithTimeout(anyString(), any(), any(byte[].class), any()))
                .thenReturn(new CompletableFuture<>());
        assertThatThrownBy(() -> template.request("svc.slow", "x", String.class,
                RequestOptions.builder().timeout(Duration.ofMillis(40)).build()))
                .isInstanceOf(NatsRequestTimeoutException.class);

        // 5. cancelled by caller
        when(connection.requestWithTimeout(anyString(), any(), any(byte[].class), any()))
                .thenReturn(new CompletableFuture<>());
        CompletableFuture<String> asyncFuture = template.requestAsync("svc.cancel", "x", String.class,
                RequestOptions.builder().timeout(Duration.ofSeconds(5)).build());
        assertThat(asyncFuture.cancel(false)).isTrue();

        // 6. sync send error (IllegalStateException)
        when(connection.requestWithTimeout(anyString(), any(), any(byte[].class), any()))
                .thenThrow(new IllegalStateException("conn closed"));
        assertThatThrownBy(() -> template.request("svc.closed", "x", String.class))
                .isInstanceOf(NatsConnectionException.class);

        assertThat(timerCount(registry, "nats.core.request", "outcome", "success")).isEqualTo(1);
        assertThat(timerCount(registry, "nats.core.request", "outcome", "remote_error")).isEqualTo(1);
        assertThat(timerCount(registry, "nats.core.request", "outcome", "no_responders")).isEqualTo(1);
        assertThat(timerCount(registry, "nats.core.request", "outcome", "timeout")).isEqualTo(1);
        assertThat(timerCount(registry, "nats.core.request", "outcome", "cancelled")).isEqualTo(1);
        assertThat(timerCount(registry, "nats.core.request", "outcome", "error")).isEqualTo(1);
    }

    @Test
    void shouldRecordCoreListenerAndResponderMetricsAndPreventSubjectCardinalityExplosion() throws Exception {
        Connection connection = mock(Connection.class);
        when(connection.getStatus()).thenReturn(Connection.Status.CONNECTED);
        Map<String, MessageHandler> handlersBySubject = new ConcurrentHashMap<>();
        when(connection.createDispatcher(any(MessageHandler.class))).thenAnswer(inv -> {
            MessageHandler handler = inv.getArgument(0);
            Dispatcher dispatcher = mock(Dispatcher.class);
            when(dispatcher.subscribe(anyString())).thenAnswer(subInv -> {
                handlersBySubject.put(subInv.getArgument(0), handler);
                return dispatcher;
            });
            when(dispatcher.subscribe(anyString(), anyString())).thenAnswer(subInv -> {
                handlersBySubject.put(subInv.getArgument(0), handler);
                return dispatcher;
            });
            return dispatcher;
        });

        ApplicationContextRunner runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        NatsCodecAutoConfiguration.class,
                        NatsMetricsAutoConfiguration.class,
                        NatsAutoConfiguration.class))
                .withPropertyValues(
                        "spring.application.name=core-metrics-test",
                        "nats.core.default-concurrency=1",
                        "nats.core.max-pending-tasks=1",
                        "nats.core.async-timeout=60ms")
                .withUserConfiguration(CoreTestConfig.class)
                .withBean(Connection.class, () -> connection);

        AtomicReference<SimpleMeterRegistry> registryRef = new AtomicReference<>();
        runner.run(context -> {
            assertThat(context).hasNotFailed();
            SimpleMeterRegistry registry = context.getBean(SimpleMeterRegistry.class);
            registryRef.set(registry);
            NatsTemplate template = context.getBean(NatsTemplate.class);
            CoreBeans beans = context.getBean(CoreBeans.class);

            assertThat(handlersBySubject).hasSize(3);
            MessageHandler listenerHandler = handlersBySubject.get("dyn.*.*");
            MessageHandler asyncTimeoutHandler = handlersBySubject.get("svc.timeout");
            MessageHandler responderHandler = handlersBySubject.get("svc.calc");

            // 1. listener success & business exception & 30 dynamic subjects (sequential to avoid filling queue of 1)
            for (int i = 0; i < 30; i++) {
                String dynamicSubject = "dyn.orders." + i;
                template.publish(dynamicSubject, "ok");
                int expectedCount = i + 1;
                listenerHandler.onMessage(fakeMessage(dynamicSubject, "ok", null));
                waitUntil(() -> timerCount(registry, "nats.core.consume",
                        "listener", "orderListener", "mode", "listener", "outcome", "success") >= expectedCount, 2000);
            }
            listenerHandler.onMessage(fakeMessage("dyn.orders.fail", "fail", null));
            waitUntil(() -> timerCount(registry, "nats.core.consume",
                    "listener", "orderListener", "mode", "listener", "outcome", "error") == 1, 2000);

            // 2. responder success
            responderHandler.onMessage(fakeMessage("svc.calc", "ok", "_INBOX.1"));
            assertThat(beans.responderDone.await(3, TimeUnit.SECONDS)).isTrue();

            // 3. async responder timeout
            asyncTimeoutHandler.onMessage(fakeMessage("svc.timeout", "slow", "_INBOX.2"));
            waitUntil(() -> timerCount(registry, "nats.core.consume",
                    "listener", "asyncTimeoutResponder", "mode", "responder", "outcome", "timeout") == 1, 3000);

            // 4. overload (concurrency=1, maxPendingTasks=1)
            beans.blockLatch = new CountDownLatch(1);
            beans.enteredBlocked = new CountDownLatch(1);
            listenerHandler.onMessage(fakeMessage("dyn.overload.1", "block", null));
            assertThat(beans.enteredBlocked.await(2, TimeUnit.SECONDS)).isTrue();
            listenerHandler.onMessage(fakeMessage("dyn.overload.2", "ok", null)); // fills queue (1)
            listenerHandler.onMessage(fakeMessage("dyn.overload.3", "ok", null)); // dropped -> overload
            beans.blockLatch.countDown();

            waitUntil(() -> timerCount(registry, "nats.core.consume",
                    "listener", "orderListener", "mode", "listener", "outcome", "success") >= 31, 3000);
            waitUntil(() -> timerCount(registry, "nats.core.consume",
                    "listener", "orderListener", "mode", "listener", "outcome", "error") == 1, 3000);
            waitUntil(() -> timerCount(registry, "nats.core.consume",
                    "listener", "calcResponder", "mode", "responder", "outcome", "success") == 1, 3000);

            Counter overload = registry.find("nats.core.overload")
                    .tags("listener", "orderListener", "mode", "listener")
                    .counter();
            assertThat(overload).isNotNull();
            assertThat(overload.count()).isEqualTo(1.0);

            // Check ZERO subject tags & ZERO dynamic subject tag values
            int meterCountAfter30 = registry.getMeters().size();
            assertThat(meterCountAfter30).isLessThanOrEqualTo(10);
            for (Meter meter : registry.getMeters()) {
                for (Tag tag : meter.getId().getTags()) {
                    assertThat(tag.getKey()).isNotEqualTo("subject");
                    assertThat(tag.getValue()).doesNotContain("dyn.orders.");
                }
            }
        });
    }

    private static Message fakeMessage(String subject, String body, String replyTo) {
        Message msg = mock(Message.class);
        when(msg.getSubject()).thenReturn(subject);
        when(msg.getData()).thenReturn(body.getBytes(StandardCharsets.UTF_8));
        when(msg.getReplyTo()).thenReturn(replyTo);
        when(msg.hasHeaders()).thenReturn(false);
        return msg;
    }

    private static long timerCount(MeterRegistry registry, String name, String... tags) {
        Timer timer = registry.find(name).tags(tags).timer();
        return timer == null ? 0L : timer.count();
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

    @Configuration(proxyBeanMethods = false)
    static class CoreTestConfig {
        @Bean
        SimpleMeterRegistry simpleMeterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        CoreBeans coreBeans() {
            return new CoreBeans();
        }
    }

    static class CoreBeans {
        final CountDownLatch listenerDone = new CountDownLatch(31);
        final CountDownLatch responderDone = new CountDownLatch(1);
        volatile CountDownLatch blockLatch = new CountDownLatch(0);
        volatile CountDownLatch enteredBlocked = new CountDownLatch(1);

        @NatsListener(id = "orderListener", subject = "dyn.*.*")
        void onOrder(String payload) throws InterruptedException {
            if ("block".equals(payload)) {
                enteredBlocked.countDown();
                blockLatch.await(3, TimeUnit.SECONDS);
                return;
            }
            listenerDone.countDown();
            if ("fail".equals(payload)) {
                throw new IllegalStateException("listener boom");
            }
        }

        @NatsResponder(id = "calcResponder", subject = "svc.calc")
        String calc(String payload) {
            responderDone.countDown();
            return "echo:" + payload;
        }

        @NatsResponder(id = "asyncTimeoutResponder", subject = "svc.timeout")
        CompletableFuture<String> asyncTimeout(String payload) {
            return new CompletableFuture<>();
        }
    }
}
