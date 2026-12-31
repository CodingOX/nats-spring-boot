// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.observability;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.codingox.nats.annotation.JetStreamListener;
import io.github.codingox.nats.annotation.NatsListener;
import io.github.codingox.nats.annotation.NatsResponder;
import io.github.codingox.nats.autoconfigure.JetStreamAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsCodecAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsHealthIndicatorAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsMetricsAutoConfiguration;
import io.github.codingox.nats.core.NatsTemplate;
import io.github.codingox.nats.exception.NatsRemoteException;
import io.github.codingox.nats.jetstream.JetStreamTemplate;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.nats.client.Connection;
import io.nats.client.JetStreamManagement;
import io.nats.client.api.StreamConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 面向真实 NATS 2.12 JetStream ({@code -js}) 容器的可观测性端到端集成测试。
 */
@Testcontainers
class NatsObservabilityIntegrationTest {

    @Container
    static final GenericContainer<?> NATS = new GenericContainer<>(
            System.getProperty("nats.test.image", "nats:2.12-alpine"))
            .withCommand("-js")
            .withExposedPorts(4222)
            .waitingFor(Wait.forLogMessage(".*Server is ready.*", 1));

    private static String serverUrl() {
        return "nats://" + NATS.getHost() + ":" + NATS.getMappedPort(4222);
    }

    @Test
    void shouldReportUpWithRealServerInfoAndDownAfterClose() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        NatsCodecAutoConfiguration.class,
                        NatsMetricsAutoConfiguration.class,
                        NatsAutoConfiguration.class,
                        JetStreamAutoConfiguration.class,
                        NatsHealthIndicatorAutoConfiguration.class))
                .withPropertyValues(
                        "spring.application.name=obs-health-it",
                        "nats.servers[0]=" + serverUrl())
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsHealthIndicator indicator = context.getBean("natsHealthIndicator", NatsHealthIndicator.class);
                    Health up = indicator.health();
                    assertThat(up.getStatus()).isEqualTo(Status.UP);
                    assertThat(up.getDetails()).containsEntry("status", "CONNECTED");
                    assertThat(String.valueOf(up.getDetails().get("connectedUrl")))
                            .startsWith("nats://")
                            .doesNotContain("@");

                    @SuppressWarnings("unchecked")
                    java.util.Map<String, Object> serverInfo =
                            (java.util.Map<String, Object>) up.getDetails().get("serverInfo");
                    assertThat(serverInfo)
                            .containsEntry("jetStreamAvailable", true)
                            .containsKeys("version", "serverId");

                    Connection connection = context.getBean(Connection.class);
                    connection.close();

                    Health down = indicator.health();
                    assertThat(down.getStatus()).isEqualTo(Status.DOWN);
                    assertThat(down.getDetails()).containsEntry("status", "CLOSED");
                });
    }

    @Test
    void shouldRecordEndToEndCoreAndJetStreamMetricsWithoutSubjectTag() {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String streamName = "OBS_" + suffix.toUpperCase();
        String jsSubject = "obs." + suffix + ".orders";
        String coreEventSubject = "obs." + suffix + ".events";
        String coreRpcSubject = "obs." + suffix + ".rpc";

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        NatsCodecAutoConfiguration.class,
                        NatsMetricsAutoConfiguration.class,
                        NatsAutoConfiguration.class,
                        JetStreamAutoConfiguration.class,
                        NatsHealthIndicatorAutoConfiguration.class))
                .withPropertyValues(
                        "spring.application.name=obs-e2e-it",
                        "nats.servers[0]=" + serverUrl(),
                        "nats.jetstream.stream-provisioning=CREATE_IF_ABSENT",
                        "nats.jetstream.streams[0].name=" + streamName,
                        "nats.jetstream.streams[0].subjects[0]=" + jsSubject,
                        "nats.jetstream.consumer.retry.initial-delay=50ms",
                        "nats.jetstream.consumer.retry.max-delay=200ms",
                        "obs.js.subject=" + jsSubject,
                        "obs.js.stream=" + streamName,
                        "obs.js.durable=obs-durable-" + suffix,
                        "obs.core.event-subject=" + coreEventSubject,
                        "obs.core.rpc-subject=" + coreRpcSubject)
                .withUserConfiguration(E2eConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    SimpleMeterRegistry registry = context.getBean(SimpleMeterRegistry.class);
                    NatsTemplate natsTemplate = context.getBean(NatsTemplate.class);
                    JetStreamTemplate jsTemplate = context.getBean(JetStreamTemplate.class);
                    E2eListeners listeners = context.getBean(E2eListeners.class);

                    // Ensure stream exists before publishing (CREATE_IF_ABSENT is also active for listener)
                    natsTemplate.publish(coreEventSubject, "hello-core");
                    assertThat(listeners.coreEventLatch.await(5, TimeUnit.SECONDS)).isTrue();

                    String reply = natsTemplate.request(coreRpcSubject, "ok", String.class);
                    assertThat(reply).isEqualTo("reply:ok");

                    assertThatThrownBy(() -> natsTemplate.request(coreRpcSubject, "fail", String.class))
                            .isInstanceOf(NatsRemoteException.class);

                    jsTemplate.publish(jsSubject, "order-1");
                    assertThat(listeners.jsSuccessLatch.await(10, TimeUnit.SECONDS)).isTrue();
                    assertThat(listeners.jsAttempts.get()).isGreaterThanOrEqualTo(2);

                    waitUntil(() -> counterVal(registry, "nats.jetstream.ack", "action", "ack") >= 1.0, 3000);

                    assertThat(timerCount(registry, "nats.core.publish", "outcome", "success")).isGreaterThanOrEqualTo(1);
                    assertThat(timerCount(registry, "nats.core.request", "outcome", "success")).isGreaterThanOrEqualTo(1);
                    assertThat(timerCount(registry, "nats.core.request", "outcome", "remote_error")).isGreaterThanOrEqualTo(1);
                    assertThat(timerCount(registry, "nats.core.consume", "mode", "listener", "outcome", "success"))
                            .isGreaterThanOrEqualTo(1);
                    assertThat(timerCount(registry, "nats.core.consume", "mode", "responder", "outcome", "success"))
                            .isGreaterThanOrEqualTo(1);
                    assertThat(timerCount(registry, "nats.core.consume", "mode", "responder", "outcome", "error"))
                            .isGreaterThanOrEqualTo(1);
                    assertThat(timerCount(registry, "nats.jetstream.publish", "outcome", "success"))
                            .isGreaterThanOrEqualTo(1);
                    assertThat(timerCount(registry, "nats.jetstream.consume", "ack_mode", "auto", "outcome", "error"))
                            .isGreaterThanOrEqualTo(1);
                    assertThat(timerCount(registry, "nats.jetstream.consume", "ack_mode", "auto", "outcome", "success"))
                            .isGreaterThanOrEqualTo(1);
                    assertThat(counterVal(registry, "nats.jetstream.retry")).isGreaterThanOrEqualTo(1.0);
                    assertThat(counterVal(registry, "nats.jetstream.ack", "action", "nak_delay")).isGreaterThanOrEqualTo(1.0);
                    assertThat(counterVal(registry, "nats.jetstream.ack", "action", "ack")).isGreaterThanOrEqualTo(1.0);

                    for (Meter meter : registry.getMeters()) {
                        for (Tag tag : meter.getId().getTags()) {
                            assertThat(tag.getKey()).isNotEqualTo("subject");
                            assertThat(tag.getValue()).doesNotContain(jsSubject).doesNotContain(coreEventSubject).doesNotContain(coreRpcSubject);
                        }
                    }
                });
    }

    @Test
    void shouldWorkWithoutMicrometerAndActuatorOnClasspath() {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String streamName = "NOOPT_" + suffix.toUpperCase();
        String jsSubject = "noopt." + suffix + ".msg";

        new ApplicationContextRunner()
                .withClassLoader(new FilteredClassLoader("io.micrometer", "org.springframework.boot.actuate"))
                .withConfiguration(AutoConfigurations.of(
                        NatsCodecAutoConfiguration.class,
                        NatsMetricsAutoConfiguration.class,
                        NatsAutoConfiguration.class,
                        JetStreamAutoConfiguration.class,
                        NatsHealthIndicatorAutoConfiguration.class))
                .withPropertyValues(
                        "spring.application.name=obs-noopt-it",
                        "nats.servers[0]=" + serverUrl())
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean("natsHealthIndicator");
                    assertThat(context).doesNotHaveBean(NatsMetricsRecorder.class);

                    NatsTemplate natsTemplate = context.getBean(NatsTemplate.class);
                    natsTemplate.publish("noopt." + suffix + ".core", "ping");

                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                    jsm.addStream(StreamConfiguration.builder().name(streamName).subjects(jsSubject).build());
                    JetStreamTemplate jsTemplate = context.getBean(JetStreamTemplate.class);
                    assertThat(jsTemplate.publish(jsSubject, "hello").getStream()).isEqualTo(streamName);
                });
    }

    private static long timerCount(SimpleMeterRegistry registry, String name, String... tags) {
        Timer timer = registry.find(name).tags(tags).timer();
        return timer == null ? 0L : timer.count();
    }

    private static double counterVal(SimpleMeterRegistry registry, String name, String... tags) {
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
            Thread.sleep(20);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class E2eConfig {
        @Bean
        SimpleMeterRegistry simpleMeterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        E2eListeners e2eListeners() {
            return new E2eListeners();
        }
    }

    static class E2eListeners {
        final CountDownLatch coreEventLatch = new CountDownLatch(1);
        final CountDownLatch jsSuccessLatch = new CountDownLatch(1);
        final AtomicInteger jsAttempts = new AtomicInteger(0);

        @NatsListener(id = "e2eCoreListener", subject = "${obs.core.event-subject}")
        void onCoreEvent(String payload) {
            coreEventLatch.countDown();
        }

        @NatsResponder(id = "e2eCoreResponder", subject = "${obs.core.rpc-subject}")
        String onCoreRpc(String payload) {
            if ("fail".equals(payload)) {
                throw new IllegalStateException("rpc boom");
            }
            return "reply:" + payload;
        }

        @JetStreamListener(
                id = "e2eJsListener",
                subject = "${obs.js.subject}",
                stream = "${obs.js.stream}",
                durable = "${obs.js.durable}")
        void onJsOrder(String payload) {
            int attempt = jsAttempts.incrementAndGet();
            if (attempt == 1) {
                throw new IllegalStateException("transient failure on first delivery");
            }
            jsSuccessLatch.countDown();
        }
    }
}
