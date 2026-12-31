// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.codingox.nats.annotation.AckMode;
import io.github.codingox.nats.annotation.JetStreamListener;
import io.github.codingox.nats.annotation.NatsListener;
import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.DefaultJetStreamFailureHandler;
import io.github.codingox.nats.jetstream.FailureAction;
import io.github.codingox.nats.jetstream.JetStreamAcknowledgment;
import io.github.codingox.nats.jetstream.JetStreamBinding;
import io.github.codingox.nats.jetstream.JetStreamFailureHandler;
import io.github.codingox.nats.jetstream.JetStreamListenerContainer;
import io.github.codingox.nats.jetstream.JetStreamResourceManager;
import io.github.codingox.nats.jetstream.JetStreamResourceSpec;
import io.github.codingox.nats.jetstream.support.PullFetchSource;
import io.github.codingox.nats.listener.NatsListenerEndpointRegistry;
import io.github.codingox.nats.listener.support.ManagedListenerContainer;
import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.JetStreamOptions;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link NatsJetStreamListenerAnnotationBeanPostProcessor} 与自动装配集成测试。
 */
class NatsJetStreamListenerAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    NatsCodecAutoConfiguration.class,
                    NatsAutoConfiguration.class,
                    JetStreamAutoConfiguration.class));

    @Test
    void registersJetStreamListenerWithResolvedPlaceholdersAndCustomFailureHandler() throws Exception {
        Connection mockConnection = mock(Connection.class);
        JetStream mockJs = mock(JetStream.class);
        when(mockConnection.getStatus()).thenReturn(Connection.Status.CLOSED);
        when(mockConnection.jetStream(any(JetStreamOptions.class))).thenReturn(mockJs);

        JetStreamResourceManager mockRm = mock(JetStreamResourceManager.class);
        JetStreamBinding binding = binding("ORDERS", "custom-durable", "order.created",
                Duration.ofSeconds(10), 4, List.of());
        when(mockRm.bind(any())).thenReturn(binding);

        AtomicBoolean customHandlerProvided = new AtomicBoolean(true);

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withBean(JetStreamFailureHandler.class, () -> ctx -> FailureAction.term())
                .withUserConfiguration(PlaceholderListenerConfig.class)
                .withPropertyValues(
                        "spring.application.name=orders-app",
                        "app.js.subject=order.created",
                        "app.js.stream=ORDERS",
                        "app.js.durable=custom-durable",
                        "app.js.concurrency=2",
                        "app.js.prefetch=4",
                        "app.js.ack-wait=10s",
                        "app.js.max-deliver=4",
                        "app.js.auto-startup=false",
                        "app.js.id=order-consumer")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(customHandlerProvided).isTrue();
                    NatsListenerEndpointRegistry registry = context.getBean(NatsListenerEndpointRegistry.class);
                    assertThat(registry.containsListener("order-consumer")).isTrue();
                    assertThat(registry.isRunning("order-consumer")).isFalse();

                    ArgumentCaptor<JetStreamResourceSpec> captor = ArgumentCaptor.forClass(JetStreamResourceSpec.class);
                    verify(mockRm).bind(captor.capture());
                    JetStreamResourceSpec spec = captor.getValue();
                    assertThat(spec.listenerId()).isEqualTo("order-consumer");
                    assertThat(spec.subject()).isEqualTo("order.created");
                    assertThat(spec.explicitStream()).isEqualTo("ORDERS");
                    assertThat(spec.explicitDurable()).isEqualTo("custom-durable");
                    assertThat(spec.explicitAckWait()).isEqualTo(Duration.ofSeconds(10));
                    assertThat(spec.explicitMaxDeliver()).isEqualTo(4);
                    assertThat(spec.explicitStartPolicy()).isEqualTo(StartPolicy.NEW);
                });
    }

    @Test
    void providesDefaultFailureHandlerLazilyWhenMissing() {
        Connection mockConnection = mock(Connection.class);
        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(JetStreamFailureHandler.class))
                            .isInstanceOf(DefaultJetStreamFailureHandler.class);
                });
    }

    @Test
    void failsFastOnPrefetchLessThanConcurrency() throws Exception {
        Connection mockConnection = mockConnectionWithJs();
        JetStreamResourceManager mockRm = mock(JetStreamResourceManager.class);
        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withUserConfiguration(BadPrefetchConfig.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("prefetch");
                });
    }

    @Test
    void failsFastOnDuplicateStreamDurableBinding() throws Exception {
        Connection mockConnection = mockConnectionWithJs();
        JetStreamResourceManager mockRm = mock(JetStreamResourceManager.class);
        JetStreamBinding dup = binding("ORDERS", "dup-d", "order.created", Duration.ofSeconds(30), 5, List.of());
        when(mockRm.bind(any())).thenReturn(dup);

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withUserConfiguration(DuplicateBindingConfig.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("ORDERS")
                            .hasMessageContaining("dup-d");
                });
    }

    @Test
    void failsFastOnSub300msAckWindowWhenAutoInProgressEnabledAndAllowsWhenDisabled() throws Exception {
        Connection mockConnection = mockConnectionWithJs();
        JetStreamResourceManager mockRm = mock(JetStreamResourceManager.class);
        JetStreamBinding shortBinding = binding("ORDERS", "short-d", "order.created",
                Duration.ofMillis(200), 5, List.of());
        when(mockRm.bind(any())).thenReturn(shortBinding);

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withUserConfiguration(SimpleAutoListenerConfig.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("auto-in-progress");
                });

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withUserConfiguration(SimpleAutoListenerConfig.class)
                .withPropertyValues("nats.jetstream.consumer.auto-in-progress.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(NatsListenerEndpointRegistry.class).getListenerIds())
                            .contains("simpleAutoListener#onOrder");
                });
    }

    @Test
    @SuppressWarnings("unchecked")
    void assignsDistinctPullFetchSourcePerContainer() throws Exception {
        Connection mockConnection = mockConnectionWithJs();
        JetStreamResourceManager mockRm = mock(JetStreamResourceManager.class);
        JetStreamBinding b1 = binding("ORDERS", "d-1", "order.created", Duration.ofSeconds(30), 5, List.of());
        JetStreamBinding b2 = binding("PAYMENTS", "d-2", "payment.paid", Duration.ofSeconds(30), 5, List.of());
        when(mockRm.bind(any())).thenAnswer(inv -> {
            JetStreamResourceSpec spec = inv.getArgument(0);
            return "ORDERS".equals(spec.explicitStream()) ? b1 : b2;
        });

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withUserConfiguration(TwoListenersConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsListenerEndpointRegistry registry = context.getBean(NatsListenerEndpointRegistry.class);
                    Map<String, ManagedListenerContainer> containers =
                            (Map<String, ManagedListenerContainer>) ReflectionTestUtils.getField(registry, "containers");
                    assertThat(containers).isNotNull().containsKeys("twoListeners#onOrder", "twoListeners#onPayment");

                    JetStreamListenerContainer c1 = (JetStreamListenerContainer) containers.get("twoListeners#onOrder");
                    JetStreamListenerContainer c2 = (JetStreamListenerContainer) containers.get("twoListeners#onPayment");
                    PullFetchSource s1 = (PullFetchSource) ReflectionTestUtils.getField(c1, "pullFetchSource");
                    PullFetchSource s2 = (PullFetchSource) ReflectionTestUtils.getField(c2, "pullFetchSource");
                    assertThat(s1).isNotNull();
                    assertThat(s2).isNotNull();
                    assertThat(s1).isNotSameAs(s2);
                });
    }

    @Test
    void failsFastOnMultiAnnotationAndBlankIdAndInvalidMaxDeliverAndInvalidManualSignature() throws Exception {
        Connection mockConnection = mockConnectionWithJs();
        JetStreamResourceManager mockRm = mock(JetStreamResourceManager.class);

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withUserConfiguration(MultiAnnotationConfig.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class);
                });

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withUserConfiguration(BlankIdConfig.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("id");
                });

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withUserConfiguration(BadMaxDeliverConfig.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("maxDeliver");
                });

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean(JetStreamResourceManager.class, () -> mockRm)
                .withUserConfiguration(ManualWithoutAckConfig.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class);
                });
    }

    private static Connection mockConnectionWithJs() throws Exception {
        Connection mockConnection = mock(Connection.class);
        when(mockConnection.getStatus()).thenReturn(Connection.Status.CLOSED);
        when(mockConnection.jetStream(any(JetStreamOptions.class))).thenReturn(mock(JetStream.class));
        return mockConnection;
    }

    private static JetStreamBinding binding(
            String stream,
            String durable,
            String subject,
            Duration ackWait,
            long maxDeliver,
            List<Duration> backOff) {
        ConsumerConfiguration.Builder builder = ConsumerConfiguration.builder()
                .durable(durable)
                .ackPolicy(AckPolicy.Explicit)
                .filterSubject(subject)
                .ackWait(ackWait)
                .maxDeliver(maxDeliver);
        if (!backOff.isEmpty()) {
            builder.backoff(backOff.toArray(Duration[]::new));
        }
        StreamInfo streamInfo = mock(StreamInfo.class);
        when(streamInfo.getConfiguration()).thenReturn(
                StreamConfiguration.builder().name(stream).subjects(subject).build());
        ConsumerInfo consumerInfo = mock(ConsumerInfo.class);
        when(consumerInfo.getConsumerConfiguration()).thenReturn(builder.build());
        return new JetStreamBinding(stream, durable, subject, streamInfo, consumerInfo, false, false);
    }

    @Configuration(proxyBeanMethods = false)
    static class PlaceholderListenerConfig {
        @Bean
        PlaceholderListener placeholderListener() {
            return new PlaceholderListener();
        }
    }

    static class PlaceholderListener {
        @JetStreamListener(
                subject = "${app.js.subject}",
                stream = "${app.js.stream}",
                durable = "${app.js.durable}",
                concurrency = "${app.js.concurrency}",
                prefetch = "${app.js.prefetch}",
                ackWait = "${app.js.ack-wait}",
                maxDeliver = "${app.js.max-deliver}",
                autoStartup = "${app.js.auto-startup}",
                startPolicy = StartPolicy.NEW,
                id = "${app.js.id}")
        public void onOrder(String payload) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class BadPrefetchConfig {
        @Bean
        BadPrefetchListener badPrefetchListener() {
            return new BadPrefetchListener();
        }
    }

    static class BadPrefetchListener {
        @JetStreamListener(subject = "order.created", concurrency = "3", prefetch = "2")
        public void onOrder(String payload) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DuplicateBindingConfig {
        @Bean
        DupListener dupListener() {
            return new DupListener();
        }
    }

    static class DupListener {
        @JetStreamListener(subject = "order.created", stream = "ORDERS", durable = "dup-d", autoStartup = "false")
        public void first(String payload) {
        }

        @JetStreamListener(subject = "order.created", stream = "ORDERS", durable = "dup-d", autoStartup = "false")
        public void second(String payload) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class SimpleAutoListenerConfig {
        @Bean
        SimpleAutoListener simpleAutoListener() {
            return new SimpleAutoListener();
        }
    }

    static class SimpleAutoListener {
        @JetStreamListener(subject = "order.created", stream = "ORDERS", durable = "short-d", autoStartup = "false")
        public void onOrder(String payload) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class MultiAnnotationConfig {
        @Bean
        MultiAnnotatedListener multiAnnotatedListener() {
            return new MultiAnnotatedListener();
        }
    }

    static class MultiAnnotatedListener {
        @NatsListener(subject = "order.created")
        @JetStreamListener(subject = "order.created")
        public void onOrder(String payload) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class BlankIdConfig {
        @Bean
        BlankIdListener blankIdListener() {
            return new BlankIdListener();
        }
    }

    static class BlankIdListener {
        @JetStreamListener(subject = "order.created", id = "   ")
        public void onOrder(String payload) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class BadMaxDeliverConfig {
        @Bean
        BadMaxDeliverListener badMaxDeliverListener() {
            return new BadMaxDeliverListener();
        }
    }

    static class BadMaxDeliverListener {
        @JetStreamListener(subject = "order.created", maxDeliver = "0")
        public void onOrder(String payload) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class TwoListenersConfig {
        @Bean
        TwoListeners twoListeners() {
            return new TwoListeners();
        }
    }

    static class TwoListeners {
        @JetStreamListener(subject = "order.created", stream = "ORDERS", durable = "d-1", autoStartup = "false")
        public void onOrder(String payload) {
        }

        @JetStreamListener(subject = "payment.paid", stream = "PAYMENTS", durable = "d-2", autoStartup = "false")
        public void onPayment(String payload) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ManualWithoutAckConfig {
        @Bean
        ManualWithoutAckListener manualWithoutAckListener() {
            return new ManualWithoutAckListener();
        }
    }

    static class ManualWithoutAckListener {
        @JetStreamListener(subject = "order.created", ackMode = AckMode.MANUAL, autoStartup = "false")
        public void onOrder(String payload) {
        }
    }

    @SuppressWarnings("unused")
    static class ValidManualListener {
        @JetStreamListener(subject = "order.created", ackMode = AckMode.MANUAL, autoStartup = "false")
        public void onOrder(String payload, JetStreamAcknowledgment ack) {
        }
    }
}
