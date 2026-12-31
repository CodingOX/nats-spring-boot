// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.autoconfigure.NatsProperties;
import io.github.codingox.nats.exception.JetStreamException;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.support.DurableNameGenerator;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.DeliverPolicy;
import io.nats.client.api.Mirror;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link JetStreamResourceManager} 单元测试。
 */
@ExtendWith(OutputCaptureExtension.class)
class JetStreamResourceManagerTest {

    private final JetStreamManagement jsm = mock(JetStreamManagement.class);
    private final JetStreamStreamResolver resolver = mock(JetStreamStreamResolver.class);
    private final MockEnvironment env = new MockEnvironment().withProperty("spring.application.name", "order-service");

    @Test
    void rejectsInvalidSpecParameters() {
        JetStreamResourceManager manager = manager(new NatsProperties.JetStream(), List.of());

        assertThatThrownBy(() -> manager.bind(null))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec("l1", "order.>.bad", "S", "d", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec("l1", "order.created", "S", "d", Duration.ZERO, null, null)))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec("l1", "order.created", "S", "d", Duration.ofSeconds(-1), null, null)))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec("l1", "order.created", "S", "d", null, 0, null)))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec("l1", "order.created", "S", "d", null, -2, null)))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec("l1", "order.created", "S", "bad.durable", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("explicitDurable");
        assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec("l1", "order.created", "S", "bad*durable", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec("l1", "order.created", "S", "bad durable", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class);
        verifyNoInteractions(jsm, resolver);
    }

    @Test
    void derivesDurableFromPrefixOrApplicationName() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setStreamProvisioning(ProvisioningMode.BIND_ONLY);
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);

        StreamInfo streamInfo = streamInfo("ORDERS", List.of("order.>"));
        String appDurable = DurableNameGenerator.generate("order-service", "order.created");
        ConsumerInfo appConsumer = consumerInfo(validPullConsumer(appDurable, "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        String prefixDurable = DurableNameGenerator.generate("custom-prefix", "order.created");
        ConsumerInfo prefixConsumer = consumerInfo(validPullConsumer(prefixDurable, "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));

        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(streamInfo);
        when(jsm.getConsumerInfo("ORDERS", appDurable)).thenReturn(appConsumer);
        when(jsm.getConsumerInfo("ORDERS", prefixDurable)).thenReturn(prefixConsumer);

        // 回退 spring.application.name
        JetStreamBinding fromApp = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", null, null, null, null));
        assertThat(fromApp.durable()).isEqualTo(appDurable);

        // durablePrefix 优先
        props.setDurablePrefix("custom-prefix");
        JetStreamBinding fromPrefix = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", null, null, null, null));
        assertThat(fromPrefix.durable()).isEqualTo(prefixDurable);
    }

    @Test
    void streamNotFoundFailsUnderBindOnly() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setStreamProvisioning(ProvisioningMode.BIND_ONLY);
        JetStreamApiException notFound = apiException(404, 10059);
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenThrow(notFound);

        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("ORDERS");
        verify(jsm, never()).addStream(any());
    }

    @Test
    void streamNotFoundCreatesMinimalOrMappedStreamWhenCreateIfAbsent() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setStreamProvisioning(ProvisioningMode.CREATE_IF_ABSENT);
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);

        JetStreamApiException notFound = apiException(404, 10059);
        ConsumerInfo existingConsumer = consumerInfo(validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        when(resolver.resolveStream("MIN_STREAM", "order.created")).thenReturn("MIN_STREAM");
        when(jsm.getStreamInfo("MIN_STREAM")).thenThrow(notFound);
        when(jsm.addStream(any())).thenAnswer(inv -> {
            StreamConfiguration cfg = inv.getArgument(0);
            return streamInfo(cfg.getName(), cfg.getSubjects());
        });
        when(jsm.getConsumerInfo("MIN_STREAM", "d1")).thenReturn(existingConsumer);

        JetStreamBinding binding = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "MIN_STREAM", "d1", null, null, null));

        assertThat(binding.streamCreated()).isTrue();
        ArgumentCaptor<StreamConfiguration> cap = ArgumentCaptor.forClass(StreamConfiguration.class);
        verify(jsm).addStream(cap.capture());
        assertThat(cap.getValue().getName()).isEqualTo("MIN_STREAM");
        assertThat(cap.getValue().getSubjects()).containsExactly("order.created");
    }

    @Test
    void streamCreateIfAbsentUsesStaticMappingSubjectsAndRejectsUncovered() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setStreamProvisioning(ProvisioningMode.CREATE_IF_ABSENT);
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);
        props.setStreams(List.of(mapping("ORDERS", List.of("order.>", "order.>", "audit.order.*"))));

        JetStreamApiException notFound = apiException(404, 10059);
        ConsumerInfo existingConsumer = consumerInfo(validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenThrow(notFound);
        when(jsm.addStream(any())).thenAnswer(inv -> {
            StreamConfiguration cfg = inv.getArgument(0);
            return streamInfo(cfg.getName(), cfg.getSubjects());
        });
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(existingConsumer);

        JetStreamBinding binding = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null));
        assertThat(binding.streamCreated()).isTrue();
        ArgumentCaptor<StreamConfiguration> cap = ArgumentCaptor.forClass(StreamConfiguration.class);
        verify(jsm).addStream(cap.capture());
        assertThat(cap.getValue().getSubjects()).containsExactly("order.>", "audit.order.*");

        // 静态映射存在但未覆盖当前 subject 时，建流前必须抛配置异常
        when(resolver.resolveStream("ORDERS", "payment.created")).thenReturn("ORDERS");
        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l2", "payment.created", "ORDERS", "d2", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("payment.created");
    }

    @Test
    void streamCreateRaceConflictRetriesGetStreamInfo() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setStreamProvisioning(ProvisioningMode.CREATE_IF_ABSENT);
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);

        StreamInfo existing = streamInfo("ORDERS", List.of("order.>"));
        JetStreamApiException notFound = apiException(404, 10059);
        JetStreamApiException alreadyExists = apiException(400, 10058);
        ConsumerInfo existingConsumer = consumerInfo(validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));

        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenThrow(notFound).thenReturn(existing);
        when(jsm.addStream(any())).thenThrow(alreadyExists);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(existingConsumer);

        JetStreamBinding binding = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null));

        assertThat(binding.streamCreated()).isFalse();
        assertThat(binding.streamInfo()).isSameAs(existing);
    }

    @Test
    void existingStreamChecksCoverageWithoutUpdateStreamAndSkipsCoverageForMirror() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);
        StreamInfo paymentStream = streamInfo("ORDERS", List.of("payment.>"));
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(paymentStream);

        // 未覆盖
        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("order.created");
        verify(jsm, never()).updateStream(any());

        // Mirror stream 跳过覆盖校验
        StreamConfiguration mirrorCfg = StreamConfiguration.builder()
                .name("ORDERS")
                .mirror(Mirror.builder().name("SRC_ORDERS").build())
                .build();
        StreamInfo mirrorInfo = mock(StreamInfo.class);
        when(mirrorInfo.getConfiguration()).thenReturn(mirrorCfg);
        ConsumerInfo existingConsumer = consumerInfo(validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        when(jsm.getStreamInfo("ORDERS")).thenReturn(mirrorInfo);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(existingConsumer);

        JetStreamBinding binding = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null));
        assertThat(binding.streamCreated()).isFalse();
        verify(jsm, never()).updateStream(any());
    }

    @Test
    void existingStreamStaticMappingDriftWarnsOrFailsWhenStrict(CapturedOutput output) throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);
        props.setStreams(List.of(mapping("ORDERS", List.of("order.>", "extra.>"))));

        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        ConsumerInfo existingConsumer = consumerInfo(validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(existingConsumer);

        // 默认模式：WARN 并继续绑定
        manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null));
        assertThat(output.getOut()).contains("WARN").contains("ORDERS");
        verify(jsm, never()).updateStream(any());

        // 严格模式：抛 NatsConfigurationException
        props.setStrictValidation(true);
        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("ORDERS");
    }

    @Test
    void consumerNotFoundFailsUnderBindOnly() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        JetStreamApiException notFound = apiException(404, 10014);
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenThrow(notFound);

        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("d1");
        verify(jsm, never()).createConsumer(any(), any());
    }

    @Test
    void consumerCreateIfAbsentAppliesDefaultsOverridesAndOrderedCustomizers() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.getConsumer().setAckWait(Duration.ofSeconds(45));
        props.getConsumer().setMaxDeliver(7);
        props.getConsumer().setStartPolicy(StartPolicy.NEW);

        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        JetStreamApiException notFound = apiException(404, 10014);
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenThrow(notFound);
        when(jsm.createConsumer(eq("ORDERS"), any(ConsumerConfiguration.class)))
                .thenAnswer(inv -> consumerInfo(inv.getArgument(1)));

        List<String> order = new ArrayList<>();
        JetStreamConsumerCustomizer c1 = (listenerId, stream, durable, builder) -> {
            assertThat(listenerId).isEqualTo("listener-1");
            assertThat(stream).isEqualTo("ORDERS");
            assertThat(durable).isEqualTo("d1");
            order.add("c1");
            builder.description("from-c1");
        };
        JetStreamConsumerCustomizer c2 = (listenerId, stream, durable, builder) -> {
            order.add("c2");
            builder.maxAckPending(50);
        };

        JetStreamBinding binding = manager(props, List.of(c1, c2))
                .bind(new JetStreamResourceSpec("listener-1", "order.created", "ORDERS", "d1",
                        Duration.ofSeconds(15), null, null));

        assertThat(binding.consumerCreated()).isTrue();
        assertThat(binding.filterSubject()).isEqualTo("order.created");
        assertThat(order).containsExactly("c1", "c2");

        ArgumentCaptor<ConsumerConfiguration> cap = ArgumentCaptor.forClass(ConsumerConfiguration.class);
        verify(jsm).createConsumer(eq("ORDERS"), cap.capture());
        verify(jsm, never()).addOrUpdateConsumer(any(), any());
        verify(jsm, never()).updateConsumer(any(), any());

        ConsumerConfiguration created = cap.getValue();
        assertThat(created.getDurable()).isEqualTo("d1");
        assertThat(created.getAckPolicy()).isEqualTo(AckPolicy.Explicit);
        assertThat(created.getDeliverPolicy()).isEqualTo(DeliverPolicy.New);
        assertThat(created.getFilterSubject()).isEqualTo("order.created");
        assertThat(created.getAckWait()).isEqualTo(Duration.ofSeconds(15));
        assertThat(created.getMaxDeliver()).isEqualTo(7);
        assertThat(created.getDescription()).isEqualTo("from-c1");
        assertThat(created.getMaxAckPending()).isEqualTo(50);
    }

    @Test
    void customizerTamperingIsBlockedBeforeCreateConsumer() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        JetStreamApiException notFound = apiException(404, 10014);
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenThrow(notFound);

        List<JetStreamConsumerCustomizer> invalidCustomizers = List.of(
                (id, s, d, b) -> b.deliverSubject("push.inbox"),
                (id, s, d, b) -> b.deliverGroup("grp"),
                (id, s, d, b) -> b.ackPolicy(AckPolicy.None),
                (id, s, d, b) -> b.durable("tampered"),
                (id, s, d, b) -> b.name("tampered-name"),
                (id, s, d, b) -> b.filterSubject("other.subject"),
                (id, s, d, b) -> b.filterSubjects("order.created", "order.paid"),
                (id, s, d, b) -> b.ackWait(Duration.ZERO),
                (id, s, d, b) -> b.ackWait(Duration.ofSeconds(-5))
        );

        for (JetStreamConsumerCustomizer customizer : invalidCustomizers) {
            assertThatThrownBy(() -> manager(props, List.of(customizer))
                    .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null)))
                    .isInstanceOf(NatsConfigurationException.class);
        }
        verify(jsm, never()).createConsumer(any(), any());
    }

    @Test
    void customizerExceptionFailsFastWithoutSwallowing() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        JetStreamApiException notFound = apiException(404, 10014);
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenThrow(notFound);
        IllegalStateException boom = new IllegalStateException("customizer boom");

        assertThatThrownBy(() -> manager(props, List.of((id, s, d, b) -> {
            throw boom;
        })).bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null)))
                .isSameAs(boom);
        verify(jsm, never()).createConsumer(any(), any());
    }

    @Test
    void consumerCreateRaceConflictRetriesGetConsumerInfo() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        ConsumerInfo existing = consumerInfo(validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        JetStreamApiException notFound = apiException(404, 10014);
        JetStreamApiException alreadyExists = apiException(400, 10013);

        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenThrow(notFound).thenReturn(existing);
        when(jsm.createConsumer(eq("ORDERS"), any())).thenThrow(alreadyExists);

        JetStreamBinding binding = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null));

        assertThat(binding.consumerCreated()).isFalse();
        assertThat(binding.consumerInfo()).isSameAs(existing);
    }

    @Test
    void existingConsumerSkipsCustomizerAndNeverUpdates() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        ConsumerInfo existing = consumerInfo(validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(existing);
        JetStreamConsumerCustomizer customizer = mock(JetStreamConsumerCustomizer.class);

        JetStreamBinding binding = manager(props, List.of(customizer))
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null));

        assertThat(binding.consumerCreated()).isFalse();
        verifyNoInteractions(customizer);
        verify(jsm, never()).createConsumer(any(), any());
        verify(jsm, never()).updateConsumer(any(), any());
        verify(jsm, never()).addOrUpdateConsumer(any(), any());
    }

    @Test
    void existingConsumerSemanticIncompatibilityAlwaysFailsEvenWithoutStrict() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setStrictValidation(false);
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>", "payment.>"));
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);

        List<ConsumerConfiguration> incompatible = List.of(
                ConsumerConfiguration.builder().durable("d1").ackPolicy(AckPolicy.Explicit).deliverSubject("push.sub").filterSubject("order.created").build(),
                ConsumerConfiguration.builder().durable("d1").ackPolicy(AckPolicy.None).filterSubject("order.created").build(),
                ConsumerConfiguration.builder().durable("d1").ackPolicy(AckPolicy.Explicit).filterSubject("order.paid").build(),
                ConsumerConfiguration.builder().durable("d1").ackPolicy(AckPolicy.Explicit).filterSubjects("order.created", "order.paid").build(),
                // 无 filterSubject 时，stream 有 payment.> 未被 order.created 覆盖
                ConsumerConfiguration.builder().durable("d1").ackPolicy(AckPolicy.Explicit).build()
        );

        for (ConsumerConfiguration cfg : incompatible) {
            ConsumerInfo info = consumerInfo(cfg);
            when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(info);
            assertThatThrownBy(() -> manager(props, List.of())
                    .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null)))
                    .isInstanceOf(NatsConfigurationException.class);
        }
    }

    @Test
    void existingConsumerWithoutFilterSubjectAllowedWhenListenerSubjectCoversAllStreamSubjects() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        ConsumerInfo existing = consumerInfo(ConsumerConfiguration.builder()
                .durable("d1")
                .ackPolicy(AckPolicy.Explicit)
                .build());
        when(resolver.resolveStream("ORDERS", "order.>")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(existing);

        JetStreamBinding binding = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.>", "ORDERS", "d1", null, null, null));

        assertThat(binding.filterSubject()).isEqualTo("order.>");
    }

    @Test
    void existingConsumerParameterDriftWarnsOrFailsAndUnsetSpecNeverWarns(CapturedOutput output) throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.getConsumer().setAckWait(Duration.ofSeconds(99));
        props.getConsumer().setMaxDeliver(99);
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        ConsumerInfo existing = consumerInfo(validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(existing);

        // 未显式声明参数：绝不对比全局默认值，绝不打印 WARN 也不失败
        props.setStrictValidation(true);
        manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null));
        assertThat(output.getOut()).doesNotContain("WARN");

        // 显式参数漂移，默认模式：WARN 并继续绑定
        props.setStrictValidation(false);
        manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1",
                        Duration.ofSeconds(60), 10, null));
        assertThat(output.getOut()).contains("WARN").contains("ackWait").contains("maxDeliver");

        // 显式参数漂移，严格模式：抛 NatsConfigurationException
        props.setStrictValidation(true);
        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1",
                        Duration.ofSeconds(60), null, null)))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("ackWait");
        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1",
                        null, 10, null)))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("maxDeliver");
    }

    @Test
    void existingConsumerStartPolicyDifferenceLogsInfoOnlyEvenWhenStrict(CapturedOutput output) throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setStrictValidation(true);
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        ConsumerInfo existing = consumerInfo(validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(existing);

        JetStreamBinding binding = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, StartPolicy.NEW));

        assertThat(binding.consumerCreated()).isFalse();
        assertThat(output.getOut()).contains("INFO").contains("StartPolicy");
    }

    @Test
    void unexpectedServerIoExceptionWrappedAsJetStreamException() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenThrow(new IOException("network error"));

        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null)))
                .isInstanceOf(JetStreamException.class)
                .hasCauseInstanceOf(IOException.class);
    }

    @Test
    void mirrorStreamSkipsStaticMappingSubjectsDriftInBothDefaultAndStrictModes(CapturedOutput output) throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);
        props.setStreams(List.of(mapping("MIRROR_ORDERS", List.of("order.>"))));

        StreamConfiguration mirrorCfg = StreamConfiguration.builder()
                .name("MIRROR_ORDERS")
                .mirror(Mirror.builder().name("SRC_ORDERS").build())
                .build();
        StreamInfo mirrorInfo = mock(StreamInfo.class);
        when(mirrorInfo.getConfiguration()).thenReturn(mirrorCfg);
        ConsumerInfo existingConsumer = consumerInfo(
                validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));

        when(resolver.resolveStream("MIRROR_ORDERS", "order.created")).thenReturn("MIRROR_ORDERS");
        when(jsm.getStreamInfo("MIRROR_ORDERS")).thenReturn(mirrorInfo);
        when(jsm.getConsumerInfo("MIRROR_ORDERS", "d1")).thenReturn(existingConsumer);

        // 默认模式：不打印 WARN
        manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "MIRROR_ORDERS", "d1", null, null, null));
        assertThat(output.getOut()).doesNotContain("WARN");

        // 严格模式：不抛异常
        props.setStrictValidation(true);
        JetStreamBinding binding = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "MIRROR_ORDERS", "d1", null, null, null));
        assertThat(binding.stream()).isEqualTo("MIRROR_ORDERS");
    }

    @Test
    void mirrorStreamRejectsConsumerWithoutFilterSubject() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);

        StreamConfiguration mirrorCfg = StreamConfiguration.builder()
                .name("MIRROR_ORDERS")
                .mirror(Mirror.builder().name("SRC_ORDERS").build())
                .build();
        StreamInfo mirrorInfo = mock(StreamInfo.class);
        when(mirrorInfo.getConfiguration()).thenReturn(mirrorCfg);
        ConsumerInfo noFilter = consumerInfo(ConsumerConfiguration.builder()
                .durable("d1")
                .ackPolicy(AckPolicy.Explicit)
                .build());

        when(resolver.resolveStream("MIRROR_ORDERS", "order.created")).thenReturn("MIRROR_ORDERS");
        when(jsm.getStreamInfo("MIRROR_ORDERS")).thenReturn(mirrorInfo);
        when(jsm.getConsumerInfo("MIRROR_ORDERS", "d1")).thenReturn(noFilter);

        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "MIRROR_ORDERS", "d1", null, null, null)))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("Mirror")
                .hasMessageContaining("filterSubject");
    }

    @Test
    void getConsumerInfo404WithStreamNotFoundCodeIsNotSwallowed() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        JetStreamApiException streamNotFound = apiException(404, 10059);

        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenThrow(streamNotFound);

        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null)))
                .isInstanceOf(JetStreamException.class)
                .hasCauseInstanceOf(JetStreamApiException.class);
        verify(jsm, never()).createConsumer(any(), any());
    }

    @Test
    void consumerCreateRaceConflict10148RetriesAndExplicitErrorCodePreventsTextMisclassification() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        StreamInfo existingStream = streamInfo("ORDERS", List.of("order.>"));
        ConsumerInfo existing = consumerInfo(
                validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        JetStreamApiException consumerNotFound = apiException(404, 10014);
        JetStreamApiException err10148 = apiException(400, 10148);

        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenReturn(existingStream);
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenThrow(consumerNotFound).thenReturn(existing);
        when(jsm.createConsumer(eq("ORDERS"), any())).thenThrow(err10148);

        JetStreamBinding binding = manager(props, List.of())
                .bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null));
        assertThat(binding.consumerCreated()).isFalse();

        // 明确 apiErrorCode > 0 且非 10013/10148 时，即使文案包含 already exists 也不误判竞态
        JetStreamApiException otherConsumerErr = apiExceptionWithDesc(400, 10099, "consumer already exists hint");
        JetStreamApiException notFoundAgain = apiException(404, 10014);
        when(jsm.getConsumerInfo("ORDERS", "d2")).thenThrow(notFoundAgain);
        when(jsm.createConsumer(eq("ORDERS"), any())).thenThrow(otherConsumerErr);
        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l2", "order.created", "ORDERS", "d2", null, null, null)))
                .isInstanceOf(JetStreamException.class)
                .hasCauseInstanceOf(JetStreamApiException.class);

        // 明确 apiErrorCode > 0 且非 10058 时，即使 addStream 文案包含 already in use 也不误判竞态
        props.setStreamProvisioning(ProvisioningMode.CREATE_IF_ABSENT);
        JetStreamApiException streamNotFound = apiException(404, 10059);
        JetStreamApiException otherStreamErr = apiExceptionWithDesc(400, 10099, "subjects already in use by another stream");
        when(resolver.resolveStream("S2", "s2.event")).thenReturn("S2");
        when(jsm.getStreamInfo("S2")).thenThrow(streamNotFound);
        when(jsm.addStream(any())).thenThrow(otherStreamErr);
        assertThatThrownBy(() -> manager(props, List.of())
                .bind(new JetStreamResourceSpec("l3", "s2.event", "S2", "d3", null, null, null)))
                .isInstanceOf(JetStreamException.class)
                .hasCauseInstanceOf(JetStreamApiException.class);
    }

    @Test
    void staticMappingsSnapshotIsIsolatedFromLaterMutation() throws Exception {
        NatsProperties.JetStream props = new NatsProperties.JetStream();
        props.setStreamProvisioning(ProvisioningMode.CREATE_IF_ABSENT);
        props.setConsumerProvisioning(ProvisioningMode.BIND_ONLY);
        List<String> mutableSubjects = new ArrayList<>(List.of("order.>"));
        List<NatsProperties.StreamMapping> mutableMappings = new ArrayList<>(List.of(mapping("ORDERS", mutableSubjects)));
        props.setStreams(mutableMappings);

        JetStreamResourceManager mgr = manager(props, List.of());

        // 构造完成后修改外部可变集合，不应影响 manager 内部快照
        mutableSubjects.add("tampered.>");
        mutableMappings.clear();

        JetStreamApiException notFound = apiException(404, 10059);
        ConsumerInfo existingConsumer = consumerInfo(
                validPullConsumer("d1", "order.created", Duration.ofSeconds(30), 5, DeliverPolicy.All));
        when(resolver.resolveStream("ORDERS", "order.created")).thenReturn("ORDERS");
        when(jsm.getStreamInfo("ORDERS")).thenThrow(notFound);
        when(jsm.addStream(any())).thenAnswer(inv -> {
            StreamConfiguration cfg = inv.getArgument(0);
            return streamInfo(cfg.getName(), cfg.getSubjects());
        });
        when(jsm.getConsumerInfo("ORDERS", "d1")).thenReturn(existingConsumer);

        mgr.bind(new JetStreamResourceSpec("l1", "order.created", "ORDERS", "d1", null, null, null));
        ArgumentCaptor<StreamConfiguration> cap = ArgumentCaptor.forClass(StreamConfiguration.class);
        verify(jsm).addStream(cap.capture());
        assertThat(cap.getValue().getSubjects()).containsExactly("order.>");
    }

    private JetStreamResourceManager manager(NatsProperties.JetStream props,
                                             List<JetStreamConsumerCustomizer> customizers) {
        return new JetStreamResourceManager(jsm, props, env, resolver, customizers);
    }

    private static StreamInfo streamInfo(String name, List<String> subjects) {
        StreamConfiguration cfg = StreamConfiguration.builder()
                .name(name)
                .subjects(subjects)
                .build();
        StreamInfo info = mock(StreamInfo.class);
        when(info.getConfiguration()).thenReturn(cfg);
        return info;
    }

    private static ConsumerInfo consumerInfo(ConsumerConfiguration cfg) {
        ConsumerInfo info = mock(ConsumerInfo.class);
        when(info.getConsumerConfiguration()).thenReturn(cfg);
        return info;
    }

    private static ConsumerConfiguration validPullConsumer(String durable,
                                                           String filterSubject,
                                                           Duration ackWait,
                                                           int maxDeliver,
                                                           DeliverPolicy deliverPolicy) {
        return ConsumerConfiguration.builder()
                .durable(durable)
                .ackPolicy(AckPolicy.Explicit)
                .filterSubject(filterSubject)
                .ackWait(ackWait)
                .maxDeliver(maxDeliver)
                .deliverPolicy(deliverPolicy)
                .build();
    }

    private static JetStreamApiException apiException(int errorCode, int apiErrorCode) {
        return apiExceptionWithDesc(errorCode, apiErrorCode, "api error " + apiErrorCode);
    }

    private static JetStreamApiException apiExceptionWithDesc(int errorCode, int apiErrorCode, String desc) {
        JetStreamApiException ex = mock(JetStreamApiException.class);
        when(ex.getErrorCode()).thenReturn(errorCode);
        when(ex.getApiErrorCode()).thenReturn(apiErrorCode);
        when(ex.getErrorDescription()).thenReturn(desc);
        return ex;
    }

    private static NatsProperties.StreamMapping mapping(String name, List<String> subjects) {
        NatsProperties.StreamMapping mapping = new NatsProperties.StreamMapping();
        mapping.setName(name);
        mapping.setSubjects(subjects);
        return mapping;
    }
}
