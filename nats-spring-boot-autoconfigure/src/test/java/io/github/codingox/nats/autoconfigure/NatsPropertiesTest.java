// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.time.Duration;
import java.util.Map;

import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.jetstream.ProvisioningMode;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link NatsProperties} 默认值与 Spring Boot 外部化配置绑定测试。
 */
class NatsPropertiesTest {

    @Test
    void shouldExposeExpectedBaselineDefaults() {
        NatsProperties properties = new NatsProperties();

        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getServers()).containsExactly("nats://localhost:4222");
        assertThat(properties.getConnectionName()).isNull();
        assertThat(properties.getConnectionTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(properties.getReconnectWait()).isEqualTo(Duration.ofSeconds(2));
        assertThat(properties.getMaxReconnects()).isEqualTo(-1);

        assertThat(properties.getTls().isEnabled()).isFalse();
        assertThat(properties.getTls().isInsecure()).isFalse();

        assertThat(properties.getShutdown().getListenerStopTimeout()).isEqualTo(Duration.ofSeconds(30));
        assertThat(properties.getShutdown().getDrainTimeout()).isEqualTo(Duration.ofSeconds(10));

        assertThat(properties.getCore().getRequestTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(properties.getCore().getAsyncTimeout()).isNull();
        assertThat(properties.getCore().getDefaultConcurrency()).isEqualTo(1);
        assertThat(properties.getCore().getMaxPendingTasks()).isEqualTo(1024);
        assertThat(properties.getCore().isIncludeErrorMessage()).isFalse();

        NatsProperties.JetStream js = properties.getJetstream();
        assertThat(js.isEnabled()).isTrue();
        assertThat(js.getPublishTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(js.isStrictValidation()).isFalse();
        assertThat(js.getStreamProvisioning()).isEqualTo(ProvisioningMode.BIND_ONLY);
        assertThat(js.getConsumerProvisioning()).isEqualTo(ProvisioningMode.CREATE_IF_ABSENT);

        NatsProperties.Consumer consumer = js.getConsumer();
        assertThat(consumer.getConcurrency()).isEqualTo(1);
        assertThat(consumer.getPrefetch()).isEqualTo(0);
        assertThat(consumer.getAckWait()).isEqualTo(Duration.ofSeconds(30));
        assertThat(consumer.getMaxDeliver()).isEqualTo(5);
        assertThat(consumer.getStartPolicy()).isEqualTo(StartPolicy.ALL);
        assertThat(consumer.getAutoInProgress().isEnabled()).isTrue();
        assertThat(consumer.getAutoInProgress().getMaxDuration()).isEqualTo(Duration.ofMinutes(5));
        assertThat(consumer.getRetry().getInitialDelay()).isEqualTo(Duration.ofSeconds(1));
        assertThat(consumer.getRetry().getMultiplier()).isEqualTo(2.0);
        assertThat(consumer.getRetry().getMaxDelay()).isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void shouldBindNestedConfigurationProperties() {
        MapConfigurationPropertySource source = new MapConfigurationPropertySource(Map.ofEntries(
                Map.entry("nats.enabled", "false"),
                Map.entry("nats.servers[0]", "nats://10.0.0.1:4222"),
                Map.entry("nats.servers[1]", "nats://10.0.0.2:4222"),
                Map.entry("nats.connection-name", "billing-service"),
                Map.entry("nats.max-reconnects", "20"),
                Map.entry("nats.core.request-timeout", "8s"),
                Map.entry("nats.core.async-timeout", "15s"),
                Map.entry("nats.core.max-pending-tasks", "2048"),
                Map.entry("nats.jetstream.publish-timeout", "10s"),
                Map.entry("nats.jetstream.strict-validation", "true"),
                Map.entry("nats.jetstream.stream-provisioning", "CREATE_IF_ABSENT"),
                Map.entry("nats.jetstream.streams[0].name", "ORDERS"),
                Map.entry("nats.jetstream.streams[0].subjects[0]", "order.>"),
                Map.entry("nats.jetstream.consumer.concurrency", "4"),
                Map.entry("nats.jetstream.consumer.prefetch", "16"),
                Map.entry("nats.jetstream.consumer.start-policy", "NEW"),
                Map.entry("nats.jetstream.consumer.auto-in-progress.max-duration", "10m"),
                Map.entry("nats.jetstream.consumer.retry.multiplier", "1.5")
        ));

        NatsProperties bound = new Binder(source).bind("nats", NatsProperties.class).get();

        assertThat(bound.isEnabled()).isFalse();
        assertThat(bound.getServers()).containsExactly("nats://10.0.0.1:4222", "nats://10.0.0.2:4222");
        assertThat(bound.getConnectionName()).isEqualTo("billing-service");
        assertThat(bound.getMaxReconnects()).isEqualTo(20);
        assertThat(bound.getCore().getRequestTimeout()).isEqualTo(Duration.ofSeconds(8));
        assertThat(bound.getCore().getAsyncTimeout()).isEqualTo(Duration.ofSeconds(15));
        assertThat(bound.getCore().getMaxPendingTasks()).isEqualTo(2048);
        assertThat(bound.getJetstream().getPublishTimeout()).isEqualTo(Duration.ofSeconds(10));
        assertThat(bound.getJetstream().isStrictValidation()).isTrue();
        assertThat(bound.getJetstream().getStreamProvisioning()).isEqualTo(ProvisioningMode.CREATE_IF_ABSENT);
        assertThat(bound.getJetstream().getStreams()).hasSize(1);
        assertThat(bound.getJetstream().getStreams().getFirst().getName()).isEqualTo("ORDERS");
        assertThat(bound.getJetstream().getStreams().getFirst().getSubjects()).containsExactly("order.>");
        assertThat(bound.getJetstream().getConsumer().getConcurrency()).isEqualTo(4);
        assertThat(bound.getJetstream().getConsumer().getPrefetch()).isEqualTo(16);
        assertThat(bound.getJetstream().getConsumer().getStartPolicy()).isEqualTo(StartPolicy.NEW);
        assertThat(bound.getJetstream().getConsumer().getAutoInProgress().getMaxDuration())
                .isEqualTo(Duration.ofMinutes(10));
        assertThat(bound.getJetstream().getConsumer().getRetry().getMultiplier()).isEqualTo(1.5);
    }
}
