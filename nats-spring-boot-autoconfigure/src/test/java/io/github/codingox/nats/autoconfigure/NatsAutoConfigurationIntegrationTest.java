// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.connection.NatsConnectionLifecycle;
import io.github.codingox.nats.exception.NatsConnectionException;
import io.nats.client.Connection;
import io.nats.client.Message;
import io.nats.client.Nats;
import io.nats.client.Subscription;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.ResolvableType;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 面向真实 NATS Server（纯 Core 模式，不启用 {@code -js}）的自动装配端到端集成测试。
 */
@Testcontainers
class NatsAutoConfigurationIntegrationTest {

    @Container
    static final GenericContainer<?> NATS_CONTAINER = new GenericContainer<>(
            System.getProperty("nats.test.image", "nats:2.12-alpine"))
            .withExposedPorts(4222)
            .waitingFor(Wait.forListeningPort());

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    NatsCodecAutoConfiguration.class,
                    NatsAutoConfiguration.class));

    record OrderCreatedEvent(String orderId, int amount, Instant occurredAt) {
    }

    @Test
    void shouldAutoConfigureRealConnectionPublishSubscribeApplyCustomizerAndCloseOnShutdown() {
        AtomicBoolean customizerInvoked = new AtomicBoolean(false);
        AtomicReference<Connection> managedConnectionRef = new AtomicReference<>();

        contextRunner
                .withPropertyValues(
                        "nats.servers=" + natsUrl(),
                        "spring.application.name=it-order-service",
                        "nats.shutdown.drain-timeout=3s")
                .withBean("testCustomizer", NatsConnectionOptionsCustomizer.class, () -> builder -> {
                    customizerInvoked.set(true);
                    builder.connectionName("it-customized-connection");
                })
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(customizerInvoked).isTrue();
                    assertThat(context).hasSingleBean(Connection.class);
                    assertThat(context).hasSingleBean(NatsConnectionLifecycle.class);
                    assertThat(context).hasSingleBean(NatsMessageCodec.class);

                    Connection connection = context.getBean(Connection.class);
                    NatsMessageCodec codec = context.getBean(NatsMessageCodec.class);
                    managedConnectionRef.set(connection);

                    assertThat(connection.getStatus()).isEqualTo(Connection.Status.CONNECTED);
                    assertThat(connection.getOptions().getConnectionName()).isEqualTo("it-customized-connection");

                    // 使用真实 NATS Core 完成一次 subscribe + publish + Codec 端到端闭环
                    OrderCreatedEvent outbound = new OrderCreatedEvent(
                            "ORD-IT-100", 42, Instant.parse("2026-12-31T08:30:00Z"));
                    Subscription subscription = connection.subscribe("it.orders.created");
                    connection.flush(Duration.ofSeconds(2));

                    connection.publish("it.orders.created", codec.encode(outbound));
                    connection.flush(Duration.ofSeconds(2));

                    Message received = subscription.nextMessage(Duration.ofSeconds(2));
                    assertThat(received).isNotNull();
                    OrderCreatedEvent inbound = (OrderCreatedEvent) codec.decode(
                            received.getData(), ResolvableType.forClass(OrderCreatedEvent.class));
                    assertThat(inbound).isEqualTo(outbound);
                });

        // Spring Context 关闭后，Starter 自建连接必须已经通过 drain/close 进入 CLOSED 状态
        assertThat(managedConnectionRef.get()).isNotNull();
        assertThat(managedConnectionRef.get().getStatus()).isEqualTo(Connection.Status.CLOSED);
    }

    @Test
    void shouldKeepExternalRealConnectionConnectedAfterContextShutdown() throws Exception {
        Connection externalConnection = Nats.connect(natsUrl());
        try {
            assertThat(externalConnection.getStatus()).isEqualTo(Connection.Status.CONNECTED);

            contextRunner
                    .withPropertyValues("nats.servers=" + natsUrl())
                    .withBean("externalConnection", Connection.class, () -> externalConnection,
                            bd -> bd.setDestroyMethodName(""))
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        assertThat(context).hasSingleBean(Connection.class);
                        assertThat(context.getBean(Connection.class)).isSameAs(externalConnection);
                        assertThat(context).doesNotHaveBean(NatsConnectionLifecycle.class);
                    });

            // Spring Context 关闭后，外部注入的真实连接必须保持 CONNECTED 且仍可正常通信
            assertThat(externalConnection.getStatus()).isEqualTo(Connection.Status.CONNECTED);
            externalConnection.flush(Duration.ofSeconds(2));
        } finally {
            externalConnection.close();
        }
    }

    @Test
    void shouldFailStartupWithNatsConnectionExceptionWhenServerUnreachable() throws Exception {
        int unusedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            unusedPort = socket.getLocalPort();
        }

        contextRunner
                .withPropertyValues(
                        "nats.servers=nats://127.0.0.1:" + unusedPort,
                        "nats.connection-timeout=500ms")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .cause()
                            .hasCauseInstanceOf(NatsConnectionException.class);
                });
    }

    private static String natsUrl() {
        return "nats://" + NATS_CONTAINER.getHost() + ":" + NATS_CONTAINER.getMappedPort(4222);
    }
}
