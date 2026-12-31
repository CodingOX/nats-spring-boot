// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.jetstream;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import io.nats.client.JetStreamManagement;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.PublishAck;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * JetStream 可靠消费示例集成测试：发布去重、AUTO 退避重投最终 ACK 与 MANUAL 显式确认。
 */
@Testcontainers
@SpringBootTest(
        classes = JetStreamExampleApplication.class,
        properties = {
                "spring.application.name=jetstream-example",
                "nats.jetstream.stream-provisioning=CREATE_IF_ABSENT",
                "nats.jetstream.streams[0].name=EXAMPLE_ORDERS",
                "nats.jetstream.streams[0].subjects[0]=example.orders.*",
                "nats.jetstream.consumer.retry.initial-delay=80ms",
                "nats.jetstream.consumer.retry.max-delay=300ms"
        })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class JetStreamExampleIT {

    @Container
    static final GenericContainer<?> NATS = new GenericContainer<>(
            System.getProperty("nats.test.image", "nats:2.12-alpine"))
            .withCommand("-js")
            .withExposedPorts(4222)
            .waitingFor(Wait.forLogMessage(".*Server is ready.*", 1));

    @DynamicPropertySource
    static void natsProps(DynamicPropertyRegistry registry) {
        registry.add("nats.servers[0]", () -> "nats://" + NATS.getHost() + ":" + NATS.getMappedPort(4222));
    }

    @Autowired
    private OrderEventPublisher publisher;

    @Autowired
    private ReliableOrderConsumer consumer;

    @Autowired
    private JetStreamManagement jetStreamManagement;

    @Test
    void shouldDeduplicatePublishAndCompleteAutoAndManualConsumption() throws Exception {
        OrderEvent autoEvent = new OrderEvent("ORD-AUTO-1", 199, Instant.parse("2026-01-15T09:00:00Z"));
        PublishAck firstAck = publisher.publish("example.orders.auto", autoEvent, "msg-dedup-1");
        PublishAck dupAck = publisher.publish("example.orders.auto", autoEvent, "msg-dedup-1");

        assertThat(firstAck.isDuplicate()).isFalse();
        assertThat(dupAck.isDuplicate()).isTrue();

        assertThat(consumer.awaitAutoSuccess(10, TimeUnit.SECONDS)).isTrue();
        assertThat(consumer.getAutoSuccessDeliveredCount()).isGreaterThanOrEqualTo(2L);

        OrderEvent manualEvent = new OrderEvent("ORD-MANUAL-1", 299, Instant.parse("2026-01-15T09:05:00Z"));
        publisher.publish("example.orders.manual", manualEvent, "msg-manual-1");

        assertThat(consumer.awaitManualAck(10, TimeUnit.SECONDS)).isTrue();
        ConsumerInfo manualInfo = awaitPendingZero("EXAMPLE_ORDERS", "example-orders-manual", 3000);
        assertThat(manualInfo.getNumAckPending()).isEqualTo(0L);
    }

    private ConsumerInfo awaitPendingZero(String stream, String durable, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        ConsumerInfo info = jetStreamManagement.getConsumerInfo(stream, durable);
        while (info.getNumAckPending() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(30);
            info = jetStreamManagement.getConsumerInfo(stream, durable);
        }
        return info;
    }
}
