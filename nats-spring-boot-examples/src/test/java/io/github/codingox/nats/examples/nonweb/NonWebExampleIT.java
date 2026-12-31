// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.nonweb;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 非 Web 应用开箱即用示例集成测试（纯 Core NATS 容器，不开启 {@code -js}）。
 */
@Testcontainers
@SpringBootTest(
        classes = NonWebNatsExampleApplication.class,
        properties = {
                "spring.application.name=nonweb-example"
        })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class NonWebExampleIT {

    @Container
    static final GenericContainer<?> NATS = new GenericContainer<>(
            System.getProperty("nats.test.image", "nats:2.12-alpine"))
            .withExposedPorts(4222)
            .waitingFor(Wait.forLogMessage(".*Server is ready.*", 1));

    @DynamicPropertySource
    static void natsProps(DynamicPropertyRegistry registry) {
        registry.add("nats.servers[0]", () -> "nats://" + NATS.getHost() + ":" + NATS.getMappedPort(4222));
    }

    @Autowired
    private ApplicationContext applicationContext;

    @Autowired
    private OrderNotificationPublisher publisher;

    @Autowired
    private OrderNotificationListener listener;

    @Test
    void shouldStartWithoutSpringWebAndDeliverCoreNotification() throws Exception {
        assertThatThrownBy(() -> Class.forName("org.springframework.web.client.RestTemplate"))
                .isInstanceOf(ClassNotFoundException.class);
        assertThatThrownBy(() -> Class.forName("org.springframework.web.context.WebApplicationContext"))
                .isInstanceOf(ClassNotFoundException.class);
        assertThat(applicationContext).isInstanceOf(AnnotationConfigApplicationContext.class);
        assertThat(applicationContext.getClass().getSimpleName()).doesNotContain("Web");

        Instant occurredAt = Instant.parse("2026-01-15T08:30:00Z");
        OrderNotification notification = new OrderNotification("ORD-1001", "PAID", occurredAt);
        String subject = "example.notifications.order-paid";

        publisher.publish(subject, notification);

        OrderNotificationListener.ReceivedNotification received =
                listener.awaitNext(5, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        assertThat(received.subject()).isEqualTo(subject);
        assertThat(received.payload()).isEqualTo(notification);
    }
}
