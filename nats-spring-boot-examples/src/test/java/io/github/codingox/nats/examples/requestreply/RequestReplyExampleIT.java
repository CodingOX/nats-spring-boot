// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.requestreply;

import io.github.codingox.nats.exception.NatsRemoteException;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Core Request-Reply 示例集成测试：正常 DTO 与中文 UTF-8 业务错误回包。
 */
@Testcontainers
@SpringBootTest(
        classes = RequestReplyExampleApplication.class,
        properties = {
                "spring.application.name=requestreply-example"
        })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class RequestReplyExampleIT {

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
    private InventoryQueryClient client;

    @Test
    void shouldReturnInventoryDtoWhenStockSufficient() {
        InventoryResponse response = client.queryStock("SKU-001", 1);
        assertThat(response.sku()).isEqualTo("SKU-001");
        assertThat(response.available()).isEqualTo(2);
    }

    @Test
    void shouldPropagateChineseRemoteErrorWithoutGarbling() {
        assertThatThrownBy(() -> client.queryStock("SKU-001", 5))
                .isInstanceOf(NatsRemoteException.class)
                .satisfies(ex -> {
                    NatsRemoteException remote = (NatsRemoteException) ex;
                    assertThat(remote.getErrorCode()).isEqualTo("INSUFFICIENT_STOCK");
                    assertThat(remote.getErrorMessage())
                            .isEqualTo("库存不足：商品 SKU-001 当前仅剩 2 件");
                });
    }
}
