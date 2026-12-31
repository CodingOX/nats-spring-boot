// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.requestreply;

import io.github.codingox.nats.core.NatsTemplate;
import org.springframework.stereotype.Component;

/**
 * 库存查询客户端示例。
 */
@Component
public class InventoryQueryClient {

    private final NatsTemplate natsTemplate;

    public InventoryQueryClient(NatsTemplate natsTemplate) {
        this.natsTemplate = natsTemplate;
    }

    public InventoryResponse queryStock(String sku, int quantity) {
        return natsTemplate.request(
                "example.inventory.query",
                new InventoryRequest(sku, quantity),
                InventoryResponse.class);
    }
}
