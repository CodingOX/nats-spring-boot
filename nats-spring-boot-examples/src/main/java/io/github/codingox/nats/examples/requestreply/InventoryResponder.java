// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.requestreply;

import io.github.codingox.nats.annotation.NatsResponder;
import org.springframework.stereotype.Component;

/**
 * 库存查询响应端示例。
 */
@Component
public class InventoryResponder {

    private static final int AVAILABLE_STOCK = 2;

    @NatsResponder(subject = "example.inventory.query")
    public InventoryResponse handleQuery(InventoryRequest request) {
        if (request.quantity() > AVAILABLE_STOCK) {
            throw new InsufficientStockException(request.sku(), AVAILABLE_STOCK);
        }
        return new InventoryResponse(request.sku(), AVAILABLE_STOCK);
    }
}
