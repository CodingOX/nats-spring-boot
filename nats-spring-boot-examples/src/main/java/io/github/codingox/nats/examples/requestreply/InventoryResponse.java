// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.requestreply;

/**
 * 库存查询响应 DTO。
 */
public record InventoryResponse(String sku, int available) {
}
