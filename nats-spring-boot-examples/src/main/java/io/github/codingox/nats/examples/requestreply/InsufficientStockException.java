// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.requestreply;

/**
 * 库存不足业务异常，将由 {@link InventoryResponderErrorHandler} 映射为跨语言错误回包。
 */
public class InsufficientStockException extends RuntimeException {

    private final String sku;
    private final int available;

    public InsufficientStockException(String sku, int available) {
        super("库存不足：商品 " + sku + " 当前仅剩 " + available + " 件");
        this.sku = sku;
        this.available = available;
    }

    public String getSku() {
        return sku;
    }

    public int getAvailable() {
        return available;
    }
}
