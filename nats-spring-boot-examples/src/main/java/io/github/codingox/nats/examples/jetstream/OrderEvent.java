// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.jetstream;

import java.time.Instant;

/**
 * 持久化订单事件载荷。
 */
public record OrderEvent(String orderId, int amount, Instant createdAt) {
}
