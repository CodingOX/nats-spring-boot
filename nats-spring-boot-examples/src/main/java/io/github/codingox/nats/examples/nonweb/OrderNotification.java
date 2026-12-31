// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.nonweb;

import java.time.Instant;

/**
 * 订单通知事件载荷，包含 {@link Instant} 用于验证 Starter 内置 {@code jackson-datatype-jsr310} 开箱即用。
 */
public record OrderNotification(String orderId, String status, Instant occurredAt) {
}
