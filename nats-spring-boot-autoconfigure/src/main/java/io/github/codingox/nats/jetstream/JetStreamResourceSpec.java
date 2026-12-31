// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.time.Duration;

import io.github.codingox.nats.annotation.StartPolicy;
import org.springframework.lang.Nullable;

/**
 * JetStream 监听端资源绑定规格声明。
 *
 * @param listenerId          监听端标识（传给 {@link JetStreamConsumerCustomizer} 与日志）
 * @param subject             监听 Subject（支持 {@code *} / {@code >} 通配符）
 * @param explicitStream      显式指定的 Stream 名，为空时走静态映射或服务端反查
 * @param explicitDurable     显式指定的 Durable 名，为空时按规则确定性推导
 * @param explicitAckWait     显式指定的 ACK 等待超时，为空时不参与漂移检查
 * @param explicitMaxDeliver  显式指定的最大投递次数（>= 1 或 -1），为空时不参与漂移检查
 * @param explicitStartPolicy 显式指定的首次消费起点策略，为 {@code null} 或 {@link StartPolicy#DEFAULT} 时视为未显式声明
 */
public record JetStreamResourceSpec(
        String listenerId,
        String subject,
        @Nullable String explicitStream,
        @Nullable String explicitDurable,
        @Nullable Duration explicitAckWait,
        @Nullable Integer explicitMaxDeliver,
        @Nullable StartPolicy explicitStartPolicy
) {
}
