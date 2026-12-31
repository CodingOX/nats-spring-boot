// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import io.nats.client.Message;

/**
 * JetStream AUTO 模式本地消费失败上下文。
 *
 * @param listenerId          监听器逻辑 ID
 * @param stream              目标 Stream 名称
 * @param durable             Consumer 的 Durable 名称
 * @param subject             本条消息实际命中的 Subject
 * @param streamSequence      消息在 Stream 中的序号
 * @param deliveredCount      当前投递次数（1-based）
 * @param effectiveMaxDeliver 服务端 Consumer 实际生效的 MaxDeliver（<= 0 表示无限重投）
 * @param message             原始 NATS 消息
 * @param cause               已解包后的业务或反序列化异常
 */
public record JetStreamFailureContext(
        String listenerId,
        String stream,
        String durable,
        String subject,
        long streamSequence,
        long deliveredCount,
        long effectiveMaxDeliver,
        Message message,
        Throwable cause
) {

    /**
     * 判断当前是否已耗尽服务端允许的最大投递次数。
     * <p>
     * 严格兼容 NATS 原生 {@code MaxDeliver = -1}（无限重投）语义：仅当服务端设置正数上限且已达上限时返回 true。
     */
    public boolean isExhausted() {
        return effectiveMaxDeliver > 0 && deliveredCount >= effectiveMaxDeliver;
    }
}
