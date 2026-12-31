// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.StreamInfo;

/**
 * JetStream Stream 与 Durable Consumer 绑定结果。
 *
 * @param stream          实际绑定的 Stream 名称
 * @param durable         实际绑定的 Durable 名称
 * @param filterSubject   有效过滤 Subject
 * @param streamInfo      服务端 Stream 元信息快照
 * @param consumerInfo    服务端 Consumer 元信息快照
 * @param streamCreated   本次绑定是否新建了 Stream
 * @param consumerCreated 本次绑定是否新建了 Consumer
 */
public record JetStreamBinding(
        String stream,
        String durable,
        String filterSubject,
        StreamInfo streamInfo,
        ConsumerInfo consumerInfo,
        boolean streamCreated,
        boolean consumerCreated
) {
}
