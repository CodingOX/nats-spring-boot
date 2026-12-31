// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.jetstream;

import io.github.codingox.nats.jetstream.JetStreamTemplate;
import io.nats.client.api.PublishAck;
import org.springframework.stereotype.Component;

/**
 * 订单事件持久化发布端示例（使用 {@code messageId} 启用服务端去重）。
 */
@Component
public class OrderEventPublisher {

    private final JetStreamTemplate jetStreamTemplate;

    public OrderEventPublisher(JetStreamTemplate jetStreamTemplate) {
        this.jetStreamTemplate = jetStreamTemplate;
    }

    public PublishAck publish(String subject, OrderEvent event, String messageId) {
        return jetStreamTemplate.publish(subject, event, messageId);
    }
}
