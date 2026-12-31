// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.nonweb;

import io.github.codingox.nats.core.NatsTemplate;
import org.springframework.stereotype.Component;

/**
 * 订单通知发布端示例。
 */
@Component
public class OrderNotificationPublisher {

    private final NatsTemplate natsTemplate;

    public OrderNotificationPublisher(NatsTemplate natsTemplate) {
        this.natsTemplate = natsTemplate;
    }

    public void publish(String subject, OrderNotification notification) {
        natsTemplate.publish(subject, notification);
    }
}
