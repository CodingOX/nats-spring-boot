// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.nonweb;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import io.github.codingox.nats.annotation.NatsListener;
import io.github.codingox.nats.annotation.NatsSubject;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;

/**
 * Core NATS 通配符通知监听示例。
 */
@Component
public class OrderNotificationListener {

    private final BlockingQueue<ReceivedNotification> received = new LinkedBlockingQueue<>();

    @NatsListener(subject = "example.notifications.*")
    public void onNotification(OrderNotification payload, @NatsSubject String subject) {
        received.offer(new ReceivedNotification(subject, payload));
    }

    @Nullable
    public ReceivedNotification awaitNext(long timeout, TimeUnit unit) throws InterruptedException {
        return received.poll(timeout, unit);
    }

    public record ReceivedNotification(String subject, OrderNotification payload) {
    }
}
