// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.jetstream;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import io.github.codingox.nats.annotation.AckMode;
import io.github.codingox.nats.annotation.JetStreamListener;
import io.github.codingox.nats.jetstream.JetStreamAcknowledgment;
import io.nats.client.Message;
import org.springframework.stereotype.Component;

/**
 * JetStream 可靠消费示例：同时演示 {@link AckMode#AUTO} 瞬时失败退避重投最终 ACK
 * 与 {@link AckMode#MANUAL} 显式确认。
 */
@Component
public class ReliableOrderConsumer {

    private final AtomicInteger autoAttempts = new AtomicInteger(0);
    private final AtomicLong autoSuccessDeliveredCount = new AtomicLong(0);
    private final CountDownLatch autoSuccessLatch = new CountDownLatch(1);
    private final CountDownLatch manualAckLatch = new CountDownLatch(1);

    @JetStreamListener(
            id = "exampleAutoOrderConsumer",
            subject = "example.orders.auto",
            stream = "EXAMPLE_ORDERS",
            durable = "example-orders-auto",
            ackMode = AckMode.AUTO)
    public void onAutoOrder(OrderEvent event, Message message) {
        int attempt = autoAttempts.incrementAndGet();
        if (attempt == 1) {
            throw new IllegalStateException("模拟首次瞬时故障触发指数退避重投: " + event.orderId());
        }
        autoSuccessDeliveredCount.set(message.metaData().deliveredCount());
        autoSuccessLatch.countDown();
    }

    @JetStreamListener(
            id = "exampleManualOrderConsumer",
            subject = "example.orders.manual",
            stream = "EXAMPLE_ORDERS",
            durable = "example-orders-manual",
            ackMode = AckMode.MANUAL)
    public void onManualOrder(OrderEvent event, JetStreamAcknowledgment acknowledgment) {
        acknowledgment.ack();
        manualAckLatch.countDown();
    }

    public boolean awaitAutoSuccess(long timeout, TimeUnit unit) throws InterruptedException {
        return autoSuccessLatch.await(timeout, unit);
    }

    public long getAutoSuccessDeliveredCount() {
        return autoSuccessDeliveredCount.get();
    }

    public boolean awaitManualAck(long timeout, TimeUnit unit) throws InterruptedException {
        return manualAckLatch.await(timeout, unit);
    }
}
