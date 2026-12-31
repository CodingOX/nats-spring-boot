// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.time.Duration;

/**
 * JetStream 手动确认句柄（仅在 {@code @JetStreamListener(ackMode = AckMode.MANUAL)} 下可注入）。
 * <p>
 * 强制单次终态语义：{@link #ack()}、{@link #nak()}、{@link #nakWithDelay(Duration)}、{@link #term()}
 * 任一调用成功后即进入终态，后续重复调用任一确认或续期方法将抛出 {@link IllegalStateException}。
 */
public interface JetStreamAcknowledgment {

    /** 确认消息已处理成功 */
    void ack();

    /** 否认消息，请求服务端立即重投 */
    void nak();

    /** 否认消息，请求服务端延迟指定时长后重投 */
    void nakWithDelay(Duration delay);

    /** 终止消息投递，服务端不再重投并触发 MSG_TERMINATED Advisory */
    void term();

    /** 向服务端续期当前消息的 ACK 等待窗口 */
    void inProgress();

    /** 当前消息是否已进入终态（已执行过 ack / nak / term） */
    boolean isAcknowledged();
}
