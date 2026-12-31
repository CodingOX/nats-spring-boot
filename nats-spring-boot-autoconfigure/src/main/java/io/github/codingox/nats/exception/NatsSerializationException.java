// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.exception;

/**
 * 消息序列化或反序列化失败时抛出。
 * <p>
 * 在 JetStream AUTO 模式下默认视为不可重试异常并触发 {@code term()}。
 */
public class NatsSerializationException extends NatsException {

    public NatsSerializationException(String message) {
        super(message);
    }

    public NatsSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
