// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.exception;

/**
 * JetStream 发布、资源管理或消费操作失败时抛出。
 */
public class JetStreamException extends NatsException {

    public JetStreamException(String message) {
        super(message);
    }

    public JetStreamException(String message, Throwable cause) {
        super(message, cause);
    }
}
