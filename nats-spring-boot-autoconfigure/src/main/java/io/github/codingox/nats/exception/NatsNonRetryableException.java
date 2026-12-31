// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.exception;

/**
 * 业务可主动抛出该异常，指示 JetStream AUTO 消费者立即 {@code term()} 终止投递，不再重试。
 */
public class NatsNonRetryableException extends NatsException {

    public NatsNonRetryableException(String message) {
        super(message);
    }

    public NatsNonRetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}
