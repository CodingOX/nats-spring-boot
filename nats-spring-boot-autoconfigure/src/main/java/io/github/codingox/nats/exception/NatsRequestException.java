// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.exception;

/**
 * Core NATS Request-Reply 调用失败基类。
 */
public class NatsRequestException extends NatsException {

    public NatsRequestException(String message) {
        super(message);
    }

    public NatsRequestException(String message, Throwable cause) {
        super(message, cause);
    }
}
