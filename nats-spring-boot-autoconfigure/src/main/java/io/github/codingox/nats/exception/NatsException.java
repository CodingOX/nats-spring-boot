// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.exception;

/**
 * NATS Spring Boot 异常体系基类（非受检异常）。
 */
public abstract class NatsException extends RuntimeException {

    protected NatsException(String message) {
        super(message);
    }

    protected NatsException(String message, Throwable cause) {
        super(message, cause);
    }
}
