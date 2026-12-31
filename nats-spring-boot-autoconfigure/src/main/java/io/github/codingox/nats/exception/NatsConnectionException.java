package io.github.codingox.nats.exception;

/**
 * NATS 连接创建失败、认证失败或连接不可用时抛出。
 */
public class NatsConnectionException extends NatsException {

    public NatsConnectionException(String message) {
        super(message);
    }

    public NatsConnectionException(String message, Throwable cause) {
        super(message, cause);
    }
}
