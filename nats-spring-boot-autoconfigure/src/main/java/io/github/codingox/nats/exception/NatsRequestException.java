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
