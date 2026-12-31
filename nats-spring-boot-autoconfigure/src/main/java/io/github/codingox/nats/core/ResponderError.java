package io.github.codingox.nats.core;

import java.util.Objects;

import io.nats.client.impl.Headers;
import org.springframework.lang.Nullable;

/**
 * Core NATS Request-Reply 错误回包契约（首版固定 {@code X-Error-Code} / {@code X-Error-Message}）。
 * <p>
 * 严格避开 NATS 保留命名空间 {@code Nats-}，且默认不回传堆栈与内部敏感细节。
 */
public record ResponderError(
        String errorCode,
        @Nullable String errorMessage,
        @Nullable Headers extraHeaders
) {

    /** 固定错误码响应头 */
    public static final String HEADER_ERROR_CODE = "X-Error-Code";
    /** 固定安全错误描述响应头 */
    public static final String HEADER_ERROR_MESSAGE = "X-Error-Message";

    /** 未知内部异常默认错误码 */
    public static final String CODE_INTERNAL_ERROR = "INTERNAL_ERROR";
    /** 请求反序列化或参数非法错误码 */
    public static final String CODE_INVALID_REQUEST = "INVALID_REQUEST";
    /** 响应端过载拒绝服务错误码 */
    public static final String CODE_SERVICE_UNAVAILABLE = "SERVICE_UNAVAILABLE";

    public ResponderError {
        Objects.requireNonNull(errorCode, "errorCode must not be null");
        if (errorCode.isBlank()) {
            throw new IllegalArgumentException("errorCode must not be blank");
        }
    }

    public static ResponderError of(String errorCode, @Nullable String errorMessage) {
        return new ResponderError(errorCode, errorMessage, null);
    }
}
