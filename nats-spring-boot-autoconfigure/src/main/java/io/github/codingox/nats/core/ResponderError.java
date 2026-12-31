// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.util.Objects;

import io.nats.client.impl.Headers;
import org.springframework.lang.Nullable;

/**
 * Core NATS Request-Reply 错误回包契约（首版固定 {@code X-Error-Code} Header + UTF-8 Body）。
 * <p>
 * 严格避开 NATS 保留命名空间 {@code Nats-}；由于 NATS Header 值仅允许可见 ASCII 字符，
 * {@code errorCode} 写入 {@code X-Error-Code} Header（强制校验可见 ASCII），
 * {@code errorMessage} 以 {@code text/plain; charset=utf-8} 写入响应 Body，天然支持中文与多语言互通。
 */
public record ResponderError(
        String errorCode,
        @Nullable String errorMessage,
        @Nullable Headers extraHeaders
) {

    /** 固定错误码响应头（仅允许可见 ASCII 非空白字符） */
    public static final String HEADER_ERROR_CODE = "X-Error-Code";
    /** 错误体内容类型响应头 */
    public static final String HEADER_CONTENT_TYPE = "Content-Type";
    /** 默认纯文本 UTF-8 错误体 Content-Type */
    public static final String ERROR_CONTENT_TYPE = "text/plain; charset=utf-8";
    /** 客户端读取错误描述 Body 的默认最大字节数，防止异常大载荷占满内存或日志 */
    public static final int MAX_ERROR_MESSAGE_BYTES = 4096;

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
        // 严格校验可见 ASCII 非空白字符（0x21..0x7E），避免写入 NATS Header 时触发二次异常
        for (int i = 0; i < errorCode.length(); i++) {
            char c = errorCode.charAt(i);
            if (c <= 0x20 || c >= 0x7F) {
                throw new IllegalArgumentException(
                        "errorCode must contain only visible ASCII non-whitespace characters: " + errorCode);
            }
        }
    }

    public static ResponderError of(String errorCode, @Nullable String errorMessage) {
        return new ResponderError(errorCode, errorMessage, null);
    }
}
