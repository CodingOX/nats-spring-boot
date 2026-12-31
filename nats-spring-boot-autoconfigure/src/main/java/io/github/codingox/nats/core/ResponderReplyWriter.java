// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.codingox.nats.codec.NatsMessageCodec;
import io.nats.client.Connection;
import io.nats.client.Message;
import io.nats.client.impl.Headers;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.lang.Nullable;

/**
 * {@code @NatsResponder} 方案 C 响应与错误回包写入器。
 * <p>
 * 强制保障：
 * <ul>
 *     <li>成功响应为 {@code null} 时发送空字节数组；</li>
 *     <li>过载与停机拒绝立即回包 {@code X-Error-Code: SERVICE_UNAVAILABLE} 与 UTF-8 描述；</li>
 *     <li>{@code extraHeaders} 深拷贝时严格校验可见 ASCII 字符并禁止覆盖 {@code X-Error-Code}；</li>
 *     <li>当 {@link ResponderErrorHandler} 抛异常、返回 {@code null}、{@code extraHeaders} 含非法字符
 *     或回包构建/发送抛错时，二次兜底发送纯 ASCII {@code INTERNAL_ERROR} / {@code "Internal error"}，
 *     绝不让调用方干等超时。</li>
 * </ul>
 */
public class ResponderReplyWriter {

    private static final Log log = LogFactory.getLog(ResponderReplyWriter.class);
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final byte[] DEFAULT_INTERNAL_ERROR_BODY = "Internal error".getBytes(StandardCharsets.UTF_8);
    private static final byte[] OVERLOADED_BODY = "Service overloaded".getBytes(StandardCharsets.UTF_8);

    private final Connection connection;
    private final NatsMessageCodec codec;
    private final ResponderErrorHandler errorHandler;

    public ResponderReplyWriter(
            Connection connection,
            NatsMessageCodec codec,
            ResponderErrorHandler errorHandler) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.codec = Objects.requireNonNull(codec, "codec must not be null");
        this.errorHandler = Objects.requireNonNull(errorHandler, "errorHandler must not be null");
    }

    /**
     * 发送正常业务响应；{@code payload} 为 {@code null} 时发送空字节数组。
     */
    public void writeSuccess(String replyTo, @Nullable Object payload) {
        byte[] body = payload == null ? EMPTY_BYTES : encodePayload(payload);
        connection.publish(replyTo, body);
    }

    /**
     * 队列满时立即回包 {@code SERVICE_UNAVAILABLE}，避免调用方干等超时。
     */
    public void writeOverloaded(String replyTo) {
        publishFixedError(replyTo, ResponderError.CODE_SERVICE_UNAVAILABLE, OVERLOADED_BODY);
    }

    /**
     * 优雅停机清理未开始执行的排队请求时立即回包 {@code SERVICE_UNAVAILABLE}。
     */
    public void writeServiceUnavailable(String replyTo, String message) {
        byte[] body = message != null ? message.getBytes(StandardCharsets.UTF_8) : EMPTY_BYTES;
        publishFixedError(replyTo, ResponderError.CODE_SERVICE_UNAVAILABLE, body);
    }

    /**
     * 经 {@link ResponderErrorHandler} 映射异常并按方案 C 发送错误回包；任一步骤失败则兜底纯 ASCII {@code INTERNAL_ERROR}。
     */
    public void writeError(String subject, Message requestMessage, String replyTo, Throwable cause) {
        try {
            ResponderError error = errorHandler.handleError(subject, requestMessage, cause);
            if (error == null) {
                throw new IllegalStateException("ResponderErrorHandler returned null ResponderError");
            }
            Headers headers = buildSafeErrorHeaders(error);
            byte[] body = error.errorMessage() != null
                    ? error.errorMessage().getBytes(StandardCharsets.UTF_8)
                    : EMPTY_BYTES;
            connection.publish(replyTo, headers, body);
        } catch (Throwable replyEx) {
            log.error("构建或发送 Responder 错误回包失败（subject=" + subject
                    + "），已降级为纯 ASCII INTERNAL_ERROR 回包", replyEx);
            publishFixedError(replyTo, ResponderError.CODE_INTERNAL_ERROR, DEFAULT_INTERNAL_ERROR_BODY);
        }
    }

    private byte[] encodePayload(Object payload) {
        byte[] encoded = codec.encode(payload);
        return encoded != null ? encoded : EMPTY_BYTES;
    }

    private Headers buildSafeErrorHeaders(ResponderError error) {
        Headers headers = new Headers();
        boolean hasContentType = false;

        Headers extra = error.extraHeaders();
        if (extra != null && !extra.isEmpty()) {
            for (Map.Entry<String, List<String>> entry : extra.entrySet()) {
                String key = entry.getKey();
                validateHeaderKey(key);
                // 禁止 extraHeaders 覆盖主错误码头（大小写不敏感）
                if (ResponderError.HEADER_ERROR_CODE.equalsIgnoreCase(key)) {
                    continue;
                }
                boolean isContentType = ResponderError.HEADER_CONTENT_TYPE.equalsIgnoreCase(key);
                List<String> values = entry.getValue();
                if (values != null) {
                    for (String value : values) {
                        validateHeaderValue(key, value);
                        headers.add(key, value);
                        if (isContentType) {
                            hasContentType = true;
                        }
                    }
                }
            }
        }

        headers.put(ResponderError.HEADER_ERROR_CODE, error.errorCode());
        if (!hasContentType) {
            headers.put(ResponderError.HEADER_CONTENT_TYPE, ResponderError.ERROR_CONTENT_TYPE);
        }
        return headers;
    }

    private void publishFixedError(String replyTo, String errorCode, byte[] body) {
        Headers headers = new Headers()
                .put(ResponderError.HEADER_ERROR_CODE, errorCode)
                .put(ResponderError.HEADER_CONTENT_TYPE, ResponderError.ERROR_CONTENT_TYPE);
        try {
            connection.publish(replyTo, headers, body);
        } catch (RuntimeException ex) {
            log.warn("发送固定错误回包失败（replyTo=" + replyTo + ", code=" + errorCode + "）", ex);
        }
    }

    private static void validateHeaderKey(String key) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("extraHeaders key must not be null or empty");
        }
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c <= 0x20 || c >= 0x7F || c == ':') {
                throw new IllegalArgumentException("extraHeaders contains illegal header key: " + key);
            }
        }
    }

    private static void validateHeaderValue(String key, @Nullable String value) {
        if (value == null) {
            throw new IllegalArgumentException("extraHeaders value must not be null for key: " + key);
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            // NATS Header value 仅允许可打印 ASCII（0x20..0x7E），严禁 CR/LF/控制字符与非 ASCII
            if (c < 0x20 || c >= 0x7F) {
                throw new IllegalArgumentException(
                        "extraHeaders contains illegal non-ASCII or control character for key: " + key);
            }
        }
    }
}
