// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import io.github.codingox.nats.exception.NatsSerializationException;
import io.nats.client.Message;
import org.springframework.util.StringUtils;

/**
 * {@link ResponderErrorHandler} 默认实现。
 * <p>
 * 默认关闭 {@code includeErrorMessage}，避免未知异常的堆栈、SQL 或内部路径泄露给上游调用方；
 * 反序列化与参数校验异常映射为 {@link ResponderError#CODE_INVALID_REQUEST}，其余异常统一映射为
 * {@link ResponderError#CODE_INTERNAL_ERROR}。
 */
public class DefaultResponderErrorHandler implements ResponderErrorHandler {

    private static final String DEFAULT_INVALID_MESSAGE = "Invalid request";
    private static final String DEFAULT_INTERNAL_MESSAGE = "Internal error";

    private final boolean includeErrorMessage;

    public DefaultResponderErrorHandler(boolean includeErrorMessage) {
        this.includeErrorMessage = includeErrorMessage;
    }

    @Override
    public ResponderError handleError(String subject, Message message, Throwable cause) {
        if (cause instanceof NatsSerializationException || cause instanceof IllegalArgumentException) {
            String errorMessage = resolveMessage(cause, DEFAULT_INVALID_MESSAGE);
            return ResponderError.of(ResponderError.CODE_INVALID_REQUEST, errorMessage);
        }
        String errorMessage = resolveMessage(cause, DEFAULT_INTERNAL_MESSAGE);
        return ResponderError.of(ResponderError.CODE_INTERNAL_ERROR, errorMessage);
    }

    private String resolveMessage(Throwable cause, String defaultMessage) {
        if (includeErrorMessage && cause != null && StringUtils.hasText(cause.getMessage())) {
            return cause.getMessage();
        }
        return defaultMessage;
    }
}
