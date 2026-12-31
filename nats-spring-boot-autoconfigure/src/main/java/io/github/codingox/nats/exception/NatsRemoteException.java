package io.github.codingox.nats.exception;

import io.nats.client.impl.Headers;
import org.springframework.lang.Nullable;

/**
 * 远端 Responder 明确通过错误协议头（{@code X-Error-Code} / {@code X-Error-Message}）返回业务或服务异常。
 */
public class NatsRemoteException extends NatsRequestException {

    private final String subject;
    private final String errorCode;
    @Nullable
    private final String errorMessage;
    @Nullable
    private final Headers responseHeaders;

    public NatsRemoteException(String subject, String errorCode,
                               @Nullable String errorMessage,
                               @Nullable Headers responseHeaders) {
        super("Remote NATS responder error on subject '" + subject + "' [" + errorCode + "]: "
                + (errorMessage != null ? errorMessage : ""));
        this.subject = subject;
        this.errorCode = errorCode;
        this.errorMessage = errorMessage;
        this.responseHeaders = responseHeaders;
    }

    public String getSubject() {
        return subject;
    }

    public String getErrorCode() {
        return errorCode;
    }

    @Nullable
    public String getErrorMessage() {
        return errorMessage;
    }

    @Nullable
    public Headers getResponseHeaders() {
        return responseHeaders;
    }
}
