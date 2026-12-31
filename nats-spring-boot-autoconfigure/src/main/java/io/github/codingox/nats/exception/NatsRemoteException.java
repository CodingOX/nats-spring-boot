// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.exception;

import io.nats.client.impl.Headers;
import org.springframework.lang.Nullable;

/**
 * 远端 Responder 明确通过错误回包协议（{@code X-Error-Code} Header + UTF-8 错误描述 Body）返回业务或服务异常。
 * <p>
 * 当响应携带 {@code X-Error-Code} 时，客户端按受限长度读取 UTF-8 Body 作为 {@code errorMessage}，
 * 不再进入正常响应 DTO 的反序列化流程。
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
