// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.exception;

import java.time.Duration;

/**
 * Request-Reply 请求超时异常。
 * <p>
 * 注意：超时不代表远端 Responder 未执行该请求，请勿对有副作用的操作盲目重试。
 */
public class NatsRequestTimeoutException extends NatsRequestException {

    private final String subject;
    private final Duration timeout;

    public NatsRequestTimeoutException(String subject, Duration timeout) {
        super("NATS request timed out after " + timeout + " on subject '" + subject + "'");
        this.subject = subject;
        this.timeout = timeout;
    }

    public NatsRequestTimeoutException(String subject, Duration timeout, Throwable cause) {
        super("NATS request timed out after " + timeout + " on subject '" + subject + "'", cause);
        this.subject = subject;
        this.timeout = timeout;
    }

    public String getSubject() {
        return subject;
    }

    public Duration getTimeout() {
        return timeout;
    }
}
