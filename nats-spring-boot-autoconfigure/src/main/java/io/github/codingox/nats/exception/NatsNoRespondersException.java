// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.exception;

/**
 * 目标 Subject 上没有在线的 Responder（对应 NATS 服务端 503 No Responders）。
 */
public class NatsNoRespondersException extends NatsRequestException {

    private final String subject;

    public NatsNoRespondersException(String subject) {
        super("No responders available for NATS subject '" + subject + "'");
        this.subject = subject;
    }

    public NatsNoRespondersException(String subject, Throwable cause) {
        super("No responders available for NATS subject '" + subject + "'", cause);
        this.subject = subject;
    }

    public String getSubject() {
        return subject;
    }
}
