// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.annotation;

/**
 * JetStream 消息确认模式。
 */
public enum AckMode {

    /**
     * 自动确认：业务方法正常完成（含异步 CompletableFuture 成功完成）后由 Starter 自动 ACK；
     * 抛出异常时交由 JetStreamFailureHandler 决定退避重投或终止。
     */
    AUTO,

    /**
     * 手动确认：由业务方法通过注入的 JetStreamAcknowledgment 或原生 Message 自行确认。
     */
    MANUAL
}
