// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.listener.support;

/**
 * 监听方法调用模式，供 Core NATS（M3）与 JetStream（M5）共享同一套签名校验与参数/返回值适配逻辑。
 */
public enum ListenerInvocationMode {
    /** {@code @NatsListener}：仅允许 {@code void} 或 {@code CompletableFuture<Void>}，禁止 JetStream 参数 */
    CORE_LISTENER,
    /** {@code @NatsResponder}：允许 {@code void}、任意对象 {@code T} 或 {@code CompletableFuture<T>}，禁止 JetStream 参数 */
    CORE_RESPONDER,
    /** {@code @JetStreamListener(ackMode = AUTO)}：允许 {@code void} 或 {@code CompletableFuture<Void>}，禁止注入确认句柄 */
    JETSTREAM_AUTO,
    /** {@code @JetStreamListener(ackMode = MANUAL)}：仅允许 {@code void}，且须注入确认句柄或原生 {@code Message} */
    JETSTREAM_MANUAL
}
