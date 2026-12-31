// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import io.nats.client.api.ConsumerConfiguration;

/**
 * 新建 JetStream Consumer 时的底层 {@link ConsumerConfiguration.Builder} 定制扩展点。
 * <p>
 * 允许注册多个 Bean（按 Spring {@code @Order} 顺序依次执行），
 * 仅在 {@code CREATE_IF_ABSENT} 且服务端尚不存在该 Consumer 时触发；已有 Consumer 绝不调用。
 * 所有定制器执行完毕后，Starter 会强制复检 Pull、Explicit ACK 与 Filter Subject 等核心语义约束。
 * <p>
 * <b>jnats 行为警示：</b>jnats 2.27.0 的 {@code ConsumerConfiguration.Builder.maxDeliver}
 * 会将 {@code <= 0}（含 {@code 0} 与 {@code -2}）静默归一化为 {@code -1}（无限重投），
 * 定制器应避免传入 {@code 0} 或 {@code < -1}，以免意外开启无限重投。
 */
@FunctionalInterface
public interface JetStreamConsumerCustomizer {

    void customize(String listenerId, String stream, String durable, ConsumerConfiguration.Builder builder);
}
