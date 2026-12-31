// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import io.nats.client.Options;

/**
 * 底层 {@link io.nats.client.Options.Builder} 定制扩展点。
 * <p>
 * 允许注册多个 Bean（按 Spring {@code @Order} 顺序依次执行），
 * 仅在 Starter 自行创建 {@link io.nats.client.Connection} 时生效；
 * 若定制器抛出异常将直接 Fail-Fast 中断应用启动。
 */
@FunctionalInterface
public interface NatsConnectionOptionsCustomizer {

    void customize(Options.Builder builder);
}
