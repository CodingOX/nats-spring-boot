// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.util.concurrent.CompletableFuture;

import io.nats.client.PublishOptions;
import io.nats.client.api.PublishAck;
import io.nats.client.impl.Headers;
import org.springframework.lang.Nullable;

/**
 * JetStream 持久化发布模板。
 * <p>
 * 直接复用原生 {@link PublishAck}、{@link Headers} 与 {@link PublishOptions}，
 * 避免维护逐字段复制的冗余包装类；同时将防重 {@code messageId}（映射 {@code Nats-Msg-Id}）作为快捷重载暴露。
 * <p>
 * <b>超时归属契约：</b>
 * <ul>
 *     <li>调用 {@code publish(subject, payload)}、{@code publish(subject, payload, messageId)}
 *     或传入 {@code options == null}（及其异步重载）时，自动应用全局 {@code nats.jetstream.publish-timeout}（默认 5s）；</li>
 *     <li>显式传入原生 {@link PublishOptions} 时，完全尊重调用方传入的原生对象（包含
 *     {@code PublishOptions.builder().build()} 自带的 jnats 默认 2s {@code streamTimeout}），不做猜测覆盖。</li>
 * </ul>
 */
public interface JetStreamTemplate {

    // --- 同步发布 ---

    PublishAck publish(String subject, @Nullable Object payload);

    PublishAck publish(String subject, @Nullable Object payload, String messageId);

    PublishAck publish(String subject, @Nullable Object payload,
                       @Nullable Headers headers, @Nullable PublishOptions options);

    // --- 异步发布（与同步方法完全对称） ---

    CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload);

    CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload, String messageId);

    CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload,
                                               @Nullable Headers headers, @Nullable PublishOptions options);
}
