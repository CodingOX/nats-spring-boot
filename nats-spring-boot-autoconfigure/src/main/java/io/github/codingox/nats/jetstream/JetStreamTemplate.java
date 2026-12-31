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
