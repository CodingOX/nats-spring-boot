// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.util.concurrent.CompletableFuture;

import io.nats.client.impl.Headers;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.lang.Nullable;

/**
 * Core NATS 发布与请求响应模板（至多一次投递）。
 * <p>
 * 同步与异步请求响应保持 {@code Class<T>} / {@link ParameterizedTypeReference} 2×2 完全对称；
 * 若需要直接操控原始 {@link io.nats.client.Message}，请直接注入 {@link io.nats.client.Connection}。
 */
public interface NatsTemplate {

    // --- 发布（payload 为 null 时发送空字节数组） ---

    void publish(String subject, @Nullable Object payload);

    void publish(String subject, @Nullable Object payload, @Nullable Headers headers);

    // --- 同步请求响应（Class 与 ParameterizedTypeReference 完全对称） ---

    @Nullable
    <T> T request(String subject, @Nullable Object payload, Class<T> responseType);

    @Nullable
    <T> T request(String subject, @Nullable Object payload, Class<T> responseType, @Nullable RequestOptions options);

    @Nullable
    <T> T request(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType);

    @Nullable
    <T> T request(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType,
                  @Nullable RequestOptions options);

    // --- 异步请求响应（与同步方法完全对称） ---

    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, Class<T> responseType);

    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, Class<T> responseType,
                                          @Nullable RequestOptions options);

    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload,
                                          ParameterizedTypeReference<T> responseType);

    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload,
                                          ParameterizedTypeReference<T> responseType, @Nullable RequestOptions options);
}
