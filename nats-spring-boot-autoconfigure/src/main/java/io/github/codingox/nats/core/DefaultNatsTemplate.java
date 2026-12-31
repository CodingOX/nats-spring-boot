// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.github.codingox.nats.exception.NatsConnectionException;
import io.github.codingox.nats.exception.NatsNoRespondersException;
import io.github.codingox.nats.exception.NatsRemoteException;
import io.github.codingox.nats.exception.NatsRequestException;
import io.github.codingox.nats.exception.NatsRequestTimeoutException;
import io.github.codingox.nats.exception.NatsSerializationException;
import io.github.codingox.nats.jetstream.support.NatsSubjectMatcher;
import io.nats.client.Connection;
import io.nats.client.JetStreamStatusException;
import io.nats.client.Message;
import io.nats.client.impl.Headers;
import io.nats.client.support.NatsRequestCompletableFuture;
import io.nats.client.support.Status;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.core.ResolvableType;
import org.springframework.lang.Nullable;

/**
 * {@link NatsTemplate} 默认实现。
 * <p>
 * 负责 Core NATS 同步/异步发布、Request-Reply 泛型解码、超时与无在线响应端异常区分，
 * 以及跨语言错误回包协议（方案 C：{@code X-Error-Code} Header + UTF-8 受限长度 Body）解码。
 */
public class DefaultNatsTemplate implements NatsTemplate {

    private static final byte[] EMPTY_BYTES = new byte[0];

    private final Connection connection;
    private final NatsMessageCodec codec;
    private final Duration defaultRequestTimeout;
    private final NatsMetricsRecorder metricsRecorder;

    public DefaultNatsTemplate(
            Connection connection,
            NatsMessageCodec codec,
            Duration defaultRequestTimeout) {
        this(connection, codec, defaultRequestTimeout, NatsMetricsRecorder.noop());
    }

    public DefaultNatsTemplate(
            Connection connection,
            NatsMessageCodec codec,
            Duration defaultRequestTimeout,
            @Nullable NatsMetricsRecorder metricsRecorder) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.codec = Objects.requireNonNull(codec, "codec must not be null");
        this.defaultRequestTimeout = validatePositiveDuration(defaultRequestTimeout, "defaultRequestTimeout");
        this.metricsRecorder = metricsRecorder != null ? metricsRecorder : NatsMetricsRecorder.noop();
    }

    @Override
    public void publish(String subject, @Nullable Object payload) {
        publish(subject, payload, null);
    }

    @Override
    public void publish(String subject, @Nullable Object payload, @Nullable Headers headers) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            NatsSubjectMatcher.validateSubject(subject, false);
            byte[] body = encodePayload(payload);
            Headers headersCopy = copyHeadersIfPresent(headers);
            try {
                if (headersCopy != null) {
                    connection.publish(subject, headersCopy, body);
                } else {
                    connection.publish(subject, body);
                }
            } catch (IllegalStateException ex) {
                throw new NatsConnectionException(
                        "Failed to publish NATS message to subject '" + subject + "': " + ex.getMessage(), ex);
            }
            outcome = "success";
        } finally {
            metricsRecorder.recordCorePublish(outcome, System.nanoTime() - startNanos);
        }
    }

    @Override
    @Nullable
    public <T> T request(String subject, @Nullable Object payload, Class<T> responseType) {
        return request(subject, payload, responseType, null);
    }

    @Override
    @Nullable
    public <T> T request(String subject, @Nullable Object payload, Class<T> responseType,
                         @Nullable RequestOptions options) {
        Objects.requireNonNull(responseType, "responseType must not be null");
        return awaitRequest(requestAsync(subject, payload, responseType, options));
    }

    @Override
    @Nullable
    public <T> T request(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType) {
        return request(subject, payload, responseType, null);
    }

    @Override
    @Nullable
    public <T> T request(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType,
                         @Nullable RequestOptions options) {
        Objects.requireNonNull(responseType, "responseType must not be null");
        return awaitRequest(requestAsync(subject, payload, responseType, options));
    }

    @Override
    public <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, Class<T> responseType) {
        return requestAsync(subject, payload, responseType, null);
    }

    @Override
    public <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, Class<T> responseType,
                                                 @Nullable RequestOptions options) {
        Objects.requireNonNull(responseType, "responseType must not be null");
        return doRequestAsync(subject, payload, ResolvableType.forClass(responseType), options);
    }

    @Override
    public <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload,
                                                 ParameterizedTypeReference<T> responseType) {
        return requestAsync(subject, payload, responseType, null);
    }

    @Override
    public <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload,
                                                 ParameterizedTypeReference<T> responseType,
                                                 @Nullable RequestOptions options) {
        Objects.requireNonNull(responseType, "responseType must not be null");
        return doRequestAsync(subject, payload, ResolvableType.forType(responseType.getType()), options);
    }

    private <T> CompletableFuture<T> doRequestAsync(
            String subject,
            @Nullable Object payload,
            ResolvableType targetType,
            @Nullable RequestOptions options) {
        long startNanos = System.nanoTime();
        AtomicBoolean recorded = new AtomicBoolean(false);
        Duration effectiveTimeout;
        Headers headersCopy;
        byte[] body;
        try {
            NatsSubjectMatcher.validateSubject(subject, false);
            effectiveTimeout = resolveTimeout(options);
            headersCopy = options != null ? copyHeadersIfPresent(options.headers()) : null;
            body = encodePayload(payload);
        } catch (Throwable ex) {
            recordRequestOnce(recorded, startNanos, "error");
            throw ex;
        }

        CompletableFuture<Message> rawFuture;
        try {
            rawFuture = connection.requestWithTimeout(subject, headersCopy, body, effectiveTimeout);
        } catch (IllegalStateException ex) {
            recordRequestOnce(recorded, startNanos, "error");
            return CompletableFuture.failedFuture(new NatsConnectionException(
                    "Failed to send NATS request to subject '" + subject + "': " + ex.getMessage(), ex));
        } catch (Throwable ex) {
            recordRequestOnce(recorded, startNanos, "error");
            throw ex;
        }

        CompletableFuture<T> result = new CompletableFuture<>();
        // 在独立派生 Future 上挂载 orTimeout，确保超时时可真实调用 rawFuture.cancel(false)
        // 触发 jnats 的 lambda$requestFutureInternal$15 立即 unsubscribe 临时 inbox，避免短超时场景等待 5s 才清理。
        CompletableFuture<Message> relay = new CompletableFuture<>();
        rawFuture.whenComplete((message, error) -> {
            if (error != null) {
                relay.completeExceptionally(error);
            } else {
                relay.complete(message);
            }
        });
        relay.orTimeout(effectiveTimeout.toNanos(), TimeUnit.NANOSECONDS)
                .whenComplete((message, error) -> {
                    if (error != null) {
                        Throwable unwrapped = unwrapCompletionError(error);
                        if (unwrapped instanceof TimeoutException) {
                            rawFuture.cancel(false);
                        }
                        RuntimeException translated = translateRequestFailure(subject, effectiveTimeout, rawFuture, unwrapped);
                        recordRequestOnce(recorded, startNanos, classifyRequestOutcome(translated));
                        result.completeExceptionally(translated);
                        return;
                    }
                    try {
                        T decoded = decodeResponse(subject, message, effectiveTimeout, targetType);
                        recordRequestOnce(recorded, startNanos, "success");
                        result.complete(decoded);
                    } catch (Throwable decodeError) {
                        recordRequestOnce(recorded, startNanos, classifyRequestOutcome(decodeError));
                        result.completeExceptionally(decodeError);
                    }
                });
        // 当外部调用方直接取消返回的 Future 时，优先记录 cancelled 并同步取消 relay 定时器与底层请求 Future
        result.whenComplete((ignored, error) -> {
            if (result.isCancelled()) {
                recordRequestOnce(recorded, startNanos, "cancelled");
                relay.cancel(false);
                rawFuture.cancel(false);
            }
        });
        return result;
    }

    private void recordRequestOnce(AtomicBoolean recorded, long startNanos, String outcome) {
        if (recorded.compareAndSet(false, true)) {
            metricsRecorder.recordCoreRequest(outcome, System.nanoTime() - startNanos);
        }
    }

    private static String classifyRequestOutcome(Throwable error) {
        if (error instanceof NatsRequestTimeoutException) {
            return "timeout";
        }
        if (error instanceof NatsNoRespondersException) {
            return "no_responders";
        }
        if (error instanceof NatsRemoteException) {
            return "remote_error";
        }
        if (error instanceof CancellationException) {
            return "cancelled";
        }
        return "error";
    }

    private static Throwable unwrapCompletionError(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    /**
     * 将底层 Future 异常精确翻译为领域异常：严格区分超时、503 No Responders 与连接关闭。
     */
    private static RuntimeException translateRequestFailure(
            String subject,
            Duration timeout,
            CompletableFuture<Message> rawFuture,
            Throwable cause) {
        if (cause instanceof TimeoutException) {
            return new NatsRequestTimeoutException(subject, timeout, cause);
        }
        if (cause instanceof CancellationException) {
            if (rawFuture instanceof NatsRequestCompletableFuture natsFuture) {
                if (natsFuture.wasCancelledTimedOut()) {
                    return new NatsRequestTimeoutException(subject, timeout, cause);
                }
                if (natsFuture.wasCancelledClosing()) {
                    return new NatsConnectionException(
                            "NATS connection closing while awaiting reply on subject '" + subject + "'", cause);
                }
            }
            // jnats 默认 CancelAction.CANCEL 下收到 503 No Responders 会直接 cancel(true)
            return new NatsNoRespondersException(subject, cause);
        }
        if (cause instanceof JetStreamStatusException statusEx
                && statusEx.getStatus() != null
                && statusEx.getStatus().isNoResponders()) {
            return new NatsNoRespondersException(subject, statusEx);
        }
        if (cause instanceof RuntimeException runtimeException) {
            return runtimeException;
        }
        return new NatsRequestException(
                "NATS request failed on subject '" + subject + "': " + cause.getMessage(), cause);
    }

    @Nullable
    private <T> T awaitRequest(CompletableFuture<T> future) {
        try {
            return future.get();
        } catch (InterruptedException ex) {
            future.cancel(false);
            Thread.currentThread().interrupt();
            throw new NatsRequestException("Interrupted while waiting for NATS response", ex);
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new NatsRequestException(
                    cause != null ? cause.getMessage() : "NATS request execution failed", cause);
        }
    }

    @SuppressWarnings("unchecked")
    @Nullable
    private <T> T decodeResponse(
            String subject,
            @Nullable Message message,
            Duration effectiveTimeout,
            ResolvableType targetType) {
        if (message == null) {
            throw new NatsRequestTimeoutException(subject, effectiveTimeout);
        }
        byte[] data = message.getData() != null ? message.getData() : EMPTY_BYTES;
        // 最高优先级：跨语言错误回包协议（方案 C），携带 X-Error-Code 一律不进入正常 DTO 反序列化
        if (message.hasHeaders() && message.getHeaders() != null) {
            Headers responseHeaders = message.getHeaders();
            String errorCode = extractErrorCode(responseHeaders);
            if (errorCode != null) {
                String errorMessage = decodeBoundedUtf8(data, ResponderError.MAX_ERROR_MESSAGE_BYTES);
                throw new NatsRemoteException(subject, errorCode, errorMessage, deepCopyHeaders(responseHeaders, true));
            }
        }
        // 兼容外部 Connection 启用 reportNoResponders() 或服务端返回其他状态消息的场景
        if (message.isStatusMessage()) {
            Status status = message.getStatus();
            if (status != null) {
                if (status.isNoResponders()) {
                    throw new NatsNoRespondersException(subject);
                }
                if (status.getCode() == Status.REQUEST_TIMEOUT_CODE) {
                    throw new NatsRequestTimeoutException(subject, effectiveTimeout);
                }
                throw new NatsRequestException(
                        "NATS status response on subject '" + subject + "': " + status.getMessageWithCode());
            }
        }
        Class<?> rawClass = targetType.resolve();
        // 空响应体处理矩阵：Void 始终返回 null；byte[] 返回空数组；String 返回 ""；其余 DTO/泛型抛序列化异常
        if (rawClass == Void.class || rawClass == void.class) {
            return null;
        }
        if (data.length == 0) {
            if (rawClass == byte[].class) {
                return (T) EMPTY_BYTES;
            }
            if (rawClass == String.class) {
                return (T) "";
            }
            throw new NatsSerializationException(
                    "NATS 响应载荷为空字节数组，无法反序列化为目标类型 " + targetType);
        }
        return (T) codec.decode(data, targetType);
    }

    /**
     * 读取错误码响应头（优先精确匹配 {@code X-Error-Code}，回退大小写不敏感匹配以兼容跨语言客户端）。
     */
    @Nullable
    private static String extractErrorCode(Headers headers) {
        String exact = headers.getFirst(ResponderError.HEADER_ERROR_CODE);
        if (exact != null && !exact.isBlank()) {
            return exact;
        }
        List<String> ignoreCase = headers.getIgnoreCase(ResponderError.HEADER_ERROR_CODE);
        if (ignoreCase != null) {
            for (String candidate : ignoreCase) {
                if (candidate != null && !candidate.isBlank()) {
                    return candidate;
                }
            }
        }
        return null;
    }

    /**
     * 按最大字节数受限解码 UTF-8 文本，若截断点落在多字节字符中间则向前退回至完整字符边界，避免产生 {@code U+FFFD} 乱码。
     */
    private static String decodeBoundedUtf8(byte[] data, int maxBytes) {
        if (data.length == 0 || maxBytes <= 0) {
            return "";
        }
        if (data.length <= maxBytes) {
            return new String(data, StandardCharsets.UTF_8);
        }
        int end = maxBytes;
        // 仅当截断点紧跟一个 UTF-8 续字节（10xxxxxx）时，说明可能切断了多字节字符，需回溯到起始字节判定完整性
        if ((data[end] & 0xC0) == 0x80) {
            int leadIndex = end - 1;
            int continuationCount = 0;
            while (leadIndex >= 0 && (data[leadIndex] & 0xC0) == 0x80 && continuationCount < 3) {
                leadIndex--;
                continuationCount++;
            }
            if (leadIndex >= 0) {
                int leadByte = data[leadIndex] & 0xFF;
                int expectedLen = utf8SequenceLength(leadByte);
                if (expectedLen > 0 && leadIndex + expectedLen > end) {
                    end = leadIndex;
                }
            }
        }
        return new String(data, 0, end, StandardCharsets.UTF_8);
    }

    private static int utf8SequenceLength(int leadByte) {
        if ((leadByte & 0xE0) == 0xC0) {
            return 2;
        }
        if ((leadByte & 0xF0) == 0xE0) {
            return 3;
        }
        if ((leadByte & 0xF8) == 0xF0) {
            return 4;
        }
        return 1;
    }

    private Duration resolveTimeout(@Nullable RequestOptions options) {
        if (options != null && options.timeout() != null) {
            return validatePositiveDuration(options.timeout(), "options.timeout");
        }
        return defaultRequestTimeout;
    }

    private byte[] encodePayload(@Nullable Object payload) {
        byte[] encoded = codec.encode(payload);
        return encoded != null ? encoded : EMPTY_BYTES;
    }

    /**
     * 对调用方传入的可变 {@link Headers} 做深拷贝，避免发送期间被外部修改引发竞态。
     * <p>
     * 注意：{@code jnats} 的 {@code new Headers(Headers)} 仅浅拷贝 {@code valuesMap}，
     * 共享各 key 对应的 {@code List<String>}；调用 {@code add(existingKey, ...)} 会原地篡改副本并破坏 {@code dataLength}。
     */
    @Nullable
    private static Headers copyHeadersIfPresent(@Nullable Headers headers) {
        if (headers == null || headers.isEmpty()) {
            return null;
        }
        return deepCopyHeaders(headers, false);
    }

    private static Headers deepCopyHeaders(Headers source, boolean readOnly) {
        Headers copy = new Headers();
        source.entrySet().forEach(entry -> {
            if (entry.getValue() != null && !entry.getValue().isEmpty()) {
                copy.put(entry.getKey(), entry.getValue());
            }
        });
        return readOnly ? new Headers(copy, true) : copy;
    }

    private static Duration validatePositiveDuration(@Nullable Duration duration, String name) {
        if (duration == null || duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException(name + " must be a positive duration: " + duration);
        }
        return duration;
    }
}
