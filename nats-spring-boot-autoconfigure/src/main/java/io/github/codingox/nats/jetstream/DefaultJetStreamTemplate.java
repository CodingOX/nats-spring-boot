// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.github.codingox.nats.exception.JetStreamException;
import io.github.codingox.nats.exception.NatsException;
import io.github.codingox.nats.jetstream.support.NatsSubjectMatcher;
import io.nats.client.JetStream;
import io.nats.client.JetStreamApiException;
import io.nats.client.PublishOptions;
import io.nats.client.api.PublishAck;
import io.nats.client.impl.Headers;
import io.nats.client.support.NatsJetStreamConstants;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * {@link JetStreamTemplate} 默认实现。
 * <p>
 * 负责发布参数校验、{@code Nats-Msg-Id} 冲突检测、默认发布超时应用、{@link Headers} 防御性深拷贝，
 * 以及弥补 jnats 2.27.0 异步发布未自动强制 {@code streamTimeout} 的行为差异。
 */
public class DefaultJetStreamTemplate implements JetStreamTemplate {

    private final JetStream jetStream;
    private final NatsMessageCodec codec;
    private final Duration defaultPublishTimeout;
    private final NatsMetricsRecorder metricsRecorder;

    public DefaultJetStreamTemplate(JetStream jetStream,
                                    NatsMessageCodec codec,
                                    Duration defaultPublishTimeout) {
        this(jetStream, codec, defaultPublishTimeout, NatsMetricsRecorder.noop());
    }

    public DefaultJetStreamTemplate(JetStream jetStream,
                                    NatsMessageCodec codec,
                                    Duration defaultPublishTimeout,
                                    @Nullable NatsMetricsRecorder metricsRecorder) {
        if (jetStream == null) {
            throw new IllegalArgumentException("jetStream must not be null");
        }
        if (codec == null) {
            throw new IllegalArgumentException("codec must not be null");
        }
        if (defaultPublishTimeout == null
                || defaultPublishTimeout.isZero()
                || defaultPublishTimeout.isNegative()) {
            throw new IllegalArgumentException("defaultPublishTimeout must be positive");
        }
        this.jetStream = jetStream;
        this.codec = codec;
        this.defaultPublishTimeout = defaultPublishTimeout;
        this.metricsRecorder = metricsRecorder != null ? metricsRecorder : NatsMetricsRecorder.noop();
    }

    @Override
    public PublishAck publish(String subject, @Nullable Object payload) {
        return publish(subject, payload, null, null);
    }

    @Override
    public PublishAck publish(String subject, @Nullable Object payload, String messageId) {
        return publish(subject, payload, null, buildMessageIdOptions(messageId));
    }

    @Override
    public PublishAck publish(String subject, @Nullable Object payload,
                              @Nullable Headers headers, @Nullable PublishOptions options) {
        long startNanos = System.nanoTime();
        String outcome = "error";
        try {
            PreparedPublish prepared = prepare(subject, payload, headers, options);
            PublishAck ack = jetStream.publish(subject, prepared.headers(), prepared.data(), prepared.options());
            outcome = "success";
            return ack;
        } catch (IOException | JetStreamApiException ex) {
            outcome = isTimeoutCause(ex) ? "timeout" : "error";
            throw new JetStreamException(
                    "Failed to publish message to JetStream subject '" + subject + "'", ex);
        } catch (Throwable ex) {
            outcome = isTimeoutCause(ex) ? "timeout" : "error";
            throw ex;
        } finally {
            metricsRecorder.recordJetStreamPublish(outcome, System.nanoTime() - startNanos);
        }
    }

    @Override
    public CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload) {
        return publishAsync(subject, payload, null, null);
    }

    @Override
    public CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload, String messageId) {
        return publishAsync(subject, payload, null, buildMessageIdOptions(messageId));
    }

    @Override
    public CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload,
                                                      @Nullable Headers headers, @Nullable PublishOptions options) {
        long startNanos = System.nanoTime();
        AtomicBoolean recorded = new AtomicBoolean(false);
        PreparedPublish prepared;
        CompletableFuture<PublishAck> rawFuture;
        try {
            prepared = prepare(subject, payload, headers, options);
            rawFuture = jetStream.publishAsync(
                    subject, prepared.headers(), prepared.data(), prepared.options());
        } catch (Throwable ex) {
            recordPublishOnce(recorded, startNanos, isTimeoutCause(ex) ? "timeout" : "error");
            throw ex;
        }
        if (rawFuture == null) {
            recordPublishOnce(recorded, startNanos, "success");
            return CompletableFuture.completedFuture(null);
        }

        // jnats 2.27.0 publishAsyncInternal 不会自动强制 PublishOptions.streamTimeout，需在派生阶段显式附加超时
        Duration timeout = prepared.options().getStreamTimeout();
        CompletableFuture<PublishAck> timedStage = applyTimeout(rawFuture, timeout);
        CompletableFuture<PublishAck> result = new CompletableFuture<>();
        timedStage.whenComplete((ack, throwable) -> {
            if (throwable == null) {
                recordPublishOnce(recorded, startNanos, "success");
                result.complete(ack);
                return;
            }
            Throwable cause = unwrap(throwable);
            if (cause instanceof TimeoutException || isTimeoutCause(cause)) {
                recordPublishOnce(recorded, startNanos, "timeout");
                // 仅能取消 jnats 返回的外层 thenCompose 阶段，不会反向传播到源头 NatsRequestCompletableFuture
                // （底层挂起 inbox 由连接默认清理窗口或迟到回包回收）
                rawFuture.cancel(false);
                result.completeExceptionally(new JetStreamException(
                        "JetStream async publish timed out after " + timeout
                                + " for subject '" + subject + "'", cause));
            } else if (cause instanceof NatsException natsException) {
                recordPublishOnce(recorded, startNanos, "error");
                result.completeExceptionally(natsException);
            } else {
                recordPublishOnce(recorded, startNanos, "error");
                result.completeExceptionally(new JetStreamException(
                        "Failed to publish message asynchronously to JetStream subject '" + subject + "'", cause));
            }
        });
        return result;
    }

    private void recordPublishOnce(AtomicBoolean recorded, long startNanos, String outcome) {
        if (recorded.compareAndSet(false, true)) {
            metricsRecorder.recordJetStreamPublish(outcome, System.nanoTime() - startNanos);
        }
    }

    private static boolean isTimeoutCause(@Nullable Throwable throwable) {
        Throwable current = throwable;
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        while (current != null && visited.add(current)) {
            if (current instanceof TimeoutException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private PublishOptions buildMessageIdOptions(String messageId) {
        if (!StringUtils.hasText(messageId)) {
            throw new IllegalArgumentException("messageId must not be blank");
        }
        return PublishOptions.builder()
                .messageId(messageId)
                .streamTimeout(defaultPublishTimeout)
                .build();
    }

    private PreparedPublish prepare(String subject, @Nullable Object payload,
                                    @Nullable Headers headers, @Nullable PublishOptions options) {
        NatsSubjectMatcher.validateSubject(subject, false);
        // 禁止同时通过 Headers 与 PublishOptions 指定消息去重 ID（忽略大小写，空列表会被 copyHeaders 丢弃故不误报）
        if (options != null && StringUtils.hasText(options.getMessageId()) && headers != null) {
            List<String> msgIdValues = headers.getIgnoreCase(NatsJetStreamConstants.MSG_ID_HDR);
            if (msgIdValues != null && !msgIdValues.isEmpty()) {
                throw new IllegalArgumentException(
                        "Conflicting message ID: cannot specify both header '"
                                + NatsJetStreamConstants.MSG_ID_HDR
                                + "' and PublishOptions.messageId");
            }
        }
        // 显式传入 PublishOptions 时原样透传，仅在 null 时注入全局默认发布超时
        PublishOptions effectiveOptions = (options != null)
                ? options
                : PublishOptions.builder().streamTimeout(defaultPublishTimeout).build();
        Headers copiedHeaders = copyHeaders(headers);
        byte[] data = codec.encode(payload);
        return new PreparedPublish(copiedHeaders, data, effectiveOptions);
    }

    /**
     * 对可变 {@link Headers} 执行防御性深拷贝，避免调用方或 jnats {@code mergePublishOptions} 相互污染。
     */
    @Nullable
    private static Headers copyHeaders(@Nullable Headers source) {
        if (source == null) {
            return null;
        }
        Headers copy = new Headers();
        source.forEach((key, values) -> {
            if (values != null && !values.isEmpty()) {
                copy.put(key, new ArrayList<>(values));
            }
        });
        return copy;
    }

    private static CompletableFuture<PublishAck> applyTimeout(CompletableFuture<PublishAck> rawFuture,
                                                              @Nullable Duration timeout) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            return rawFuture;
        }
        try {
            long nanos = timeout.toNanos();
            return rawFuture.thenApply(Function.identity()).orTimeout(nanos, TimeUnit.NANOSECONDS);
        } catch (ArithmeticException overflow) {
            // 超出 Long.MAX_VALUE 纳秒（约 292 年）视为实际上不超时，避免溢出报错
            return rawFuture;
        }
    }

    private static Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        int depth = 0;
        while (current != null && visited.add(current) && depth++ < 32) {
            Throwable cause = current.getCause();
            if (cause == null) {
                break;
            }
            if (current instanceof CompletionException || current instanceof ExecutionException) {
                current = cause;
                continue;
            }
            // jnats publishAsync 会将 IOException / JetStreamApiException 包在精确 RuntimeException 中，此处剥离以暴露真实根因
            if (current.getClass() == RuntimeException.class
                    && (cause instanceof IOException || cause instanceof JetStreamApiException)) {
                current = cause;
                continue;
            }
            break;
        }
        return current;
    }

    private record PreparedPublish(@Nullable Headers headers, byte[] data, PublishOptions options) {
    }
}
