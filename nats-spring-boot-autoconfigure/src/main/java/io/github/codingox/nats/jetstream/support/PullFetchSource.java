// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

import io.nats.client.ConsumerContext;
import io.nats.client.FetchConsumeOptions;
import io.nats.client.FetchConsumer;
import io.nats.client.JetStream;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamStatusCheckedException;
import io.nats.client.Message;
import org.springframework.lang.Nullable;

/**
 * JetStream Pull Fetch 抽象接缝，隔离 {@code jnats} 原生 {@link ConsumerContext} 与 {@link FetchConsumer}，
 * 以便容器核心状态机可在纯内存单元测试中确定性验证。
 */
public interface PullFetchSource {

    /**
     * 发起一次有界 Pull Fetch 请求。
     */
    PullBatch openFetch(String stream, String durable, int maxMessages, Duration expiresIn)
            throws IOException, JetStreamApiException;

    /**
     * 失效内部缓存的 {@link ConsumerContext}（在 Consumer 删除、断连或服务端状态变更后调用）。
     */
    void invalidate();

    /**
     * 单次 Pull Fetch 返回的消息批次句柄。
     */
    interface PullBatch extends AutoCloseable {

        @Nullable
        Message nextMessage() throws InterruptedException, JetStreamStatusCheckedException;

        void stop();

        @Override
        void close();
    }

    /**
     * 基于 {@code jnats} {@link JetStream#getConsumerContext(String, String)} 的默认实现。
     * <p>
     * 使用 {@link ReentrantLock} 保护缓存的 {@link ConsumerContext}，避免 JDK 21 虚拟线程 Pinning。
     */
    final class JnatsPullFetchSource implements PullFetchSource {

        private static final long MIN_EXPIRES_MILLIS = 1000L;

        private final JetStream jetStream;
        private final ReentrantLock cacheLock = new ReentrantLock();
        @Nullable
        private ConsumerContext cachedContext;
        @Nullable
        private String cachedStream;
        @Nullable
        private String cachedDurable;

        public JnatsPullFetchSource(JetStream jetStream) {
            this.jetStream = Objects.requireNonNull(jetStream, "jetStream must not be null");
        }

        @Override
        public PullBatch openFetch(String stream, String durable, int maxMessages, Duration expiresIn)
                throws IOException, JetStreamApiException {
            if (expiresIn == null || expiresIn.toMillis() < MIN_EXPIRES_MILLIS) {
                throw new IllegalArgumentException(
                        "Pull fetch expiresIn must be >= " + MIN_EXPIRES_MILLIS + "ms, got: " + expiresIn);
            }
            ConsumerContext context = getOrCreateContext(stream, durable);
            long expiresMillis = expiresIn.toMillis();
            FetchConsumeOptions options = FetchConsumeOptions.builder()
                    .maxMessages(maxMessages)
                    .expiresIn(expiresMillis)
                    .raiseStatusWarnings()
                    .build();
            FetchConsumer fetchConsumer = context.fetch(options);
            return new JnatsPullBatch(fetchConsumer);
        }

        @Override
        public void invalidate() {
            cacheLock.lock();
            try {
                cachedContext = null;
                cachedStream = null;
                cachedDurable = null;
            } finally {
                cacheLock.unlock();
            }
        }

        private ConsumerContext getOrCreateContext(String stream, String durable)
                throws IOException, JetStreamApiException {
            cacheLock.lock();
            try {
                if (cachedContext != null
                        && Objects.equals(cachedStream, stream)
                        && Objects.equals(cachedDurable, durable)) {
                    return cachedContext;
                }
                ConsumerContext created = jetStream.getConsumerContext(stream, durable);
                cachedContext = created;
                cachedStream = stream;
                cachedDurable = durable;
                return created;
            } finally {
                cacheLock.unlock();
            }
        }

        private static final class JnatsPullBatch implements PullBatch {
            private final FetchConsumer delegate;

            private JnatsPullBatch(FetchConsumer delegate) {
                this.delegate = delegate;
            }

            @Override
            @Nullable
            public Message nextMessage() throws InterruptedException, JetStreamStatusCheckedException {
                return delegate.nextMessage();
            }

            @Override
            public void stop() {
                delegate.stop();
            }

            @Override
            public void close() {
                try {
                    delegate.close();
                } catch (Exception ignored) {
                    // FetchConsumer 关闭时连接可能已断开，忽略收尾异常避免掩盖主流程
                }
            }
        }
    }
}
