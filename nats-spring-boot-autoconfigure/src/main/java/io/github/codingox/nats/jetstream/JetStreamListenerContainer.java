// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import io.github.codingox.nats.annotation.AckMode;
import io.github.codingox.nats.jetstream.support.DefaultJetStreamAcknowledgment;
import io.github.codingox.nats.jetstream.support.EffectiveAckWindowCalculator;
import io.github.codingox.nats.jetstream.support.PullCreditLedger;
import io.github.codingox.nats.jetstream.support.PullFetchSource;
import io.github.codingox.nats.listener.support.ManagedListenerContainer;
import io.github.codingox.nats.listener.support.NatsListenerMethodInvoker;
import io.nats.client.Connection;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamStatusCheckedException;
import io.nats.client.JetStreamStatusException;
import io.nats.client.Message;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.impl.NatsJetStreamMetaData;
import io.nats.client.support.Status;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * JetStream 可靠 Pull 消费容器。
 * <p>
 * 核心状态机与并发不变量（全链路使用 {@link ReentrantLock} + {@link Condition} 与原子状态机，避免虚拟线程 Pinning）：
 * <ul>
 *     <li>通过 {@link PullCreditLedger} 严格执行 {@code prefetch = 执行中 + 本地缓冲 + 在途 Pull 额度}；</li>
 *     <li>每次 {@link #start()} 创建独立 {@link Session}，支持安全的 {@code start -> stop -> start} 重启；</li>
 *     <li>{@code AUTO} 模式每条消息绑定独立的 {@code ACTIVE -> COMPLETED | REVOKED} 原子守卫，
 *     并在续期达到 {@code max-duration} 或停机宽限超时后撤销确认资格，彻底杜绝迟到 ACK；</li>
 *     <li>{@code MANUAL} 模式强制单次终态确认语义，入参反序列化失败自动 {@code term()}，
 *     业务未确认或已确认后抛错绝不自动 ACK 或重复确认；</li>
 *     <li>所有定时续期与超时撤销回调均卸载到虚拟线程执行，绝不阻塞共享调度线程 {@code sharedTimer}；</li>
 *     <li>优雅停机区分非最后投递（立即 {@code nak()}）与最后投递（严禁主动 {@code nak()}，纳入宽限期执行，
 *     耗尽则放弃且不 ACK/NAK 并输出结构化 ERROR 日志）。</li>
 * </ul>
 */
public class JetStreamListenerContainer implements ManagedListenerContainer {

    private static final Log log = LogFactory.getLog(JetStreamListenerContainer.class);

    private static final Duration DEFAULT_FETCH_EXPIRES = Duration.ofSeconds(2);
    private static final Duration MIN_FETCH_EXPIRES = Duration.ofSeconds(1);
    private static final long INITIAL_BACKOFF_MILLIS = 100L;
    private static final long MAX_BACKOFF_MILLIS = 2000L;
    private static final int ERR_CONSUMER_NOT_FOUND = 10014;
    private static final int ERR_STREAM_NOT_FOUND = 10059;

    private enum LifecycleState {
        STOPPED,
        RUNNING,
        STOPPING
    }

    private enum DeliveryState {
        ACTIVE,
        COMPLETED,
        REVOKED
    }

    private final String id;
    private final JetStreamResourceSpec spec;
    private final JetStreamBinding initialBinding;
    private final AckMode ackMode;
    private final boolean autoStartup;
    private final int concurrency;
    private final int prefetch;
    private final boolean autoInProgressEnabled;
    private final Duration autoInProgressMaxDuration;
    private final Duration defaultStopTimeout;
    private final Connection connection;
    private final JetStreamResourceManager resourceManager;
    private final PullFetchSource pullFetchSource;
    private final NatsListenerMethodInvoker invoker;
    private final JetStreamFailureHandler failureHandler;
    private final DefaultJetStreamFailureHandler fallbackFailureHandler;
    private final ScheduledExecutorService sharedTimer;

    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final Condition stoppedCondition = lifecycleLock.newCondition();
    private volatile LifecycleState state = LifecycleState.STOPPED;
    @Nullable
    private Session activeSession;
    private boolean initialBindingConsumed;

    public JetStreamListenerContainer(
            String id,
            JetStreamResourceSpec spec,
            JetStreamBinding initialBinding,
            AckMode ackMode,
            boolean autoStartup,
            int concurrency,
            int prefetch,
            boolean autoInProgressEnabled,
            Duration autoInProgressMaxDuration,
            Duration defaultStopTimeout,
            Connection connection,
            JetStreamResourceManager resourceManager,
            PullFetchSource pullFetchSource,
            NatsListenerMethodInvoker invoker,
            JetStreamFailureHandler failureHandler,
            DefaultJetStreamFailureHandler fallbackFailureHandler,
            ScheduledExecutorService sharedTimer) {
        if (!StringUtils.hasText(id)) {
            throw new IllegalArgumentException("id must not be blank");
        }
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1, got: " + concurrency);
        }
        if (prefetch < concurrency) {
            throw new IllegalArgumentException(
                    "prefetch (" + prefetch + ") must be >= concurrency (" + concurrency + ")");
        }
        if (autoInProgressEnabled && (autoInProgressMaxDuration == null
                || autoInProgressMaxDuration.isZero()
                || autoInProgressMaxDuration.isNegative())) {
            throw new IllegalArgumentException(
                    "autoInProgressMaxDuration must be positive when autoInProgressEnabled is true");
        }
        if (defaultStopTimeout == null || defaultStopTimeout.isZero() || defaultStopTimeout.isNegative()) {
            throw new IllegalArgumentException("defaultStopTimeout must be a positive duration");
        }
        this.id = id;
        this.spec = Objects.requireNonNull(spec, "spec must not be null");
        this.initialBinding = Objects.requireNonNull(initialBinding, "initialBinding must not be null");
        this.ackMode = Objects.requireNonNull(ackMode, "ackMode must not be null");
        this.autoStartup = autoStartup;
        this.concurrency = concurrency;
        this.prefetch = prefetch;
        this.autoInProgressEnabled = autoInProgressEnabled;
        this.autoInProgressMaxDuration = autoInProgressMaxDuration;
        this.defaultStopTimeout = defaultStopTimeout;
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.resourceManager = Objects.requireNonNull(resourceManager, "resourceManager must not be null");
        this.pullFetchSource = Objects.requireNonNull(pullFetchSource, "pullFetchSource must not be null");
        this.invoker = Objects.requireNonNull(invoker, "invoker must not be null");
        this.failureHandler = Objects.requireNonNull(failureHandler, "failureHandler must not be null");
        this.fallbackFailureHandler = Objects.requireNonNull(fallbackFailureHandler,
                "fallbackFailureHandler must not be null");
        this.sharedTimer = Objects.requireNonNull(sharedTimer, "sharedTimer must not be null");
    }

    @Override
    public String getId() {
        return id;
    }

    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    @Override
    public boolean isRunning() {
        return state == LifecycleState.RUNNING;
    }

    @Override
    public boolean isStopping() {
        return state == LifecycleState.STOPPING;
    }

    @Override
    public void start() {
        lifecycleLock.lock();
        try {
            if (state == LifecycleState.RUNNING) {
                return;
            }
            if (state == LifecycleState.STOPPING) {
                throw new IllegalStateException(
                        "JetStream listener container '" + id + "' is currently stopping; retry start after stop completes");
            }

            JetStreamBinding binding;
            if (!initialBindingConsumed) {
                binding = initialBinding;
                initialBindingConsumed = true;
            } else {
                // 重启时重新绑定资源，确保 Consumer 配置快照最新且满足自动续期安全窗口要求
                binding = resourceManager.bind(spec);
                if (ackMode == AckMode.AUTO && autoInProgressEnabled) {
                    EffectiveAckWindowCalculator.validateForAutoInProgress(
                            id, binding.stream(), binding.durable(),
                            binding.consumerInfo().getConsumerConfiguration());
                }
            }

            pullFetchSource.invalidate();
            Session session = new Session(binding, concurrency, prefetch, id);
            this.activeSession = session;
            this.state = LifecycleState.RUNNING;

            Thread pullThread = Thread.ofVirtual()
                    .name("nats-js-pull-" + id)
                    .start(() -> runPullLoop(session));
            session.pullThread = pullThread;
        } finally {
            lifecycleLock.unlock();
        }
    }

    @Override
    public void stop(Duration timeout) {
        Duration effectiveTimeout = (timeout != null && !timeout.isZero() && !timeout.isNegative())
                ? timeout
                : defaultStopTimeout;
        long deadlineNanos = System.nanoTime() + effectiveTimeout.toNanos();

        Session sessionToStop;
        lifecycleLock.lock();
        try {
            if (state == LifecycleState.STOPPED) {
                return;
            }
            if (state == LifecycleState.STOPPING) {
                // 并发 stop() 阻塞等待正在进行的优雅停机收尾或截止时间到期
                awaitStoppedLocked(deadlineNanos);
                return;
            }
            sessionToStop = this.activeSession;
            this.state = LifecycleState.STOPPING;
        } finally {
            lifecycleLock.unlock();
        }

        try {
            if (sessionToStop != null) {
                shutdownSession(sessionToStop, deadlineNanos);
            }
        } finally {
            lifecycleLock.lock();
            try {
                this.activeSession = null;
                this.state = LifecycleState.STOPPED;
                stoppedCondition.signalAll();
            } finally {
                lifecycleLock.unlock();
            }
        }
    }

    private void awaitStoppedLocked(long deadlineNanos) {
        boolean interrupted = false;
        while (state == LifecycleState.STOPPING) {
            long remaining = deadlineNanos - System.nanoTime();
            if (remaining <= 0L) {
                break;
            }
            try {
                stoppedCondition.awaitNanos(remaining);
            } catch (InterruptedException ex) {
                interrupted = true;
                break;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void shutdownSession(Session session, long deadlineNanos) {
        List<Message> bufferedToNak = new ArrayList<>();
        // 在同一把锁内关闭接收并分流本地缓冲消息，消除与入队/派发的竞态
        session.queueLock.lock();
        try {
            session.accepting = false;
            Message buffered;
            while ((buffered = session.pendingQueue.poll()) != null) {
                if (isLastDelivery(session, buffered)) {
                    // 最后一次投递严禁主动 nak()，转入宽限期队列优先执行
                    session.shutdownLastDeliveryQueue.add(buffered);
                } else {
                    bufferedToNak.add(buffered);
                }
            }
        } finally {
            session.queueLock.unlock();
        }

        session.ledger.stop();
        PullFetchSource.PullBatch fetch = session.activeFetch.get();
        if (fetch != null) {
            try {
                fetch.stop();
            } catch (RuntimeException ex) {
                log.debug("停止 JetStream FetchBatch 时发生异常: id='" + id + "'", ex);
            }
        }

        Thread pullThread = session.pullThread;
        if (pullThread != null) {
            pullThread.interrupt();
        }

        for (Message msg : bufferedToNak) {
            nakSafely(session, msg, "graceful-shutdown");
            session.ledger.onBufferedMessageDiscarded();
        }

        // 若有可用并发槽位，立即派发刚转入 shutdownLastDeliveryQueue 的最后投递消息
        tryDispatch(session);

        // 等待在途任务及宽限期最后投递队列排空
        awaitSessionDrain(session, deadlineNanos);

        if (pullThread != null) {
            long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMillis > 0L) {
                try {
                    pullThread.join(remainingMillis);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        // join() 期间 pullThread 可能在网络边界刚返回最后投递消息并入队/派发，若仍有宽限时间则补做一次排水等待
        if (System.nanoTime() < deadlineNanos) {
            tryDispatch(session);
            awaitSessionDrain(session, deadlineNanos);
        }

        List<Message> droppedLastDeliveries = new ArrayList<>();
        session.queueLock.lock();
        try {
            session.graceExpired = true;
            Message unstarted;
            while ((unstarted = session.shutdownLastDeliveryQueue.poll()) != null) {
                droppedLastDeliveries.add(unstarted);
            }
        } finally {
            session.queueLock.unlock();
        }

        for (Message dropped : droppedLastDeliveries) {
            log.error("JetStream listener '" + id + "' graceful shutdown deadline expired; "
                    + "dropping unstarted final-delivery message WITHOUT ack/nak "
                    + "(stream='" + session.stream + "', durable='" + session.durable
                    + "', streamSequence=" + streamSequenceOf(dropped)
                    + ", deliveredCount=" + deliveredCountOf(dropped) + ")");
            session.ledger.onBufferedMessageDiscarded();
        }

        List<TrackedDelivery> expiredInFlight = new ArrayList<>(session.activeDeliveries);
        int revokedCount = 0;
        for (TrackedDelivery delivery : expiredInFlight) {
            if (delivery.onShutdownExpired()) {
                revokedCount++;
            }
        }
        if (revokedCount > 0) {
            log.warn("JetStream listener '" + id + "' graceful shutdown deadline expired with "
                    + revokedCount + " unfinished in-flight message(s); revoked acknowledgment eligibility "
                    + "(stream='" + session.stream + "', durable='" + session.durable + "')");
        }

        session.executor.shutdown();
        try {
            if (!session.executor.awaitTermination(500, TimeUnit.MILLISECONDS)) {
                session.executor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            session.executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private void awaitSessionDrain(Session session, long deadlineNanos) {
        boolean interrupted = false;
        session.queueLock.lock();
        try {
            while (session.inFlightCount > 0 || !session.shutdownLastDeliveryQueue.isEmpty()) {
                long remaining = deadlineNanos - System.nanoTime();
                if (remaining <= 0L) {
                    break;
                }
                try {
                    session.idleCondition.awaitNanos(remaining);
                } catch (InterruptedException ex) {
                    interrupted = true;
                    break;
                }
            }
        } finally {
            session.queueLock.unlock();
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void markStoppedOnConnectionClosed(Session session) {
        boolean transitioned = false;
        lifecycleLock.lock();
        try {
            // 仅当本会话仍处于 RUNNING 时收敛为 STOPPED，避免与并发 stop() 的 STOPPING 收尾流程竞态
            if (this.activeSession == session && this.state == LifecycleState.RUNNING) {
                session.queueLock.lock();
                try {
                    session.accepting = false;
                } finally {
                    session.queueLock.unlock();
                }
                session.ledger.stop();
                this.activeSession = null;
                this.state = LifecycleState.STOPPED;
                stoppedCondition.signalAll();
                transitioned = true;
            }
        } finally {
            lifecycleLock.unlock();
        }
        if (transitioned) {
            // 温和关闭会话执行器，保留已派发在途任务自行收尾，绝不在拉取线程内阻塞互等
            session.executor.shutdown();
        }
    }

    private void runPullLoop(Session session) {
        long backoffMillis = INITIAL_BACKOFF_MILLIS;
        while (session.isAccepting()) {
            Connection.Status status = connection.getStatus();
            if (status == Connection.Status.CLOSED) {
                log.error("JetStream listener '" + id + "' stopping pull loop because NATS connection is CLOSED "
                        + "(stream='" + session.stream + "', durable='" + session.durable + "')");
                markStoppedOnConnectionClosed(session);
                return;
            }
            if (status != Connection.Status.CONNECTED) {
                pullFetchSource.invalidate();
                if (!sleepInterruptibly(backoffMillis, session)) {
                    return;
                }
                backoffMillis = nextBackoff(backoffMillis);
                continue;
            }

            ConsumerConfiguration cfg = session.activeConsumerConfig;
            int maxBatchCap = cfg.getMaxBatch() > 0
                    ? (int) Math.min(cfg.getMaxBatch(), Integer.MAX_VALUE)
                    : 0;
            Duration effectiveExpires = resolveFetchExpires(cfg);

            int batch;
            try {
                batch = session.ledger.awaitPullBatch(maxBatchCap);
            } catch (InterruptedException ex) {
                if (!session.isAccepting()) {
                    return;
                }
                continue;
            }
            if (batch <= 0) {
                return;
            }

            int received = 0;
            PullFetchSource.PullBatch pullBatch = null;
            boolean cleanIteration = false;
            try {
                pullBatch = pullFetchSource.openFetch(session.stream, session.durable, batch, effectiveExpires);
                session.activeFetch.set(pullBatch);
                if (!session.isAccepting()) {
                    pullBatch.stop();
                }

                while (received < batch && session.isAccepting()) {
                    Message msg = pullBatch.nextMessage();
                    if (msg == null) {
                        break;
                    }
                    received++;
                    session.ledger.onMessageReceived();
                    routeReceivedMessage(session, msg);
                }
                cleanIteration = true;
            } catch (InterruptedException ex) {
                if (!session.isAccepting()) {
                    return;
                }
            } catch (JetStreamStatusCheckedException ex) {
                backoffMillis = handleStatusException(session, ex, backoffMillis);
            } catch (JetStreamApiException ex) {
                backoffMillis = handleApiException(session, ex, backoffMillis);
            } catch (IOException | IllegalStateException ex) {
                log.warn("JetStream listener '" + id + "' pull fetch error; invalidating context and backing off "
                        + backoffMillis + "ms (stream='" + session.stream + "', durable='" + session.durable
                        + "'): " + ex.getMessage());
                pullFetchSource.invalidate();
                if (!sleepInterruptibly(backoffMillis, session)) {
                    return;
                }
                backoffMillis = nextBackoff(backoffMillis);
            } catch (RuntimeException ex) {
                log.warn("JetStream listener '" + id + "' unexpected pull error; invalidating context and backing off "
                        + backoffMillis + "ms (stream='" + session.stream + "', durable='" + session.durable
                        + "'): " + ex.getMessage());
                pullFetchSource.invalidate();
                if (!sleepInterruptibly(backoffMillis, session)) {
                    return;
                }
                backoffMillis = nextBackoff(backoffMillis);
            } finally {
                session.activeFetch.set(null);
                if (pullBatch != null) {
                    pullBatch.close();
                }
                int unfulfilled = batch - received;
                if (unfulfilled > 0) {
                    session.ledger.onPullCompleted(unfulfilled);
                }
            }

            if (cleanIteration) {
                backoffMillis = INITIAL_BACKOFF_MILLIS;
            }
        }
    }

    private void routeReceivedMessage(Session session, Message msg) {
        enum Disposition {
            ENQUEUED,
            NAK_NOW,
            DROP_FINAL_EXPIRED
        }

        Disposition disposition;
        session.queueLock.lock();
        try {
            if (session.accepting) {
                session.pendingQueue.add(msg);
                disposition = Disposition.ENQUEUED;
            } else if (!session.graceExpired && isLastDelivery(session, msg)) {
                session.shutdownLastDeliveryQueue.add(msg);
                disposition = Disposition.ENQUEUED;
            } else if (isLastDelivery(session, msg)) {
                disposition = Disposition.DROP_FINAL_EXPIRED;
            } else {
                disposition = Disposition.NAK_NOW;
            }
        } finally {
            session.queueLock.unlock();
        }

        switch (disposition) {
            case ENQUEUED -> tryDispatch(session);
            case NAK_NOW -> {
                nakSafely(session, msg, "shutdown-boundary");
                session.ledger.onBufferedMessageDiscarded();
            }
            case DROP_FINAL_EXPIRED -> {
                log.error("JetStream listener '" + id + "' received final-delivery message after shutdown grace expired; "
                        + "dropping WITHOUT ack/nak (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequenceOf(msg)
                        + ", deliveredCount=" + deliveredCountOf(msg) + ")");
                session.ledger.onBufferedMessageDiscarded();
            }
        }
    }

    private void tryDispatch(Session session) {
        List<Message> toDispatch = null;
        session.queueLock.lock();
        try {
            while (true) {
                Deque<Message> source;
                if (session.accepting) {
                    source = session.pendingQueue;
                } else if (!session.graceExpired) {
                    source = session.shutdownLastDeliveryQueue;
                } else {
                    break;
                }
                if (source.isEmpty()) {
                    break;
                }
                if (!session.ledger.tryAcquireExecutionSlot()) {
                    break;
                }
                Message msg = source.poll();
                if (msg == null) {
                    break;
                }
                session.inFlightCount++;
                if (toDispatch == null) {
                    toDispatch = new ArrayList<>(1);
                }
                toDispatch.add(msg);
            }
        } finally {
            session.queueLock.unlock();
        }

        if (toDispatch == null) {
            return;
        }
        for (Message msg : toDispatch) {
            submitMessage(session, msg);
        }
    }

    private void submitMessage(Session session, Message msg) {
        if (ackMode == AckMode.AUTO) {
            AutoDelivery delivery = new AutoDelivery(session, msg, session.activeConsumerConfig);
            session.activeDeliveries.add(delivery);
            try {
                session.executor.execute(delivery::run);
            } catch (RejectedExecutionException ex) {
                // 仅在极端停机竞态下触发：不 ack，避免误确认；按最后投递规则决定是否 nak
                if (!isLastDelivery(session, msg)) {
                    nakSafely(session, msg, "executor-rejected");
                }
                delivery.releaseSlotOnce();
            }
        } else {
            ManualDelivery delivery = new ManualDelivery(session, msg);
            session.activeDeliveries.add(delivery);
            try {
                session.executor.execute(delivery::run);
            } catch (RejectedExecutionException ex) {
                if (!isLastDelivery(session, msg)) {
                    nakSafely(session, msg, "executor-rejected");
                }
                delivery.releaseSlotOnce();
            }
        }
    }

    private void releaseExecutionSlot(Session session, TrackedDelivery delivery) {
        session.activeDeliveries.remove(delivery);
        session.ledger.onTaskCompleted();

        boolean shouldSignalIdle;
        session.queueLock.lock();
        try {
            session.inFlightCount--;
            shouldSignalIdle = session.inFlightCount == 0 && session.shutdownLastDeliveryQueue.isEmpty();
            if (shouldSignalIdle) {
                session.idleCondition.signalAll();
            }
        } finally {
            session.queueLock.unlock();
        }

        // 任务完成后立即尝试派发后续排队消息（包括停机宽限期内的最后投递消息）
        tryDispatch(session);
    }

    private long handleStatusException(Session session, JetStreamStatusCheckedException ex, long backoffMillis) {
        Status status = ex.getCause() instanceof JetStreamStatusException statusEx
                ? statusEx.getStatus()
                : null;
        int code = status != null ? status.getCode() : -1;
        String statusMsg = status != null && status.getMessage() != null
                ? status.getMessage()
                : ex.getMessage();
        String lower = statusMsg != null ? statusMsg.toLowerCase(Locale.ROOT) : "";

        boolean consumerMissing = (code == 409 && lower.contains("consumer deleted")) || code == 404;
        boolean transientConflict = code == 409
                && (lower.contains("leadership change")
                || lower.contains("server shutdown")
                || lower.contains("exceeded max"));

        if (consumerMissing) {
            log.warn("JetStream listener '" + id + "' detected missing/deleted consumer (status=" + code + " '"
                    + statusMsg + "'); invalidating context and attempting rebind "
                    + "(stream='" + session.stream + "', durable='" + session.durable + "')");
            pullFetchSource.invalidate();
            if (tryRebindConsumer(session)) {
                return INITIAL_BACKOFF_MILLIS;
            }
        } else if (transientConflict) {
            log.warn("JetStream listener '" + id + "' received transient status " + code + " '" + statusMsg
                    + "'; invalidating context and backing off " + backoffMillis + "ms");
            pullFetchSource.invalidate();
        } else {
            log.warn("JetStream listener '" + id + "' received status " + code + " '" + statusMsg
                    + "'; backing off " + backoffMillis + "ms");
            pullFetchSource.invalidate();
        }

        sleepInterruptibly(backoffMillis, session);
        return nextBackoff(backoffMillis);
    }

    private long handleApiException(Session session, JetStreamApiException ex, long backoffMillis) {
        int apiCode = ex.getApiErrorCode();
        pullFetchSource.invalidate();
        if (apiCode == ERR_CONSUMER_NOT_FOUND) {
            log.warn("JetStream listener '" + id + "' hit API 10014 (consumer not found); attempting rebind "
                    + "(stream='" + session.stream + "', durable='" + session.durable + "')");
            if (tryRebindConsumer(session)) {
                return INITIAL_BACKOFF_MILLIS;
            }
        } else if (apiCode == ERR_STREAM_NOT_FOUND) {
            log.warn("JetStream listener '" + id + "' hit API 10059 (stream not found); backing off "
                    + backoffMillis + "ms (stream='" + session.stream + "', durable='" + session.durable + "')");
        } else {
            log.warn("JetStream listener '" + id + "' hit JetStream API error " + apiCode + ": "
                    + ex.getMessage() + "; backing off " + backoffMillis + "ms");
        }
        sleepInterruptibly(backoffMillis, session);
        return nextBackoff(backoffMillis);
    }

    private boolean tryRebindConsumer(Session session) {
        if (!session.isAccepting()) {
            return false;
        }
        try {
            JetStreamBinding rebound = resourceManager.bind(spec);
            ConsumerConfiguration cfg = rebound.consumerInfo().getConsumerConfiguration();
            if (ackMode == AckMode.AUTO && autoInProgressEnabled) {
                EffectiveAckWindowCalculator.validateForAutoInProgress(id, rebound.stream(), rebound.durable(), cfg);
            }
            session.activeConsumerConfig = cfg;
            log.info("JetStream listener '" + id + "' successfully rebound consumer "
                    + "(stream='" + rebound.stream() + "', durable='" + rebound.durable()
                    + "', consumerCreated=" + rebound.consumerCreated() + ")");
            return true;
        } catch (RuntimeException ex) {
            log.warn("JetStream listener '" + id + "' failed to rebind consumer "
                    + "(stream='" + session.stream + "', durable='" + session.durable + "'): " + ex.getMessage());
            return false;
        }
    }

    private boolean isLastDelivery(Session session, Message msg) {
        long effectiveMaxDeliver = session.activeConsumerConfig.getMaxDeliver();
        long deliveredCount = deliveredCountOf(msg);
        return effectiveMaxDeliver > 0 && deliveredCount >= effectiveMaxDeliver;
    }

    private Duration resolveFetchExpires(ConsumerConfiguration cfg) {
        Duration maxExpires = cfg.getMaxExpires();
        if (maxExpires != null && !maxExpires.isZero() && !maxExpires.isNegative()) {
            Duration capped = maxExpires.compareTo(DEFAULT_FETCH_EXPIRES) < 0 ? maxExpires : DEFAULT_FETCH_EXPIRES;
            return capped.compareTo(MIN_FETCH_EXPIRES) < 0 ? MIN_FETCH_EXPIRES : capped;
        }
        return DEFAULT_FETCH_EXPIRES;
    }

    private void nakSafely(Session session, Message msg, String reason) {
        try {
            msg.nak();
        } catch (RuntimeException ex) {
            log.warn("JetStream listener '" + id + "' failed to NAK message (" + reason
                    + ", stream='" + session.stream + "', durable='" + session.durable
                    + "', streamSequence=" + streamSequenceOf(msg) + "): " + ex.getMessage());
        }
    }

    private static boolean sleepInterruptibly(long millis, Session session) {
        if (!session.isAccepting()) {
            return false;
        }
        try {
            Thread.sleep(millis);
            return session.isAccepting();
        } catch (InterruptedException ex) {
            return false;
        }
    }

    private static long nextBackoff(long currentMillis) {
        return Math.min(MAX_BACKOFF_MILLIS, currentMillis * 2L);
    }

    private static long deliveredCountOf(Message msg) {
        NatsJetStreamMetaData meta = msg.metaData();
        return meta != null ? meta.deliveredCount() : 1L;
    }

    private static long streamSequenceOf(Message msg) {
        NatsJetStreamMetaData meta = msg.metaData();
        return meta != null ? meta.streamSequence() : -1L;
    }

    private interface TrackedDelivery {
        boolean onShutdownExpired();
    }

    /**
     * AUTO 模式单条消息的原子生命周期守卫（{@code ACTIVE -> COMPLETED | REVOKED}）。
     */
    private final class AutoDelivery implements TrackedDelivery {
        private final Session session;
        private final Message message;
        private final ConsumerConfiguration consumerConfig;
        private final long streamSequence;
        private final long deliveredCount;

        private final AtomicReference<DeliveryState> deliveryState = new AtomicReference<>(DeliveryState.ACTIVE);
        private final AtomicBoolean slotReleased = new AtomicBoolean(false);
        private final ReentrantLock ackLock = new ReentrantLock();

        @Nullable
        private volatile ScheduledFuture<?> inProgressFuture;
        @Nullable
        private volatile ScheduledFuture<?> maxDurationFuture;
        @Nullable
        private volatile CompletableFuture<?> asyncFuture;
        @Nullable
        private volatile Thread syncWorkerThread;

        private AutoDelivery(Session session, Message message, ConsumerConfiguration consumerConfig) {
            this.session = session;
            this.message = message;
            this.consumerConfig = consumerConfig;
            this.streamSequence = streamSequenceOf(message);
            this.deliveredCount = deliveredCountOf(message);
        }

        void run() {
            if (deliveryState.get() != DeliveryState.ACTIVE) {
                releaseSlotOnce();
                return;
            }
            syncWorkerThread = Thread.currentThread();
            try {
                if (autoInProgressEnabled) {
                    try {
                        scheduleRenewalTimers();
                    } catch (RuntimeException ex) {
                        cancelTimers();
                        deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED);
                        log.error("JetStream listener '" + id
                                + "' failed to schedule auto-in-progress timers; skipping invocation and releasing slot "
                                + "(stream='" + session.stream + "', durable='" + session.durable
                                + "', streamSequence=" + streamSequence
                                + ", deliveredCount=" + deliveredCount + ")", ex);
                        releaseSlotOnce();
                        return;
                    }
                }

                // 调度期间若已因 maxDuration 或停机被撤销，禁止再进入业务方法
                if (deliveryState.get() != DeliveryState.ACTIVE) {
                    cancelTimers();
                    releaseSlotOnce();
                    return;
                }

                CompletableFuture<?> returned = invoker.invoke(
                        message,
                        null,
                        (result, error) -> {
                            if (error != null) {
                                settleFailure(error);
                            } else {
                                settleSuccess();
                            }
                        },
                        null);
                if (returned != null) {
                    this.asyncFuture = returned;
                    // 若 maxDuration / shutdown 已在 invoke() 返回前撤销，立即补一次取消
                    if (deliveryState.get() == DeliveryState.REVOKED && !returned.isDone()) {
                        returned.cancel(true);
                    }
                }
            } finally {
                // 仅在同步调用栈内保留中断目标，防止方法返回异步 Future 后误中断复用的虚拟线程
                syncWorkerThread = null;
            }
        }

        private void scheduleRenewalTimers() {
            Duration maxDur = autoInProgressMaxDuration;
            ScheduledFuture<?> maxFuture = sharedTimer.schedule(
                    () -> Thread.ofVirtual().start(this::onMaxDurationReached),
                    Math.max(1L, maxDur.toNanos()),
                    TimeUnit.NANOSECONDS);
            this.maxDurationFuture = maxFuture;
            if (deliveryState.get() != DeliveryState.ACTIVE) {
                maxFuture.cancel(false);
                return;
            }

            Duration firstInterval = EffectiveAckWindowCalculator.firstRenewalInterval(consumerConfig, deliveredCount);
            scheduleNextInProgress(firstInterval);
        }

        private void scheduleNextInProgress(Duration delay) {
            if (deliveryState.get() != DeliveryState.ACTIVE || session.graceExpired) {
                return;
            }
            ScheduledFuture<?> next = sharedTimer.schedule(
                    () -> Thread.ofVirtual().start(this::performInProgress),
                    Math.max(1L, delay.toNanos()),
                    TimeUnit.NANOSECONDS);
            this.inProgressFuture = next;
            if (deliveryState.get() != DeliveryState.ACTIVE || session.graceExpired) {
                next.cancel(false);
            }
        }

        private void performInProgress() {
            if (deliveryState.get() != DeliveryState.ACTIVE || session.graceExpired) {
                return;
            }
            // 使用 tryLock 非阻塞尝试：若终态 ack/nak/term 已持锁则直接放弃本轮续期
            if (!ackLock.tryLock()) {
                return;
            }
            try {
                if (deliveryState.get() != DeliveryState.ACTIVE) {
                    return;
                }
                message.inProgress();
            } catch (RuntimeException ex) {
                log.warn("JetStream listener '" + id + "' inProgress() renewal failed "
                        + "(stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount
                        + "): " + ex.getMessage());
            } finally {
                ackLock.unlock();
            }

            if (deliveryState.get() == DeliveryState.ACTIVE && !session.graceExpired) {
                Duration nextInterval = EffectiveAckWindowCalculator.subsequentRenewalInterval(
                        consumerConfig, deliveredCount);
                scheduleNextInProgress(nextInterval);
            }
        }

        private void onMaxDurationReached() {
            if (!deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED)) {
                return;
            }
            cancelTimers();
            cancelActiveExecution();
            log.error("JetStream listener '" + id + "' auto-in-progress max-duration (" + autoInProgressMaxDuration
                    + ") reached; revoked acknowledgment eligibility and cancelled execution "
                    + "(stream='" + session.stream + "', durable='" + session.durable
                    + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")");
            releaseSlotOnce();
        }

        @Override
        public boolean onShutdownExpired() {
            if (!deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED)) {
                return false;
            }
            cancelTimers();
            cancelActiveExecution();
            releaseSlotOnce();
            return true;
        }

        private void settleSuccess() {
            if (!deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.COMPLETED)) {
                log.warn("JetStream listener '" + id + "' completed late after acknowledgment eligibility was revoked; "
                        + "skipping ACK (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")");
                releaseSlotOnce();
                return;
            }
            cancelTimers();
            ackLock.lock();
            try {
                message.ack();
            } catch (RuntimeException ex) {
                log.error("JetStream listener '" + id + "' failed to ACK message "
                        + "(stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")", ex);
            } finally {
                ackLock.unlock();
            }
            releaseSlotOnce();
        }

        private void settleFailure(Throwable error) {
            if (!deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.COMPLETED)) {
                log.warn("JetStream listener '" + id + "' failed late after acknowledgment eligibility was revoked; "
                        + "skipping NAK/TERM (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")", error);
                releaseSlotOnce();
                return;
            }
            cancelTimers();

            JetStreamFailureContext ctx = new JetStreamFailureContext(
                    id,
                    session.stream,
                    session.durable,
                    message.getSubject(),
                    streamSequence,
                    deliveredCount,
                    consumerConfig.getMaxDeliver(),
                    message,
                    error);

            FailureAction action = resolveFailureAction(ctx);
            ackLock.lock();
            try {
                executeFailureAction(ctx, action);
            } catch (RuntimeException ex) {
                log.error("JetStream listener '" + id + "' failed to execute failure action " + action
                        + " (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")", ex);
            } finally {
                ackLock.unlock();
            }
            releaseSlotOnce();
        }

        private FailureAction resolveFailureAction(JetStreamFailureContext ctx) {
            try {
                FailureAction action = failureHandler.handleFailure(ctx);
                if (action != null) {
                    return action;
                }
                log.error("JetStreamFailureHandler returned null for listener '" + id
                        + "' (stream='" + ctx.stream() + "', durable='" + ctx.durable()
                        + "', streamSequence=" + ctx.streamSequence() + "); falling back to default action");
            } catch (Throwable ex) {
                log.error("JetStreamFailureHandler threw exception for listener '" + id
                        + "' (stream='" + ctx.stream() + "', durable='" + ctx.durable()
                        + "', streamSequence=" + ctx.streamSequence() + "); falling back to default action", ex);
            }
            return fallbackFailureHandler.fallbackAction(ctx);
        }

        private void executeFailureAction(JetStreamFailureContext ctx, FailureAction action) {
            switch (action.type()) {
                case TERM -> {
                    message.term();
                    log.error("JetStream listener '" + id + "' terminated message "
                            + "(stream='" + ctx.stream() + "', durable='" + ctx.durable()
                            + "', streamSequence=" + ctx.streamSequence()
                            + ", deliveredCount=" + ctx.deliveredCount() + ")", ctx.cause());
                }
                case NAK -> {
                    message.nak();
                    if (ctx.isExhausted()) {
                        log.error("JetStream listener '" + id + "' exhausted maxDeliver=" + ctx.effectiveMaxDeliver()
                                + " and sent NAK (stream='" + ctx.stream() + "', durable='" + ctx.durable()
                                + "', streamSequence=" + ctx.streamSequence()
                                + ", deliveredCount=" + ctx.deliveredCount() + ")", ctx.cause());
                    } else {
                        log.warn("JetStream listener '" + id + "' sent NAK for retry "
                                + "(stream='" + ctx.stream() + "', durable='" + ctx.durable()
                                + "', streamSequence=" + ctx.streamSequence()
                                + ", deliveredCount=" + ctx.deliveredCount() + "): " + ctx.cause().getMessage());
                    }
                }
                case NAK_WITH_DELAY -> {
                    Duration delay = Objects.requireNonNull(action.delay(), "NAK_WITH_DELAY requires positive delay");
                    message.nakWithDelay(delay);
                    log.warn("JetStream listener '" + id + "' scheduled retry in " + delay
                            + " (stream='" + ctx.stream() + "', durable='" + ctx.durable()
                            + "', streamSequence=" + ctx.streamSequence()
                            + ", deliveredCount=" + ctx.deliveredCount()
                            + ", maxDeliver=" + ctx.effectiveMaxDeliver() + "): " + ctx.cause().getMessage());
                }
            }
        }

        private void cancelTimers() {
            ScheduledFuture<?> renewal = this.inProgressFuture;
            if (renewal != null) {
                renewal.cancel(false);
            }
            ScheduledFuture<?> maxFuture = this.maxDurationFuture;
            if (maxFuture != null) {
                maxFuture.cancel(false);
            }
        }

        private void cancelActiveExecution() {
            CompletableFuture<?> future = this.asyncFuture;
            if (future != null && !future.isDone()) {
                future.cancel(true);
            }
            Thread worker = this.syncWorkerThread;
            if (worker != null && worker != Thread.currentThread()) {
                worker.interrupt();
            }
        }

        private void releaseSlotOnce() {
            if (slotReleased.compareAndSet(false, true)) {
                releaseExecutionSlot(session, this);
            }
        }
    }

    /**
     * MANUAL 模式单条消息托管追踪（不自动 ACK，反序列化失败自动 TERM）。
     */
    private final class ManualDelivery implements TrackedDelivery {
        private final Session session;
        private final Message message;
        private final long streamSequence;
        private final long deliveredCount;
        @Nullable
        private final DefaultJetStreamAcknowledgment acknowledgment;
        private final AtomicBoolean revoked = new AtomicBoolean(false);
        private final AtomicBoolean slotReleased = new AtomicBoolean(false);
        @Nullable
        private volatile Thread workerThread;

        private ManualDelivery(Session session, Message message) {
            this.session = session;
            this.message = message;
            this.streamSequence = streamSequenceOf(message);
            this.deliveredCount = deliveredCountOf(message);
            this.acknowledgment = invoker.hasJetStreamAcknowledgment()
                    ? new DefaultJetStreamAcknowledgment(message)
                    : null;
        }

        void run() {
            // 先发布 workerThread 再读 revoked，与 onShutdownExpired() 的先置 revoked 再读 workerThread 构成双向内存屏障
            workerThread = Thread.currentThread();
            try {
                if (revoked.get()) {
                    releaseSlotOnce();
                    return;
                }
                invoker.invoke(
                        message,
                        acknowledgment,
                        (result, error) -> {
                            if (error != null) {
                                // 业务抛错后绝不自动确认或重复确认，交由业务句柄状态与服务端 ackWait 兜底
                                log.error("JetStream MANUAL listener '" + id + "' threw exception "
                                        + "(stream='" + session.stream + "', durable='" + session.durable
                                        + "', streamSequence=" + streamSequence
                                        + ", deliveredCount=" + deliveredCount
                                        + ", acknowledged=" + (acknowledgment != null && acknowledgment.isAcknowledged())
                                        + ")", error);
                            } else if (acknowledgment != null && !acknowledgment.isAcknowledged()) {
                                log.warn("JetStream MANUAL listener '" + id + "' returned without acknowledging message "
                                        + "(stream='" + session.stream + "', durable='" + session.durable
                                        + "', streamSequence=" + streamSequence
                                        + ", deliveredCount=" + deliveredCount + "); NOT auto-acknowledging");
                            }
                            releaseSlotOnce();
                        },
                        argError -> {
                            // 进入业务方法前的反序列化/参数解析失败按不可重试错误执行 term()
                            log.error("JetStream MANUAL listener '" + id
                                    + "' failed to resolve method arguments; sending TERM "
                                    + "(stream='" + session.stream + "', durable='" + session.durable
                                    + "', streamSequence=" + streamSequence
                                    + ", deliveredCount=" + deliveredCount + ")", argError);
                            try {
                                if (acknowledgment != null) {
                                    acknowledgment.term();
                                } else {
                                    message.term();
                                }
                            } catch (RuntimeException ex) {
                                log.error("JetStream MANUAL listener '" + id
                                        + "' failed to TERM message after argument resolution failure "
                                        + "(stream='" + session.stream + "', durable='" + session.durable
                                        + "', streamSequence=" + streamSequence + ")", ex);
                            }
                            releaseSlotOnce();
                        });
            } finally {
                workerThread = null;
            }
        }

        @Override
        public boolean onShutdownExpired() {
            boolean stateChanged = revoked.compareAndSet(false, true);
            boolean ackRevoked = acknowledgment != null && acknowledgment.revoke();
            Thread worker = this.workerThread;
            boolean interrupted = false;
            if (worker != null && worker != Thread.currentThread()) {
                worker.interrupt();
                interrupted = true;
            }
            releaseSlotOnce();
            return stateChanged || ackRevoked || interrupted;
        }

        private void releaseSlotOnce() {
            if (slotReleased.compareAndSet(false, true)) {
                releaseExecutionSlot(session, this);
            }
        }
    }

    /**
     * 单次 {@code start()} 对应的独立运行会话，确保停机与重启之间状态完全隔离。
     */
    private static final class Session {
        final String stream;
        final String durable;
        final PullCreditLedger ledger;
        final ExecutorService executor;
        final ReentrantLock queueLock = new ReentrantLock();
        final Condition idleCondition = queueLock.newCondition();
        final Deque<Message> pendingQueue = new ArrayDeque<>();
        final Deque<Message> shutdownLastDeliveryQueue = new ArrayDeque<>();
        final Set<TrackedDelivery> activeDeliveries = ConcurrentHashMap.newKeySet();
        final AtomicReference<PullFetchSource.PullBatch> activeFetch = new AtomicReference<>();

        volatile ConsumerConfiguration activeConsumerConfig;
        volatile boolean accepting = true;
        volatile boolean graceExpired = false;
        int inFlightCount;
        @Nullable
        volatile Thread pullThread;

        private Session(JetStreamBinding binding, int concurrency, int prefetch, String id) {
            this.stream = binding.stream();
            this.durable = binding.durable();
            this.activeConsumerConfig = binding.consumerInfo().getConsumerConfiguration();
            this.ledger = new PullCreditLedger(concurrency, prefetch);
            this.executor = Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("nats-js-worker-" + id + "-", 0).factory());
        }

        boolean isAccepting() {
            return accepting;
        }
    }
}
