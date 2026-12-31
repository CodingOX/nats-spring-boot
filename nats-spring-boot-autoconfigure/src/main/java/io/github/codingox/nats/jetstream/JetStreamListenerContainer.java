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
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.support.DefaultJetStreamAcknowledgment;
import io.github.codingox.nats.jetstream.support.EffectiveAckWindowCalculator;
import io.github.codingox.nats.jetstream.support.PullCreditLedger;
import io.github.codingox.nats.jetstream.support.PullFetchSource;
import io.github.codingox.nats.listener.support.ManagedListenerContainer;
import io.github.codingox.nats.listener.support.NatsListenerMethodInvoker;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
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
    private static final Duration CREDIT_POLL_TIMEOUT = Duration.ofMillis(200);
    private static final long BUFFERED_NAK_LOCK_BUDGET_NANOS = TimeUnit.MILLISECONDS.toNanos(200);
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

    /**
     * 单条消息在 {@link PullCreditLedger} 中所处的额度阶段，由 {@code Session.queueLock} 严格保护。
     */
    private enum CreditPhase {
        BUFFERED,
        IN_FLIGHT,
        RELEASED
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
    private final NatsMetricsRecorder metricsRecorder;

    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final Condition stoppedCondition = lifecycleLock.newCondition();
    private volatile LifecycleState state = LifecycleState.STOPPED;
    @Nullable
    private Session activeSession;
    @Nullable
    private ExecutorService lingeringExecutor;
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
        this(id, spec, initialBinding, ackMode, autoStartup, concurrency, prefetch,
                autoInProgressEnabled, autoInProgressMaxDuration, defaultStopTimeout,
                connection, resourceManager, pullFetchSource, invoker, failureHandler,
                fallbackFailureHandler, sharedTimer, NatsMetricsRecorder.noop());
    }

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
            ScheduledExecutorService sharedTimer,
            @Nullable NatsMetricsRecorder metricsRecorder) {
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
        validateConsumerFetchExpires(
                id,
                initialBinding.stream(),
                initialBinding.durable(),
                initialBinding.consumerInfo().getConsumerConfiguration());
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
        this.metricsRecorder = metricsRecorder != null ? metricsRecorder : NatsMetricsRecorder.noop();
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
            if (lingeringExecutor != null) {
                if (lingeringExecutor.isTerminated()) {
                    lingeringExecutor = null;
                } else {
                    throw new IllegalStateException(
                            "JetStream listener container '" + id
                                    + "' still has unfinished tasks from a previous session; retry start after they terminate");
                }
            }

            JetStreamBinding binding;
            if (!initialBindingConsumed) {
                binding = initialBinding;
                initialBindingConsumed = true;
            } else {
                // 重启时重新绑定资源，确保 Consumer 配置快照最新且满足自动续期安全窗口与 fetch 最小超时要求
                binding = resourceManager.bind(spec);
                validateConsumerFetchExpires(
                        id,
                        binding.stream(),
                        binding.durable(),
                        binding.consumerInfo().getConsumerConfiguration());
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
                if (sessionToStop != null && !sessionToStop.executor.isTerminated()) {
                    this.lingeringExecutor = sessionToStop.executor;
                } else if (this.lingeringExecutor != null && this.lingeringExecutor.isTerminated()) {
                    this.lingeringExecutor = null;
                }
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
        List<TrackedDelivery> bufferedToNak = new ArrayList<>();
        // 在同一把锁内关闭接收、发布绝对停机截止时间并分流本地缓冲消息，消除与入队/派发及微超期确认的竞态
        session.queueLock.lock();
        try {
            session.shutdownDeadlineNanos = deadlineNanos;
            session.shutdownDeadlineSet = true;
            session.accepting = false;
            TrackedDelivery buffered;
            while ((buffered = session.pendingQueue.poll()) != null) {
                if (isLastDelivery(session, buffered.message())) {
                    // 最后一次投递严禁主动 nak()，保留其既有续期定时器转入宽限期队列优先执行
                    session.shutdownLastDeliveryQueue.add(buffered);
                } else {
                    buffered.setCreditPhase(CreditPhase.RELEASED);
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

        for (TrackedDelivery delivery : bufferedToNak) {
            delivery.dropAndNakSafely("graceful-shutdown", Math.max(0L, deadlineNanos - System.nanoTime()));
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

        List<TrackedDelivery> droppedLastDeliveries = new ArrayList<>();
        List<TrackedDelivery> expiredInFlight;
        session.queueLock.lock();
        try {
            // 在同一临界区内置 graceExpired 并快照 activeDeliveries，杜绝快照后新派发漏撤销
            session.graceExpired = true;
            TrackedDelivery unstarted;
            while ((unstarted = session.shutdownLastDeliveryQueue.poll()) != null) {
                unstarted.setCreditPhase(CreditPhase.RELEASED);
                droppedLastDeliveries.add(unstarted);
            }
            expiredInFlight = new ArrayList<>(session.activeDeliveries);
        } finally {
            session.queueLock.unlock();
        }

        for (TrackedDelivery dropped : droppedLastDeliveries) {
            dropped.cancelBufferedOnDrop();
            Message msg = dropped.message();
            log.error("JetStream listener '" + id + "' graceful shutdown deadline expired; "
                    + "dropping unstarted final-delivery message WITHOUT ack/nak "
                    + "(stream='" + session.stream + "', durable='" + session.durable
                    + "', streamSequence=" + streamSequenceOf(msg)
                    + ", deliveredCount=" + deliveredCountOf(msg) + ")");
            session.ledger.onBufferedMessageDiscarded();
        }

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
        lifecycleLock.lock();
        try {
            // 仅当本会话仍处于 RUNNING 时转入 STOPPING，阻断清理完成前的重叠 start()
            if (this.activeSession != session || this.state != LifecycleState.RUNNING) {
                return;
            }
            this.state = LifecycleState.STOPPING;
        } finally {
            lifecycleLock.unlock();
        }

        try {
            List<TrackedDelivery> bufferedToDrop = new ArrayList<>();
            List<TrackedDelivery> expiredInFlight;
            session.queueLock.lock();
            try {
                session.accepting = false;
                session.graceExpired = true;
                TrackedDelivery queued;
                while ((queued = session.pendingQueue.poll()) != null) {
                    queued.setCreditPhase(CreditPhase.RELEASED);
                    bufferedToDrop.add(queued);
                }
                while ((queued = session.shutdownLastDeliveryQueue.poll()) != null) {
                    queued.setCreditPhase(CreditPhase.RELEASED);
                    bufferedToDrop.add(queued);
                }
                expiredInFlight = new ArrayList<>(session.activeDeliveries);
            } finally {
                session.queueLock.unlock();
            }

            session.ledger.stop();
            PullFetchSource.PullBatch fetch = session.activeFetch.get();
            if (fetch != null) {
                try {
                    fetch.stop();
                } catch (RuntimeException ex) {
                    log.debug("连接关闭清理 FetchBatch 时发生异常: id='" + id + "'", ex);
                }
            }

            // 连接已 CLOSED，直接撤销并停止续期定时器，不发起必然失败的网络 NAK
            for (TrackedDelivery delivery : bufferedToDrop) {
                delivery.cancelBufferedOnDrop();
                session.ledger.onBufferedMessageDiscarded();
            }
            for (TrackedDelivery delivery : expiredInFlight) {
                delivery.onShutdownExpired();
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
        } finally {
            lifecycleLock.lock();
            try {
                if (!session.executor.isTerminated()) {
                    this.lingeringExecutor = session.executor;
                } else if (this.lingeringExecutor != null && this.lingeringExecutor.isTerminated()) {
                    this.lingeringExecutor = null;
                }
                this.activeSession = null;
                this.state = LifecycleState.STOPPED;
                stoppedCondition.signalAll();
            } finally {
                lifecycleLock.unlock();
            }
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

            // Consumer/Stream 缺失或上次重绑失败时，必须重绑并校验成功后才允许继续拉取
            if (session.rebindRequired) {
                pullFetchSource.invalidate();
                if (!tryRebindConsumer(session)) {
                    if (!sleepInterruptibly(backoffMillis, session)) {
                        return;
                    }
                    backoffMillis = nextBackoff(backoffMillis);
                    continue;
                }
                backoffMillis = INITIAL_BACKOFF_MILLIS;
            }

            ConsumerConfiguration cfg = session.activeConsumerConfig;
            int maxBatchCap = cfg.getMaxBatch() > 0
                    ? (int) Math.min(cfg.getMaxBatch(), Integer.MAX_VALUE)
                    : 0;
            Duration effectiveExpires = resolveFetchExpires(cfg);

            int batch;
            try {
                // 限时等待额度，确保满 prefetch 且业务阻塞时也能定期唤醒检查 Connection.Status.CLOSED
                batch = session.ledger.awaitPullBatch(maxBatchCap, CREDIT_POLL_TIMEOUT);
            } catch (InterruptedException ex) {
                if (!session.isAccepting()) {
                    return;
                }
                continue;
            }
            if (batch == 0) {
                return;
            }
            if (batch < 0) {
                continue;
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
            DROP_FINAL_EXPIRED,
            DROP_REVOKED
        }

        // 先做无锁快检，避免停机过期或必 NAK 的消息无谓启动续期定时器
        boolean fastAccepting = session.accepting;
        boolean fastGraceExpired = session.isGraceExpired();
        if (!fastAccepting && (fastGraceExpired || !isLastDelivery(session, msg))) {
            if (isLastDelivery(session, msg)) {
                log.error("JetStream listener '" + id + "' received final-delivery message after shutdown grace expired; "
                        + "dropping WITHOUT ack/nak (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequenceOf(msg)
                        + ", deliveredCount=" + deliveredCountOf(msg) + ")");
            } else {
                nakSafely(session, msg, "shutdown-boundary");
            }
            session.ledger.onBufferedMessageDiscarded();
            return;
        }

        TrackedDelivery delivery;
        if (ackMode == AckMode.AUTO) {
            AutoDelivery autoDelivery = new AutoDelivery(session, msg, session.activeConsumerConfig);
            autoDelivery.setCreditPhase(CreditPhase.BUFFERED);
            if (autoInProgressEnabled) {
                try {
                    autoDelivery.startRenewalTimers();
                } catch (RuntimeException ex) {
                    autoDelivery.cancelBufferedOnDrop();
                    log.error("JetStream listener '" + id
                            + "' failed to schedule auto-in-progress timers; skipping invocation and discarding buffered permit "
                            + "(stream='" + session.stream + "', durable='" + session.durable
                            + "', streamSequence=" + streamSequenceOf(msg)
                            + ", deliveredCount=" + deliveredCountOf(msg) + ")", ex);
                    session.ledger.onBufferedMessageDiscarded();
                    return;
                }
            }
            delivery = autoDelivery;
        } else {
            ManualDelivery manualDelivery = new ManualDelivery(session, msg);
            manualDelivery.setCreditPhase(CreditPhase.BUFFERED);
            delivery = manualDelivery;
        }

        Disposition disposition;
        session.queueLock.lock();
        try {
            // 仅凭自身撤销/超期拦截入队，避免快检后 graceExpired 翻转时误吞非最后投递 NAK 或最后投递 ERROR 日志
            if (delivery.isSelfExpiredOrRevoked()) {
                delivery.setCreditPhase(CreditPhase.RELEASED);
                disposition = Disposition.DROP_REVOKED;
            } else if (session.accepting) {
                session.pendingQueue.add(delivery);
                disposition = Disposition.ENQUEUED;
            } else if (!session.isGraceExpired() && isLastDelivery(session, msg)) {
                session.shutdownLastDeliveryQueue.add(delivery);
                disposition = Disposition.ENQUEUED;
            } else if (isLastDelivery(session, msg)) {
                delivery.setCreditPhase(CreditPhase.RELEASED);
                disposition = Disposition.DROP_FINAL_EXPIRED;
            } else {
                delivery.setCreditPhase(CreditPhase.RELEASED);
                disposition = Disposition.NAK_NOW;
            }
        } finally {
            session.queueLock.unlock();
        }

        switch (disposition) {
            case ENQUEUED -> tryDispatch(session);
            case DROP_REVOKED -> {
                delivery.cancelBufferedOnDrop();
                session.ledger.onBufferedMessageDiscarded();
            }
            case NAK_NOW -> {
                if (connection.getStatus() != Connection.Status.CLOSED) {
                    delivery.dropAndNakSafely("shutdown-boundary", BUFFERED_NAK_LOCK_BUDGET_NANOS);
                } else {
                    delivery.cancelBufferedOnDrop();
                }
                session.ledger.onBufferedMessageDiscarded();
            }
            case DROP_FINAL_EXPIRED -> {
                delivery.cancelBufferedOnDrop();
                log.error("JetStream listener '" + id + "' received final-delivery message after shutdown grace expired; "
                        + "dropping WITHOUT ack/nak (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequenceOf(msg)
                        + ", deliveredCount=" + deliveredCountOf(msg) + ")");
                session.ledger.onBufferedMessageDiscarded();
            }
        }
    }

    private void tryDispatch(Session session) {
        List<TrackedDelivery> toDispatch = null;
        List<TrackedDelivery> expiredBuffered = null;
        session.queueLock.lock();
        try {
            while (true) {
                Deque<TrackedDelivery> source;
                if (session.accepting) {
                    source = session.pendingQueue;
                } else if (!session.isGraceExpired()) {
                    source = session.shutdownLastDeliveryQueue;
                } else {
                    break;
                }
                TrackedDelivery head = source.peek();
                if (head == null) {
                    break;
                }
                if (head.isExpiredOrRevoked()) {
                    source.poll();
                    head.setCreditPhase(CreditPhase.RELEASED);
                    if (expiredBuffered == null) {
                        expiredBuffered = new ArrayList<>(1);
                    }
                    expiredBuffered.add(head);
                    if (session.inFlightCount == 0 && session.shutdownLastDeliveryQueue.isEmpty()) {
                        session.idleCondition.signalAll();
                    }
                    continue;
                }
                if (!session.ledger.tryAcquireExecutionSlot()) {
                    break;
                }
                source.poll();
                // 必须在 queueLock 临界区内原子完成 IN_FLIGHT 切换、计数递增与 activeDeliveries 注册
                head.setCreditPhase(CreditPhase.IN_FLIGHT);
                session.inFlightCount++;
                session.activeDeliveries.add(head);
                if (toDispatch == null) {
                    toDispatch = new ArrayList<>(1);
                }
                toDispatch.add(head);
            }
        } finally {
            session.queueLock.unlock();
        }

        if (expiredBuffered != null) {
            for (TrackedDelivery expired : expiredBuffered) {
                expired.cancelBufferedOnDrop();
                session.ledger.onBufferedMessageDiscarded();
            }
        }

        if (toDispatch == null) {
            return;
        }
        for (TrackedDelivery delivery : toDispatch) {
            submitDelivery(session, delivery);
        }
    }

    private void submitDelivery(Session session, TrackedDelivery delivery) {
        try {
            session.executor.execute(delivery::run);
        } catch (RejectedExecutionException ex) {
            delivery.onSubmitRejected();
        }
    }

    private boolean discardBufferedDelivery(Session session, TrackedDelivery delivery) {
        boolean removed = false;
        session.queueLock.lock();
        try {
            if (delivery.creditPhase() == CreditPhase.BUFFERED) {
                if (session.pendingQueue.remove(delivery) || session.shutdownLastDeliveryQueue.remove(delivery)) {
                    delivery.setCreditPhase(CreditPhase.RELEASED);
                    removed = true;
                    if (session.inFlightCount == 0 && session.shutdownLastDeliveryQueue.isEmpty()) {
                        session.idleCondition.signalAll();
                    }
                }
            }
        } finally {
            session.queueLock.unlock();
        }
        if (removed) {
            session.ledger.onBufferedMessageDiscarded();
        }
        return removed;
    }

    private void releaseExecutionSlot(Session session, TrackedDelivery delivery) {
        session.activeDeliveries.remove(delivery);
        session.ledger.onTaskCompleted();

        boolean shouldSignalIdle;
        session.queueLock.lock();
        try {
            delivery.setCreditPhase(CreditPhase.RELEASED);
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
            session.rebindRequired = true;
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
            session.rebindRequired = true;
            if (tryRebindConsumer(session)) {
                return INITIAL_BACKOFF_MILLIS;
            }
        } else if (apiCode == ERR_STREAM_NOT_FOUND) {
            log.warn("JetStream listener '" + id + "' hit API 10059 (stream not found); backing off "
                    + backoffMillis + "ms (stream='" + session.stream + "', durable='" + session.durable + "')");
            session.rebindRequired = true;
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
            validateConsumerFetchExpires(id, rebound.stream(), rebound.durable(), cfg);
            if (ackMode == AckMode.AUTO && autoInProgressEnabled) {
                EffectiveAckWindowCalculator.validateForAutoInProgress(id, rebound.stream(), rebound.durable(), cfg);
            }
            session.activeConsumerConfig = cfg;
            session.rebindRequired = false;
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

    /**
     * 校验 Consumer 的 {@code maxExpires} 是否满足 {@code jnats} Pull fetch 最小 1s 限制。
     */
    public static void validateConsumerFetchExpires(
            String listenerId,
            String stream,
            String durable,
            ConsumerConfiguration cfg) {
        Duration maxExpires = cfg.getMaxExpires();
        if (maxExpires != null && !maxExpires.isZero() && !maxExpires.isNegative()
                && maxExpires.compareTo(MIN_FETCH_EXPIRES) < 0) {
            throw new NatsConfigurationException(
                    "JetStream listener '" + listenerId + "' (stream='" + stream + "', durable='" + durable
                            + "') has consumer maxExpires=" + maxExpires
                            + ", which is below the minimum jnats pull fetch expires " + MIN_FETCH_EXPIRES
                            + ". Increase consumer maxExpires to >= 1s or leave it unset.");
        }
    }

    private Duration resolveFetchExpires(ConsumerConfiguration cfg) {
        Duration maxExpires = cfg.getMaxExpires();
        if (maxExpires != null && !maxExpires.isZero() && !maxExpires.isNegative()) {
            return maxExpires.compareTo(DEFAULT_FETCH_EXPIRES) < 0 ? maxExpires : DEFAULT_FETCH_EXPIRES;
        }
        return DEFAULT_FETCH_EXPIRES;
    }

    /**
     * 供同包测试确定性等待停机宽限队列完成分流，不暴露到公开 API。
     */
    int getShutdownLastDeliveryQueueSize() {
        Session session;
        lifecycleLock.lock();
        try {
            session = this.activeSession;
        } finally {
            lifecycleLock.unlock();
        }
        if (session == null) {
            return 0;
        }
        session.queueLock.lock();
        try {
            return session.shutdownLastDeliveryQueue.size();
        } finally {
            session.queueLock.unlock();
        }
    }

    private static void cancelFutureAsync(CompletableFuture<?> future) {
        // 异步卸载取消，避免业务挂载在返回 CompletableFuture 上的阻塞回调拖慢停机或超时路径
        Thread.ofVirtual()
                .name("nats-js-cancel")
                .start(() -> {
                    try {
                        future.cancel(true);
                    } catch (Throwable ex) {
                        log.debug("异步取消 JetStream 监听任务 CompletableFuture 时发生异常", ex);
                    }
                });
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
        void run();

        Message message();

        boolean onShutdownExpired();

        void cancelBufferedOnDrop();

        void dropAndNakSafely(String reason, long lockWaitBudgetNanos);

        void onSubmitRejected();

        boolean isExpiredOrRevoked();

        boolean isSelfExpiredOrRevoked();

        CreditPhase creditPhase();

        void setCreditPhase(CreditPhase phase);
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
        private final boolean hasMaxDeadline;
        private final long maxDeadlineNanos;

        private final AtomicReference<DeliveryState> deliveryState = new AtomicReference<>(DeliveryState.ACTIVE);
        private final AtomicBoolean slotReleased = new AtomicBoolean(false);
        private final AtomicBoolean consumeRecorded = new AtomicBoolean(false);
        private final AtomicBoolean ackRecorded = new AtomicBoolean(false);
        private volatile boolean started;
        private volatile long startNanos;
        private final ReentrantLock ackLock = new ReentrantLock();
        private final ReentrantLock timerLock = new ReentrantLock();
        private boolean timersClosed;
        private CreditPhase creditPhase = CreditPhase.IN_FLIGHT;

        @Nullable
        private ScheduledFuture<?> inProgressFuture;
        @Nullable
        private ScheduledFuture<?> maxDurationFuture;
        @Nullable
        private volatile CompletableFuture<?> asyncFuture;
        @Nullable
        private volatile Thread syncWorkerThread;
        @Nullable
        private volatile Thread renewalThread;

        private AutoDelivery(Session session, Message message, ConsumerConfiguration consumerConfig) {
            this.session = session;
            this.message = message;
            this.consumerConfig = consumerConfig;
            this.streamSequence = streamSequenceOf(message);
            this.deliveredCount = deliveredCountOf(message);
            this.hasMaxDeadline = autoInProgressEnabled;
            this.maxDeadlineNanos = autoInProgressEnabled
                    ? System.nanoTime() + Math.max(1L, autoInProgressMaxDuration.toNanos())
                    : 0L;
        }

        @Override
        public Message message() {
            return message;
        }

        @Override
        public CreditPhase creditPhase() {
            return creditPhase;
        }

        @Override
        public void setCreditPhase(CreditPhase phase) {
            this.creditPhase = phase;
        }

        @Override
        public boolean isExpiredOrRevoked() {
            return isSelfExpiredOrRevoked() || session.isGraceExpired();
        }

        @Override
        public boolean isSelfExpiredOrRevoked() {
            return deliveryState.get() != DeliveryState.ACTIVE
                    || (hasMaxDeadline && (System.nanoTime() - maxDeadlineNanos) >= 0L);
        }

        private boolean isDeadlineOrGraceExpired() {
            return session.isGraceExpired()
                    || (hasMaxDeadline && (System.nanoTime() - maxDeadlineNanos) >= 0L);
        }

        void startRenewalTimers() {
            long maxDelayNanos = Math.max(1L, autoInProgressMaxDuration.toNanos());
            timerLock.lock();
            try {
                if (timersClosed || deliveryState.get() != DeliveryState.ACTIVE || session.isGraceExpired()) {
                    return;
                }
                ScheduledFuture<?> maxFuture = sharedTimer.schedule(
                        () -> Thread.ofVirtual().start(this::onMaxDurationReached),
                        maxDelayNanos,
                        TimeUnit.NANOSECONDS);
                this.maxDurationFuture = maxFuture;
                if (timersClosed || deliveryState.get() != DeliveryState.ACTIVE || session.isGraceExpired()) {
                    maxFuture.cancel(false);
                    return;
                }
            } finally {
                timerLock.unlock();
            }

            Duration firstInterval = EffectiveAckWindowCalculator.firstRenewalInterval(consumerConfig, deliveredCount);
            scheduleNextInProgress(firstInterval);
        }

        @Override
        public void run() {
            if (isExpiredOrRevoked()) {
                deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED);
                recordAckOnce("revoked");
                cancelTimers();
                releaseSlotOnce();
                return;
            }
            syncWorkerThread = Thread.currentThread();
            boolean asyncHandedOff = false;
            AtomicBoolean outcomeInvoked = new AtomicBoolean(false);
            try {
                // 先发布 syncWorkerThread 再复核停机/截止时间，构成双向内存屏障
                if (isExpiredOrRevoked()) {
                    deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED);
                    recordAckOnce("revoked");
                    cancelTimers();
                    releaseSlotOnce();
                    return;
                }
                this.startNanos = System.nanoTime();
                this.started = true;

                CompletableFuture<?> returned = invoker.invoke(
                        message,
                        null,
                        (result, error) -> {
                            outcomeInvoked.set(true);
                            if (error != null) {
                                settleFailure(error);
                            } else {
                                settleSuccess();
                            }
                        },
                        null);
                if (returned != null) {
                    asyncHandedOff = true;
                    this.asyncFuture = returned;
                    // 若 maxDuration / shutdown 已在 invoke() 返回前撤销，异步补一次取消
                    if (deliveryState.get() == DeliveryState.REVOKED && !returned.isDone()) {
                        cancelFutureAsync(returned);
                    }
                }
            } finally {
                // 仅在同步调用栈内保留中断目标，防止方法返回异步 Future 后误中断复用的虚拟线程
                syncWorkerThread = null;
                if (!asyncHandedOff && !outcomeInvoked.get()) {
                    cancelTimers();
                    releaseSlotOnce();
                }
            }
        }

        private void scheduleNextInProgress(Duration delay) {
            if (isExpiredOrRevoked()) {
                return;
            }
            timerLock.lock();
            try {
                if (timersClosed || isExpiredOrRevoked()) {
                    return;
                }
                ScheduledFuture<?> next = sharedTimer.schedule(
                        () -> Thread.ofVirtual().start(this::performInProgress),
                        Math.max(1L, delay.toNanos()),
                        TimeUnit.NANOSECONDS);
                this.inProgressFuture = next;
                if (timersClosed || isExpiredOrRevoked()) {
                    next.cancel(false);
                }
            } finally {
                timerLock.unlock();
            }
        }

        private void performInProgress() {
            if (deliveryState.get() != DeliveryState.ACTIVE) {
                return;
            }
            if (isDeadlineOrGraceExpired()) {
                if (!session.isGraceExpired()) {
                    onMaxDurationReached();
                }
                return;
            }
            // 使用 tryLock 非阻塞尝试：若终态 ack/nak/term 已持锁则直接放弃本轮续期
            if (!ackLock.tryLock()) {
                return;
            }
            renewalThread = Thread.currentThread();
            try {
                if (deliveryState.get() != DeliveryState.ACTIVE) {
                    return;
                }
                if (isDeadlineOrGraceExpired()) {
                    return;
                }
                message.inProgress();
            } catch (RuntimeException ex) {
                log.warn("JetStream listener '" + id + "' inProgress() renewal failed "
                        + "(stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount
                        + "): " + ex.getMessage());
            } finally {
                renewalThread = null;
                ackLock.unlock();
            }

            if (deliveryState.get() == DeliveryState.ACTIVE && !isDeadlineOrGraceExpired()) {
                Duration nextInterval = EffectiveAckWindowCalculator.subsequentRenewalInterval(
                        consumerConfig, deliveredCount);
                scheduleNextInProgress(nextInterval);
            }
        }

        private void onMaxDurationReached() {
            if (!deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED)) {
                return;
            }
            recordAckOnce("revoked");
            cancelTimers();
            cancelActiveExecution();
            boolean discardedBuffered = discardBufferedDelivery(session, this);
            log.error("JetStream listener '" + id + "' auto-in-progress max-duration (" + autoInProgressMaxDuration
                    + ") reached; revoked acknowledgment eligibility and cancelled execution "
                    + "(stream='" + session.stream + "', durable='" + session.durable
                    + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount
                    + ", discardedBuffered=" + discardedBuffered + ")");
            // 在途同步业务忽略中断时绝不提前释放执行槽位，避免突破 concurrency 上限；槽位交由业务退出时归还
        }

        @Override
        public boolean onShutdownExpired() {
            if (!deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED)) {
                return false;
            }
            recordAckOnce("revoked");
            if (started) {
                recordConsumeOnce("revoked");
            }
            cancelTimers();
            cancelActiveExecution();
            releaseSlotOnce();
            return true;
        }

        @Override
        public void cancelBufferedOnDrop() {
            deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED);
            cancelTimers();
            Thread rt = this.renewalThread;
            if (rt != null && rt != Thread.currentThread()) {
                rt.interrupt();
            }
        }

        @Override
        public void dropAndNakSafely(String reason, long lockWaitBudgetNanos) {
            cancelBufferedOnDrop();
            // 限时获取 ackLock 与可能已在途执行的 performInProgress() 串行化，超时则跳过 NAK 防卡死停机
            boolean locked;
            try {
                locked = lockWaitBudgetNanos > 0L
                        ? ackLock.tryLock(lockWaitBudgetNanos, TimeUnit.NANOSECONDS)
                        : ackLock.tryLock();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                locked = false;
            }
            if (!locked) {
                log.warn("JetStream listener '" + id + "' skipped buffered NAK (" + reason
                        + ") because ackLock remained busy beyond shutdown budget; relying on server ackWait redelivery "
                        + "(stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")");
                return;
            }
            try {
                nakSafely(session, message, reason);
            } finally {
                ackLock.unlock();
            }
        }

        @Override
        public void onSubmitRejected() {
            if (!session.isGraceExpired() && !isLastDelivery(session, message)) {
                dropAndNakSafely("executor-rejected", BUFFERED_NAK_LOCK_BUDGET_NANOS);
            } else {
                cancelBufferedOnDrop();
            }
            releaseSlotOnce();
        }

        private void settleSuccess() {
            if (isDeadlineOrGraceExpired() || deliveryState.get() != DeliveryState.ACTIVE) {
                if (isDeadlineOrGraceExpired()) {
                    deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED);
                }
                recordAckOnce("revoked");
                recordConsumeOnce("revoked");
                cancelTimers();
                log.warn("JetStream listener '" + id + "' completed late after acknowledgment eligibility was revoked; "
                        + "skipping ACK (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")");
                releaseSlotOnce();
                return;
            }

            boolean completed = false;
            boolean expired = false;
            boolean ackSucceeded = false;
            ackLock.lock();
            try {
                // 在 ackLock 内再次复核截止时间与停机宽限标志后再切换 COMPLETED，防止持锁等待期间越界误确认
                if (isDeadlineOrGraceExpired()) {
                    expired = true;
                    deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED);
                } else if (deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.COMPLETED)) {
                    completed = true;
                    try {
                        message.ack();
                        ackSucceeded = true;
                    } catch (RuntimeException ex) {
                        log.error("JetStream listener '" + id + "' failed to ACK message "
                                + "(stream='" + session.stream + "', durable='" + session.durable
                                + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")", ex);
                    }
                }
            } finally {
                ackLock.unlock();
            }

            if (completed) {
                if (ackSucceeded) {
                    recordAckOnce("ack");
                }
                recordConsumeOnce("success");
                cancelTimers();
            } else {
                recordAckOnce("revoked");
                recordConsumeOnce("revoked");
                if (expired) {
                    cancelTimers();
                }
                log.warn("JetStream listener '" + id + "' completed late after max-duration/shutdown deadline or revocation; "
                        + "skipping ACK (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")");
            }
            releaseSlotOnce();
        }

        private void settleFailure(Throwable error) {
            if (isDeadlineOrGraceExpired() || deliveryState.get() != DeliveryState.ACTIVE) {
                if (isDeadlineOrGraceExpired()) {
                    deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED);
                }
                recordAckOnce("revoked");
                recordConsumeOnce("revoked");
                cancelTimers();
                log.warn("JetStream listener '" + id + "' failed late after acknowledgment eligibility was revoked; "
                        + "skipping NAK/TERM (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")", error);
                releaseSlotOnce();
                return;
            }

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

            // 在转换终态之前调用 failureHandler，避免慢处理器期间提前占用 COMPLETED 而跳过过期复核
            FailureAction action = resolveFailureAction(ctx);

            boolean completed = false;
            boolean expired = false;
            boolean actionSucceeded = false;
            ackLock.lock();
            try {
                if (isDeadlineOrGraceExpired()) {
                    expired = true;
                    deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.REVOKED);
                } else if (deliveryState.compareAndSet(DeliveryState.ACTIVE, DeliveryState.COMPLETED)) {
                    completed = true;
                    try {
                        executeFailureAction(ctx, action);
                        actionSucceeded = true;
                    } catch (RuntimeException ex) {
                        log.error("JetStream listener '" + id + "' failed to execute failure action " + action
                                + " (stream='" + session.stream + "', durable='" + session.durable
                                + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")", ex);
                    }
                }
            } finally {
                ackLock.unlock();
            }

            if (completed) {
                if (actionSucceeded) {
                    recordFailureMetrics(ctx, action);
                }
                recordConsumeOnce("error");
                cancelTimers();
            } else {
                recordAckOnce("revoked");
                recordConsumeOnce("revoked");
                if (expired) {
                    cancelTimers();
                }
                log.warn("JetStream listener '" + id + "' failed late after max-duration/shutdown deadline or revocation; "
                        + "skipping NAK/TERM (stream='" + session.stream + "', durable='" + session.durable
                        + "', streamSequence=" + streamSequence + ", deliveredCount=" + deliveredCount + ")", error);
            }
            releaseSlotOnce();
        }

        private void recordFailureMetrics(JetStreamFailureContext ctx, FailureAction action) {
            switch (action.type()) {
                case TERM -> recordAckOnce("term");
                case NAK -> {
                    recordAckOnce("nak");
                    if (!ctx.isExhausted()) {
                        metricsRecorder.recordJetStreamRetry(id, session.stream, session.durable);
                    }
                }
                case NAK_WITH_DELAY -> {
                    recordAckOnce("nak_delay");
                    metricsRecorder.recordJetStreamRetry(id, session.stream, session.durable);
                }
            }
        }

        private void recordAckOnce(String action) {
            if (ackRecorded.compareAndSet(false, true)) {
                metricsRecorder.recordJetStreamAck(id, session.stream, session.durable, action);
            }
        }

        private void recordConsumeOnce(String outcome) {
            if (consumeRecorded.compareAndSet(false, true)) {
                long elapsed = started ? System.nanoTime() - startNanos : 0L;
                metricsRecorder.recordJetStreamConsume(id, session.stream, session.durable, "auto", outcome, elapsed);
            }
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
            ScheduledFuture<?> renewal;
            ScheduledFuture<?> maxFuture;
            timerLock.lock();
            try {
                timersClosed = true;
                renewal = this.inProgressFuture;
                maxFuture = this.maxDurationFuture;
                this.inProgressFuture = null;
                this.maxDurationFuture = null;
            } finally {
                timerLock.unlock();
            }
            if (renewal != null) {
                renewal.cancel(false);
            }
            if (maxFuture != null) {
                maxFuture.cancel(false);
            }
        }

        private void cancelActiveExecution() {
            CompletableFuture<?> future = this.asyncFuture;
            if (future != null && !future.isDone()) {
                cancelFutureAsync(future);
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
        private final AtomicBoolean consumeRecorded = new AtomicBoolean(false);
        private final AtomicBoolean ackRecorded = new AtomicBoolean(false);
        private volatile boolean started;
        private volatile long startNanos;
        private CreditPhase creditPhase = CreditPhase.IN_FLIGHT;
        @Nullable
        private volatile Thread workerThread;

        private ManualDelivery(Session session, Message message) {
            this.session = session;
            this.message = message;
            this.streamSequence = streamSequenceOf(message);
            this.deliveredCount = deliveredCountOf(message);
            this.acknowledgment = invoker.hasJetStreamAcknowledgment()
                    ? new DefaultJetStreamAcknowledgment(message, session::isGraceExpired, this::onManualAckAction)
                    : null;
        }

        private void onManualAckAction(String action) {
            recordAckOnce(action);
            if ("nak".equals(action) || "nak_delay".equals(action)) {
                metricsRecorder.recordJetStreamRetry(id, session.stream, session.durable);
            }
        }

        private void recordAckOnce(String action) {
            if (ackRecorded.compareAndSet(false, true)) {
                metricsRecorder.recordJetStreamAck(id, session.stream, session.durable, action);
            }
        }

        @Override
        public Message message() {
            return message;
        }

        @Override
        public CreditPhase creditPhase() {
            return creditPhase;
        }

        @Override
        public void setCreditPhase(CreditPhase phase) {
            this.creditPhase = phase;
        }

        @Override
        public boolean isExpiredOrRevoked() {
            return revoked.get() || session.isGraceExpired();
        }

        @Override
        public boolean isSelfExpiredOrRevoked() {
            return revoked.get();
        }

        @Override
        public void run() {
            // 先发布 workerThread 再读 revoked/graceExpired，与停机撤销构成双向内存屏障
            workerThread = Thread.currentThread();
            try {
                if (isExpiredOrRevoked()) {
                    boolean stateChanged = revoked.compareAndSet(false, true);
                    if (acknowledgment != null) {
                        acknowledgment.revoke();
                    } else if (stateChanged) {
                        recordAckOnce("revoked");
                    }
                    releaseSlotOnce();
                    return;
                }
                this.startNanos = System.nanoTime();
                this.started = true;
                invoker.invoke(
                        message,
                        acknowledgment,
                        (result, error) -> {
                            if (error != null) {
                                recordConsumeOnce("error");
                                // 业务抛错后绝不自动确认或重复确认，交由业务句柄状态与服务端 ackWait 兜底
                                log.error("JetStream MANUAL listener '" + id + "' threw exception "
                                        + "(stream='" + session.stream + "', durable='" + session.durable
                                        + "', streamSequence=" + streamSequence
                                        + ", deliveredCount=" + deliveredCount
                                        + ", acknowledged=" + (acknowledgment != null && acknowledgment.isAcknowledged())
                                        + ")", error);
                            } else {
                                if (revoked.get()) {
                                    recordConsumeOnce("revoked");
                                } else {
                                    recordConsumeOnce("success");
                                    if (acknowledgment != null && !acknowledgment.isAcknowledged()) {
                                        recordAckOnce("unacknowledged");
                                        log.warn("JetStream MANUAL listener '" + id + "' returned without acknowledging message "
                                                + "(stream='" + session.stream + "', durable='" + session.durable
                                                + "', streamSequence=" + streamSequence
                                                + ", deliveredCount=" + deliveredCount + "); NOT auto-acknowledging");
                                    }
                                }
                            }
                            releaseSlotOnce();
                        },
                        argError -> {
                            recordConsumeOnce("error");
                            // 进入业务方法前的反序列化/参数解析失败按不可重试错误执行 term()
                            log.error("JetStream MANUAL listener '" + id
                                    + "' failed to resolve method arguments; sending TERM "
                                    + "(stream='" + session.stream + "', durable='" + session.durable
                                    + "', streamSequence=" + streamSequence
                                    + ", deliveredCount=" + deliveredCount + ")", argError);
                            try {
                                if (acknowledgment != null) {
                                    acknowledgment.term();
                                } else if (!isExpiredOrRevoked()) {
                                    message.term();
                                    recordAckOnce("term");
                                } else {
                                    recordAckOnce("revoked");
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
            if (started) {
                recordConsumeOnce("revoked");
            }
            boolean ackRevoked = false;
            if (acknowledgment != null) {
                // 非阻塞 revoke()（内部使用 tryLock）不会等待在途 I/O；
                // 仅依赖句柄状态机在锁外触发的单次回调记录 revoked，避免与在途 ack() 并发双记
                ackRevoked = acknowledgment.revoke();
            } else if (stateChanged) {
                recordAckOnce("revoked");
            }
            // 先完成状态置位、非阻塞撤销与观测落定，再中断可能阻塞在网络 I/O 上的业务线程
            Thread worker = this.workerThread;
            boolean interrupted = false;
            if (worker != null && worker != Thread.currentThread()) {
                worker.interrupt();
                interrupted = true;
            }
            releaseSlotOnce();
            return stateChanged || ackRevoked || interrupted;
        }

        private void recordConsumeOnce(String outcome) {
            if (consumeRecorded.compareAndSet(false, true)) {
                long elapsed = started ? System.nanoTime() - startNanos : 0L;
                metricsRecorder.recordJetStreamConsume(id, session.stream, session.durable, "manual", outcome, elapsed);
            }
        }

        @Override
        public void cancelBufferedOnDrop() {
            revoked.compareAndSet(false, true);
            if (acknowledgment != null) {
                acknowledgment.revoke();
            }
        }

        @Override
        public void dropAndNakSafely(String reason, long lockWaitBudgetNanos) {
            cancelBufferedOnDrop();
            nakSafely(session, message, reason);
        }

        @Override
        public void onSubmitRejected() {
            if (!session.isGraceExpired() && !isLastDelivery(session, message)) {
                dropAndNakSafely("executor-rejected", BUFFERED_NAK_LOCK_BUDGET_NANOS);
            } else {
                cancelBufferedOnDrop();
            }
            releaseSlotOnce();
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
        final Deque<TrackedDelivery> pendingQueue = new ArrayDeque<>();
        final Deque<TrackedDelivery> shutdownLastDeliveryQueue = new ArrayDeque<>();
        final Set<TrackedDelivery> activeDeliveries = ConcurrentHashMap.newKeySet();
        final AtomicReference<PullFetchSource.PullBatch> activeFetch = new AtomicReference<>();

        volatile ConsumerConfiguration activeConsumerConfig;
        volatile boolean accepting = true;
        volatile boolean graceExpired = false;
        volatile long shutdownDeadlineNanos;
        volatile boolean shutdownDeadlineSet = false;
        volatile boolean rebindRequired = false;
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

        boolean isGraceExpired() {
            return graceExpired
                    || (shutdownDeadlineSet && (System.nanoTime() - shutdownDeadlineNanos) >= 0L);
        }
    }
}
