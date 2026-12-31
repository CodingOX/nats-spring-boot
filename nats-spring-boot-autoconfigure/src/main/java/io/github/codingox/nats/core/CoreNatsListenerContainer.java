// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import io.github.codingox.nats.exception.NatsConnectionException;
import io.github.codingox.nats.exception.NatsSerializationException;
import io.github.codingox.nats.listener.support.ListenerInvocationMode;
import io.github.codingox.nats.listener.support.ManagedListenerContainer;
import io.github.codingox.nats.listener.support.NatsListenerMethodInvoker;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.nats.client.Connection;
import io.nats.client.Dispatcher;
import io.nats.client.Message;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * Core NATS 监听与响应容器（同时服务 {@code @NatsListener} 与 {@code @NatsResponder}）。
 * <p>
 * 核心并发与可靠性设计：
 * <ul>
 *     <li>{@code jnats} 分发回调线程绝不阻塞、绝不执行业务代码，仅执行非阻塞入队与无锁调度触发；</li>
 *     <li>单监听器独立有界等待队列（{@code maxPendingTasks}）+ {@link Semaphore}（{@code concurrency}），
 *     队列满时 {@code @NatsListener} 非阻塞丢弃并限流 WARN，{@code @NatsResponder} 立即回包
 *     {@code X-Error-Code: SERVICE_UNAVAILABLE}；</li>
 *     <li>异步 {@link CompletableFuture} 仅在完成并落地回包/日志（或超时/停机撤销资格）后释放许可；</li>
 *     <li>可选 {@code asyncTimeout} 独立于 {@code request-timeout}，超时撤销资格、取消 Future、回错并释放许可；</li>
 *     <li>全链路使用 {@link ReentrantLock} + {@link Condition} 与无锁原子状态机，避免 JDK 21 虚拟线程 Pinning；</li>
 *     <li>每次 {@link #start()} 创建独立运行会话（{@link Session}），支持安全 {@code start -> stop -> start} 重启。</li>
 * </ul>
 */
public class CoreNatsListenerContainer implements ManagedListenerContainer {

    private static final Log log = LogFactory.getLog(CoreNatsListenerContainer.class);
    private static final long DROP_WARN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(5);

    private enum State {
        STOPPED,
        RUNNING,
        STOPPING
    }

    private final String id;
    private final String subject;
    @Nullable
    private final String queueGroup;
    private final ListenerInvocationMode mode;
    private final boolean autoStartup;
    private final int concurrency;
    private final int maxPendingTasks;
    @Nullable
    private final Duration asyncTimeout;
    private final Duration defaultStopTimeout;
    private final Connection connection;
    private final NatsListenerMethodInvoker invoker;
    @Nullable
    private final ResponderReplyWriter replyWriter;
    private final ScheduledExecutorService timeoutScheduler;
    private final NatsMetricsRecorder metricsRecorder;

    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final Condition idleCondition = lifecycleLock.newCondition();
    private volatile State state = State.STOPPED;
    @Nullable
    private Session activeSession;

    public CoreNatsListenerContainer(
            String id,
            String subject,
            @Nullable String queueGroup,
            ListenerInvocationMode mode,
            boolean autoStartup,
            int concurrency,
            int maxPendingTasks,
            @Nullable Duration asyncTimeout,
            Duration defaultStopTimeout,
            Connection connection,
            NatsListenerMethodInvoker invoker,
            @Nullable ResponderReplyWriter replyWriter,
            ScheduledExecutorService timeoutScheduler) {
        this(id, subject, queueGroup, mode, autoStartup, concurrency, maxPendingTasks,
                asyncTimeout, defaultStopTimeout, connection, invoker, replyWriter,
                timeoutScheduler, NatsMetricsRecorder.noop());
    }

    public CoreNatsListenerContainer(
            String id,
            String subject,
            @Nullable String queueGroup,
            ListenerInvocationMode mode,
            boolean autoStartup,
            int concurrency,
            int maxPendingTasks,
            @Nullable Duration asyncTimeout,
            Duration defaultStopTimeout,
            Connection connection,
            NatsListenerMethodInvoker invoker,
            @Nullable ResponderReplyWriter replyWriter,
            ScheduledExecutorService timeoutScheduler,
            @Nullable NatsMetricsRecorder metricsRecorder) {
        if (!StringUtils.hasText(id)) {
            throw new IllegalArgumentException("id must not be blank");
        }
        if (!StringUtils.hasText(subject)) {
            throw new IllegalArgumentException("subject must not be blank");
        }
        if (mode != ListenerInvocationMode.CORE_LISTENER && mode != ListenerInvocationMode.CORE_RESPONDER) {
            throw new IllegalArgumentException("Unsupported Core listener mode: " + mode);
        }
        if (concurrency <= 0) {
            throw new IllegalArgumentException("concurrency must be > 0: " + concurrency);
        }
        if (maxPendingTasks <= 0) {
            throw new IllegalArgumentException("maxPendingTasks must be > 0: " + maxPendingTasks);
        }
        if (asyncTimeout != null && (asyncTimeout.isZero() || asyncTimeout.isNegative())) {
            throw new IllegalArgumentException("asyncTimeout must be a positive duration: " + asyncTimeout);
        }
        if (defaultStopTimeout == null || defaultStopTimeout.isZero() || defaultStopTimeout.isNegative()) {
            throw new IllegalArgumentException("defaultStopTimeout must be a positive duration: " + defaultStopTimeout);
        }
        if (mode == ListenerInvocationMode.CORE_RESPONDER && replyWriter == null) {
            throw new IllegalArgumentException("replyWriter must not be null for CORE_RESPONDER mode");
        }

        this.id = id;
        this.subject = subject;
        this.queueGroup = StringUtils.hasText(queueGroup) ? queueGroup : null;
        this.mode = mode;
        this.autoStartup = autoStartup;
        this.concurrency = concurrency;
        this.maxPendingTasks = maxPendingTasks;
        this.asyncTimeout = asyncTimeout;
        this.defaultStopTimeout = defaultStopTimeout;
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.invoker = Objects.requireNonNull(invoker, "invoker must not be null");
        this.replyWriter = replyWriter;
        this.timeoutScheduler = Objects.requireNonNull(timeoutScheduler, "timeoutScheduler must not be null");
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
        return state == State.RUNNING;
    }

    @Override
    public boolean isStopping() {
        return state == State.STOPPING;
    }

    @Override
    public void start() {
        lifecycleLock.lock();
        try {
            if (state == State.RUNNING) {
                return;
            }
            if (state == State.STOPPING) {
                throw new IllegalStateException("Cannot start NATS listener '" + id + "' while stopping");
            }
            if (connection.getStatus() == Connection.Status.CLOSED) {
                throw new NatsConnectionException(
                        "Cannot start NATS listener '" + id + "': NATS connection is closed");
            }
            // 将 Dispatcher 创建与订阅完整保留在 lifecycleLock 内，消除与并发 stop() 之间的孤儿 Dispatcher 竞态
            Session session = new Session(concurrency, maxPendingTasks, id);
            try {
                Dispatcher dispatcher = connection.createDispatcher(msg -> onMessage(session, msg));
                session.dispatcher = dispatcher;
                if (queueGroup != null) {
                    dispatcher.subscribe(subject, queueGroup);
                } else {
                    dispatcher.subscribe(subject);
                }
                this.activeSession = session;
                this.state = State.RUNNING;
            } catch (RuntimeException | Error ex) {
                session.accepting.set(false);
                Dispatcher createdDispatcher = session.dispatcher;
                if (createdDispatcher != null) {
                    try {
                        connection.closeDispatcher(createdDispatcher);
                    } catch (Throwable closeEx) {
                        ex.addSuppressed(closeEx);
                        log.warn("启动失败后清理 Core NATS Dispatcher 异常 [id=" + id + "]", closeEx);
                    }
                }
                session.executor.shutdownNow();
                if (this.activeSession == null || this.activeSession == session) {
                    this.activeSession = null;
                    this.state = State.STOPPED;
                    idleCondition.signalAll();
                }
                throw ex;
            }
        } finally {
            lifecycleLock.unlock();
        }
        log.info("已启动 Core NATS " + (isResponder() ? "Responder" : "Listener")
                + " 容器 [id=" + id + ", subject=" + subject
                + (queueGroup != null ? ", queueGroup=" + queueGroup : "")
                + ", concurrency=" + concurrency + ", maxPendingTasks=" + maxPendingTasks + "]");
    }

    @Override
    public void stop(Duration timeout) {
        Duration effectiveTimeout = (timeout != null && !timeout.isZero() && !timeout.isNegative())
                ? timeout
                : defaultStopTimeout;
        long deadlineNanos = System.nanoTime() + effectiveTimeout.toNanos();

        Session session;
        lifecycleLock.lock();
        try {
            if (state == State.STOPPED) {
                return;
            }
            // 并发调用 stop() 且正处于 STOPPING 时，阻塞等待停机完成（受 effectiveTimeout 约束）
            if (state == State.STOPPING) {
                boolean interrupted = false;
                while (state == State.STOPPING) {
                    long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0) {
                        break;
                    }
                    try {
                        idleCondition.awaitNanos(remainingNanos);
                    } catch (InterruptedException ex) {
                        interrupted = true;
                        break;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
                return;
            }
            if (activeSession == null) {
                state = State.STOPPED;
                idleCondition.signalAll();
                return;
            }
            state = State.STOPPING;
            session = activeSession;
            session.accepting.set(false);
        } finally {
            lifecycleLock.unlock();
        }

        try {
            // 1) 在锁外关闭 Dispatcher，立即截断新消息流入
            Dispatcher dispatcher = session.dispatcher;
            if (dispatcher != null) {
                try {
                    connection.closeDispatcher(dispatcher);
                } catch (RuntimeException ex) {
                    log.warn("关闭 Core NATS Dispatcher 失败 [id=" + id + "]", ex);
                }
            }

            // 2) 清理本地排队中尚未开始执行的消息（Responder 主动回 SERVICE_UNAVAILABLE）
            drainPendingQueue(session);

            // 3) 在宽限期内等待全部在途同步/异步任务完成并回包
            boolean interrupted = false;
            lifecycleLock.lock();
            try {
                while (session.inFlightCount.get() > 0) {
                    long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0) {
                        break;
                    }
                    try {
                        idleCondition.awaitNanos(remainingNanos);
                    } catch (InterruptedException ex) {
                        interrupted = true;
                        break;
                    }
                }
            } finally {
                lifecycleLock.unlock();
            }

            // 4) 宽限期耗尽仍未结束的任务：原子撤销资格、停止超时定时器并尝试取消/中断
            if (session.inFlightCount.get() > 0) {
                List<ActiveExecution> remaining = new ArrayList<>(session.activeExecutions);
                int aborted = 0;
                for (ActiveExecution execution : remaining) {
                    if (execution.abortOnShutdown()) {
                        aborted++;
                    }
                }
                if (aborted > 0) {
                    log.warn("Core NATS 监听容器优雅停机超时 [id=" + id
                            + ", timeout=" + effectiveTimeout
                            + "]，已强制取消/中止 " + aborted + " 个未完成任务");
                }
            }

            // 二次清理：防止关闭 Dispatcher 并发窗口内遗留排队消息
            drainPendingQueue(session);

            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        } finally {
            session.executor.shutdownNow();
            lifecycleLock.lock();
            try {
                if (this.activeSession == session) {
                    this.activeSession = null;
                }
                this.state = State.STOPPED;
                idleCondition.signalAll();
            } finally {
                lifecycleLock.unlock();
            }
        }
    }

    /**
     * {@code jnats} 分发回调入口：绝不阻塞、绝不执行业务代码。
     */
    private void onMessage(Session session, Message message) {
        if (!session.accepting.get()) {
            return;
        }
        if (isResponder() && !StringUtils.hasText(message.getReplyTo())) {
            log.warn("Core NATS Responder 收到不含 replyTo 的消息，已跳过 [id=" + id
                    + ", subject=" + message.getSubject() + "]");
            return;
        }
        if (!session.pendingQueue.offer(message)) {
            handleQueueFull(session, message);
            return;
        }
        tryDispatchFromQueue(session);
    }

    private void handleQueueFull(Session session, Message message) {
        long dropped = session.droppedCount.incrementAndGet();
        metricsRecorder.recordCoreOverload(id, modeTag());
        if (isResponder()) {
            if (shouldLogDrop(session)) {
                log.warn("Core NATS Responder 等待队列已满，立即回包 SERVICE_UNAVAILABLE [id=" + id
                        + ", subject=" + message.getSubject()
                        + ", maxPendingTasks=" + maxPendingTasks
                        + ", totalDropped=" + dropped + "]");
            }
            try {
                replyWriter.writeOverloaded(message.getReplyTo());
            } catch (RuntimeException ex) {
                log.warn("发送过载 SERVICE_UNAVAILABLE 回包失败 [id=" + id + "]", ex);
            }
        } else if (shouldLogDrop(session)) {
            log.warn("Core NATS Listener 等待队列已满，已非阻塞丢弃消息 [id=" + id
                    + ", subject=" + message.getSubject()
                    + ", maxPendingTasks=" + maxPendingTasks
                    + ", totalDropped=" + dropped + "]");
        }
    }

    private boolean shouldLogDrop(Session session) {
        long now = System.nanoTime();
        long prev = session.lastDropWarnNanos.get();
        if (prev == 0L || now - prev >= DROP_WARN_INTERVAL_NANOS) {
            return session.lastDropWarnNanos.compareAndSet(prev, now);
        }
        return false;
    }

    /**
     * 无锁从有界队列拉取并提交任务至虚拟线程执行器；通过双检防止 permit 释放后的 lost wakeup。
     */
    private void tryDispatchFromQueue(Session session) {
        while (session.accepting.get()) {
            if (!session.permits.tryAcquire()) {
                return;
            }
            // Dekker 式顺序 + 双检：先登记在途计数再出队与复核 accepting，消除 poll() 与 inFlightCount++ 之间的停机竞态
            // （保证 stop() 观测到 inFlightCount==0 时，不会再有已出队消息在 stop() 返回后回包）
            session.inFlightCount.incrementAndGet();
            Message next = session.pendingQueue.poll();
            if (next == null) {
                session.permits.release();
                decrementInFlightAndSignal(session);
                // 双检：若 release 后恰好有新消息入队，继续循环抢占避免信号丢失
                if (!session.accepting.get() || session.pendingQueue.isEmpty()) {
                    return;
                }
                continue;
            }

            ActiveExecution execution = new ActiveExecution(session, next);
            session.activeExecutions.add(execution);
            if (!session.accepting.get()) {
                execution.rollbackBeforeSubmit(next);
                return;
            }
            try {
                session.executor.execute(execution::run);
            } catch (RejectedExecutionException ex) {
                if (!session.accepting.get()) {
                    execution.rollbackBeforeSubmit(next);
                    return;
                }
                execution.settleFailure(ex);
            } catch (RuntimeException ex) {
                execution.settleFailure(ex);
            }
        }
    }

    private void drainPendingQueue(Session session) {
        List<Message> drained = new ArrayList<>();
        session.pendingQueue.drainTo(drained);
        if (drained.isEmpty()) {
            return;
        }
        if (isResponder()) {
            for (Message message : drained) {
                rejectQueuedMessageOnShutdown(message);
            }
            log.info("Core NATS Responder 停机期间已向 " + drained.size()
                    + " 条排队请求回包 SERVICE_UNAVAILABLE [id=" + id + "]");
        } else {
            log.warn("Core NATS Listener 停机期间丢弃 " + drained.size()
                    + " 条未开始执行的排队消息 [id=" + id + "]");
        }
    }

    private void rejectQueuedMessageOnShutdown(Message message) {
        if (isResponder() && StringUtils.hasText(message.getReplyTo())) {
            try {
                replyWriter.writeServiceUnavailable(message.getReplyTo(), "Service shutting down");
            } catch (RuntimeException ex) {
                log.warn("停机拒绝排队请求回包失败 [id=" + id + "]", ex);
            }
        }
    }

    private void decrementInFlightAndSignal(Session session) {
        int remaining = session.inFlightCount.decrementAndGet();
        if (remaining == 0) {
            lifecycleLock.lock();
            try {
                idleCondition.signalAll();
            } finally {
                lifecycleLock.unlock();
            }
        }
    }

    private boolean isResponder() {
        return mode == ListenerInvocationMode.CORE_RESPONDER;
    }

    private String modeTag() {
        return isResponder() ? "responder" : "listener";
    }

    /**
     * 单次启动会话的隔离运行态，避免 {@code stop -> start} 重启后残留旧队列或旧执行器。
     */
    private static final class Session {
        private final AtomicBoolean accepting = new AtomicBoolean(true);
        private final BlockingQueue<Message> pendingQueue;
        private final Semaphore permits;
        private final AtomicInteger inFlightCount = new AtomicInteger(0);
        private final Set<ActiveExecution> activeExecutions = ConcurrentHashMap.newKeySet();
        private final ExecutorService executor;
        private final AtomicLong droppedCount = new AtomicLong(0);
        private final AtomicLong lastDropWarnNanos = new AtomicLong(0);
        @Nullable
        private volatile Dispatcher dispatcher;

        private Session(int concurrency, int maxPendingTasks, String id) {
            this.pendingQueue = new ArrayBlockingQueue<>(maxPendingTasks);
            this.permits = new Semaphore(concurrency);
            this.executor = Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("nats-core-" + id + "-", 0).factory());
        }
    }

    /**
     * 单条消息执行生命周期状态机：确保回包/错误日志、许可释放与在途计数归零严格只执行一次。
     */
    private final class ActiveExecution {
        private final Session session;
        private final Message message;
        private final AtomicBoolean settled = new AtomicBoolean(false);
        private final AtomicBoolean cancelledByContainer = new AtomicBoolean(false);
        private volatile boolean started;
        private volatile long startNanos;
        @Nullable
        private volatile Thread workerThread;
        @Nullable
        private volatile CompletableFuture<?> asyncFuture;
        @Nullable
        private volatile ScheduledFuture<?> timeoutFuture;

        private ActiveExecution(Session session, Message message) {
            this.session = session;
            this.message = message;
        }

        private void run() {
            this.workerThread = Thread.currentThread();
            // 若在线程池调度期间已被停机中止，直接退出
            if (settled.get()) {
                return;
            }
            this.startNanos = System.nanoTime();
            this.started = true;
            CompletableFuture<?> future;
            try {
                future = invoker.invoke(message, null, (result, error) -> {
                    if (error != null) {
                        settleFailure(error);
                    } else {
                        settleSuccess(result);
                    }
                });
            } catch (Throwable ex) {
                settleFailure(ex);
                return;
            }

            if (future != null) {
                this.asyncFuture = future;
                // 若注册超时前已完成或已停机中止，仅在未完成时取消，避免无意义的 cancel 调用
                if (settled.get()) {
                    if (!future.isDone()) {
                        cancelledByContainer.set(true);
                        future.cancel(true);
                    }
                    return;
                }
                if (asyncTimeout != null) {
                    ScheduledFuture<?> scheduled;
                    try {
                        scheduled = timeoutScheduler.schedule(
                                this::onAsyncTimeout,
                                asyncTimeout.toNanos(),
                                TimeUnit.NANOSECONDS);
                    } catch (Throwable scheduleEx) {
                        if (!future.isDone()) {
                            cancelledByContainer.set(true);
                            future.cancel(true);
                        }
                        settleFailure(scheduleEx);
                        return;
                    }
                    this.timeoutFuture = scheduled;
                    // 再次检查防竞态：如果定时器挂上之前任务已结算，立即取消定时器
                    if (settled.get()) {
                        scheduled.cancel(false);
                    }
                }
            }
        }

        private void onAsyncTimeout() {
            if (!settled.compareAndSet(false, true)) {
                return;
            }
            // 仅在共享定时器线程做原子抢占并卸载至虚拟线程，防止慢回调或 publish I/O 饥饿全局定时调度
            try {
                Thread.ofVirtual()
                        .name("nats-timeout-" + id)
                        .start(this::completeAsyncTimeout);
            } catch (Throwable ex) {
                log.warn("派发异步超时处理虚拟线程失败，回退当前线程完成结算 [id=" + id + "]", ex);
                completeAsyncTimeout();
            }
        }

        private void completeAsyncTimeout() {
            try {
                CompletableFuture<?> future = this.asyncFuture;
                if (future != null && !future.isDone()) {
                    cancelledByContainer.set(true);
                    future.cancel(true);
                }
                TimeoutException timeoutEx = new TimeoutException(
                        "Async Core listener timed out after " + asyncTimeout + " [id=" + id + "]");
                log.warn("Core NATS 异步任务超时，已撤销回包资格并释放并发许可 [id=" + id
                        + ", subject=" + message.getSubject()
                        + ", asyncTimeout=" + asyncTimeout + "]");
                if (isResponder()) {
                    replyWriter.writeError(message.getSubject(), message, message.getReplyTo(), timeoutEx);
                }
            } finally {
                recordConsume("timeout");
                releaseSlot();
            }
        }

        private void rollbackBeforeSubmit(Message next) {
            if (!settled.compareAndSet(false, true)) {
                return;
            }
            // 先回包 SERVICE_UNAVAILABLE 再释放计数，保证 stop() 返回前已发出停机拒绝响应
            try {
                if (isResponder()) {
                    rejectQueuedMessageOnShutdown(next);
                } else {
                    log.warn("Core NATS Listener 停机期间丢弃未提交执行的已出队消息 [id=" + id
                            + ", subject=" + next.getSubject() + "]");
                }
            } finally {
                releaseSlot();
            }
        }

        private boolean abortOnShutdown() {
            if (!settled.compareAndSet(false, true)) {
                return false;
            }
            cancelTimeoutTimer();
            CompletableFuture<?> future = this.asyncFuture;
            if (future != null) {
                cancelledByContainer.set(true);
                future.cancel(true);
            }
            Thread thread = this.workerThread;
            if (thread != null) {
                thread.interrupt();
            }
            if (started) {
                recordConsume("aborted");
            }
            releaseSlot();
            return true;
        }

        private void settleSuccess(@Nullable Object result) {
            if (!settled.compareAndSet(false, true)) {
                if (invoker.isAsync()) {
                    log.warn("Core NATS 异步任务在超时/停机后迟到完成，已忽略结果 [id=" + id
                            + ", subject=" + message.getSubject() + "]");
                }
                return;
            }
            cancelTimeoutTimer();
            String outcome = "success";
            try {
                if (isResponder()) {
                    try {
                        replyWriter.writeSuccess(message.getReplyTo(), result);
                    } catch (Throwable encodeEx) {
                        outcome = "error";
                        // 区分服务端响应编码失败与客户端请求解码失败，避免默认处理器误映射为 INVALID_REQUEST
                        Throwable mapped = (encodeEx instanceof NatsSerializationException
                                || encodeEx instanceof IllegalArgumentException)
                                ? new IllegalStateException(
                                        "Failed to encode NATS responder reply: " + encodeEx.getMessage(), encodeEx)
                                : encodeEx;
                        replyWriter.writeError(message.getSubject(), message, message.getReplyTo(), mapped);
                    }
                }
            } finally {
                recordConsume(outcome);
                releaseSlot();
            }
        }

        private void settleFailure(Throwable error) {
            if (!settled.compareAndSet(false, true)) {
                if (invoker.isAsync() && !(cancelledByContainer.get() && error instanceof java.util.concurrent.CancellationException)) {
                    log.warn("Core NATS 异步任务在超时/停机后迟到异常结束，已忽略 [id=" + id
                            + ", subject=" + message.getSubject() + "]", error);
                }
                return;
            }
            cancelTimeoutTimer();
            try {
                if (isResponder()) {
                    replyWriter.writeError(message.getSubject(), message, message.getReplyTo(), error);
                } else {
                    log.error("Core NATS Listener 处理消息异常 [id=" + id
                            + ", subject=" + message.getSubject() + "]", error);
                }
            } finally {
                recordConsume("error");
                releaseSlot();
            }
        }

        private void recordConsume(String outcome) {
            long elapsed = started ? System.nanoTime() - startNanos : 0L;
            metricsRecorder.recordCoreConsume(id, modeTag(), outcome, elapsed);
        }

        private void cancelTimeoutTimer() {
            ScheduledFuture<?> scheduled = this.timeoutFuture;
            if (scheduled != null) {
                scheduled.cancel(false);
            }
        }

        private void releaseSlot() {
            session.activeExecutions.remove(this);
            session.permits.release();
            decrementInFlightAndSignal(session);
            if (session.accepting.get()) {
                tryDispatchFromQueue(session);
            }
        }
    }
}
