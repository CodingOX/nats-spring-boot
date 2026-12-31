// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.listener.support;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.listener.NatsListenerEndpointRegistry;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.SmartLifecycle;
import org.springframework.util.StringUtils;

/**
 * {@link NatsListenerEndpointRegistry} 默认实现。
 * <p>
 * 核心生命周期约束：
 * <ul>
 *     <li>使用高 {@link #DEFAULT_PHASE}（晚于 {@code NatsConnectionLifecycle.PHASE} 及普通 Bean 启动、
 *     早于它们停机），保证连接与业务依赖就绪后才开始消费，停机时先排水在途消息再关连接；</li>
 *     <li>{@link #isRunning()} 动态汇总所有容器状态，确保 {@code autoStartup=false} 的监听器在手动启动后，
 *     Spring 容器关闭时仍能触发 {@link #stop()} 优雅停机；</li>
 *     <li>停机时并发停止全部运行中容器并共享单一 {@code listenerStopTimeout} 截止时间，避免 N 个容器串行叠加超时；</li>
 *     <li>共享定时调度器仅在 {@link #destroy()} 阶段关闭，保证运行期 {@code stop -> start} 可安全重启。</li>
 * </ul>
 */
public class DefaultNatsListenerEndpointRegistry
        implements NatsListenerEndpointRegistry, SmartLifecycle, DisposableBean {

    /**
     * 晚于连接与核心业务依赖启动、早于它们停止的默认 lifecycle phase。
     */
    public static final int DEFAULT_PHASE = Integer.MAX_VALUE - 1000;

    private static final Log log = LogFactory.getLog(DefaultNatsListenerEndpointRegistry.class);

    private final Duration stopTimeout;
    private final ReentrantLock registryLock = new ReentrantLock();
    private final Map<String, ManagedListenerContainer> containers = new LinkedHashMap<>();
    private final ScheduledExecutorService sharedTimer;
    private final AtomicBoolean destroyed = new AtomicBoolean(false);

    public DefaultNatsListenerEndpointRegistry(Duration stopTimeout) {
        if (stopTimeout == null || stopTimeout.isZero() || stopTimeout.isNegative()) {
            throw new IllegalArgumentException("stopTimeout must be a positive duration: " + stopTimeout);
        }
        this.stopTimeout = stopTimeout;
        this.sharedTimer = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "nats-listener-timer");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * 返回供被托管容器共享的 daemon 定时调度器（如可选异步超时保护），仅在 {@link #destroy()} 时关闭。
     */
    public ScheduledExecutorService getSharedTimer() {
        return sharedTimer;
    }

    /**
     * 注册托管监听容器；若 {@code id} 重复则立即 Fail-Fast。
     */
    public void registerContainer(ManagedListenerContainer container) {
        ensureNotDestroyed();
        Objects.requireNonNull(container, "container must not be null");
        String id = container.getId();
        if (!StringUtils.hasText(id)) {
            throw new NatsConfigurationException("Listener container id must not be blank");
        }
        registryLock.lock();
        try {
            if (containers.containsKey(id)) {
                throw new NatsConfigurationException("Duplicate NATS listener id detected: '" + id + "'");
            }
            containers.put(id, container);
        } finally {
            registryLock.unlock();
        }
    }

    @Override
    public Set<String> getListenerIds() {
        registryLock.lock();
        try {
            return Collections.unmodifiableSet(new java.util.LinkedHashSet<>(containers.keySet()));
        } finally {
            registryLock.unlock();
        }
    }

    @Override
    public boolean containsListener(String id) {
        if (id == null) {
            return false;
        }
        registryLock.lock();
        try {
            return containers.containsKey(id);
        } finally {
            registryLock.unlock();
        }
    }

    @Override
    public boolean isRunning(String id) {
        return requireContainer(id).isRunning();
    }

    @Override
    public void start(String id) {
        ensureNotDestroyed();
        requireContainer(id).start();
    }

    @Override
    public void stop(String id) {
        // 直接委托容器处理幂等与并发 STOPPING 等待，避免跳过正在停机排水的容器
        requireContainer(id).stop(stopTimeout);
    }

    @Override
    public void start() {
        ensureNotDestroyed();
        List<ManagedListenerContainer> autoStartContainers = new ArrayList<>();
        registryLock.lock();
        try {
            for (ManagedListenerContainer container : containers.values()) {
                if (container.isAutoStartup()) {
                    autoStartContainers.add(container);
                }
            }
        } finally {
            registryLock.unlock();
        }
        for (ManagedListenerContainer container : autoStartContainers) {
            container.start();
        }
    }

    @Override
    public void startAll() {
        ensureNotDestroyed();
        List<ManagedListenerContainer> snapshot = snapshotContainers();
        for (ManagedListenerContainer container : snapshot) {
            container.start();
        }
    }

    @Override
    public void stop() {
        stopAll();
    }

    @Override
    public void stopAll() {
        List<ManagedListenerContainer> activeContainers = new ArrayList<>();
        for (ManagedListenerContainer container : snapshotContainers()) {
            // 同时纳入 STOPPING 状态的容器，确保 stopAll() 阻塞等待正在排水的停机流程收尾
            if (container.isRunning() || container.isStopping()) {
                activeContainers.add(container);
            }
        }
        if (activeContainers.isEmpty()) {
            return;
        }
        if (activeContainers.size() == 1) {
            stopSafely(activeContainers.getFirst(), stopTimeout);
            return;
        }

        // 多容器并发停机并共享同一截止时间，避免 N * stopTimeout 串行累加拖长停机窗口
        long deadlineNanos = System.nanoTime() + stopTimeout.toNanos();
        List<Thread> workers = new ArrayList<>(activeContainers.size());
        for (ManagedListenerContainer container : activeContainers) {
            Thread worker = Thread.ofVirtual()
                    .name("nats-stop-" + container.getId())
                    .start(() -> {
                        long remainingNanos = deadlineNanos - System.nanoTime();
                        Duration effectiveTimeout = remainingNanos > 0
                                ? Duration.ofNanos(remainingNanos)
                                : Duration.ofNanos(1);
                        stopSafely(container, effectiveTimeout);
                    });
            workers.add(worker);
        }

        boolean interrupted = false;
        for (Thread worker : workers) {
            try {
                worker.join();
            } catch (InterruptedException ex) {
                interrupted = true;
                log.warn("等待 NATS 监听容器并发停止时当前线程被中断", ex);
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        for (ManagedListenerContainer container : snapshotContainers()) {
            // 任意容器仍在运行或排水中均视作整体活跃，避免 Spring 提前跳过 stop() 或下游抢先关闭连接
            if (container.isRunning() || container.isStopping()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public int getPhase() {
        return DEFAULT_PHASE;
    }

    @Override
    public void destroy() {
        if (destroyed.compareAndSet(false, true)) {
            stopAll();
            sharedTimer.shutdownNow();
        }
    }

    private void ensureNotDestroyed() {
        if (destroyed.get()) {
            throw new IllegalStateException("NATS listener endpoint registry has been destroyed");
        }
    }

    private ManagedListenerContainer requireContainer(String id) {
        if (id == null) {
            throw new IllegalArgumentException("Listener id must not be null");
        }
        registryLock.lock();
        try {
            ManagedListenerContainer container = containers.get(id);
            if (container == null) {
                throw new IllegalArgumentException("No NATS listener registered with id '" + id + "'");
            }
            return container;
        } finally {
            registryLock.unlock();
        }
    }

    private List<ManagedListenerContainer> snapshotContainers() {
        registryLock.lock();
        try {
            return new ArrayList<>(containers.values());
        } finally {
            registryLock.unlock();
        }
    }

    private static void stopSafely(ManagedListenerContainer container, Duration timeout) {
        try {
            container.stop(timeout);
        } catch (RuntimeException ex) {
            log.error("停止 NATS 监听容器 '" + container.getId() + "' 失败", ex);
        }
    }
}
