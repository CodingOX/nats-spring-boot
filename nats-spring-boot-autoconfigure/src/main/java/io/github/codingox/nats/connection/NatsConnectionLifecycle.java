// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.connection;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import io.nats.client.Connection;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.SmartLifecycle;

/**
 * Starter 托管 NATS {@link Connection} 的生命周期协调器。
 * <p>
 * 使用较低的 {@link #PHASE}，确保在容器启动时早于监听容器就绪，
 * 在容器停机时晚于所有监听容器停止后再对 Starter 自建连接执行优雅 {@code drain(drainTimeout)}；
 * 若 {@code drain} 失败、返回 {@code false} 或超时，则安全兜底执行 {@code close()}。
 * <p>
 * 当 {@code owned == false}（外部注入的 {@link Connection} Bean）时，绝不执行 {@code drain} 或 {@code close}。
 */
public class NatsConnectionLifecycle implements SmartLifecycle, DisposableBean {

    /**
     * 低于监听容器的 lifecycle phase，保证监听容器先停止、排空在途业务后，最后关闭底层连接。
     */
    public static final int PHASE = Integer.MIN_VALUE + 1000;

    private static final Log log = LogFactory.getLog(NatsConnectionLifecycle.class);

    private final Connection connection;
    private final Duration drainTimeout;
    private final boolean owned;
    private final Object lifecycleMonitor = new Object();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public NatsConnectionLifecycle(Connection connection, Duration drainTimeout, boolean owned) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
        this.drainTimeout = Objects.requireNonNull(drainTimeout, "drainTimeout must not be null");
        this.owned = owned;
    }

    public Connection getConnection() {
        return connection;
    }

    public boolean isOwned() {
        return owned;
    }

    @Override
    public void start() {
        synchronized (lifecycleMonitor) {
            if (closed.get()) {
                throw new IllegalStateException("NATS 托管连接已关闭，不支持重启生命周期");
            }
            running.set(true);
        }
    }

    @Override
    public void stop() {
        stopAndCloseIfOwned();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    @Override
    public void destroy() {
        stopAndCloseIfOwned();
    }

    /**
     * 在状态锁内原子完成 running 复位与关闭资格抢占，随后在锁外执行阻塞 drain/close，
     * 避免并发 start/stop 状态撕裂，同时保证已关闭托管连接不可再重启。
     */
    private void stopAndCloseIfOwned() {
        boolean shouldClose;
        synchronized (lifecycleMonitor) {
            running.set(false);
            shouldClose = owned && closed.compareAndSet(false, true);
        }
        if (shouldClose) {
            doCloseOwnedConnection();
        }
    }

    /**
     * 仅对 Starter 自建连接执行一次幂等优雅停机（先 drain，异常或超时兜底 close）。
     */
    private void doCloseOwnedConnection() {
        if (connection.getStatus() == Connection.Status.CLOSED) {
            return;
        }

        boolean needFallbackClose = false;
        boolean interrupted = false;
        try {
            try {
                CompletableFuture<Boolean> drainFuture = connection.drain(drainTimeout);
                if (drainFuture == null) {
                    needFallbackClose = true;
                } else {
                    // 为 future.get 增加额外 1s 保护缓冲，避免 jnats 内部 drain 计时器尚未完成就过早误判
                    long waitMillis = Math.max(1L, drainTimeout.toMillis()) + 1000L;
                    Boolean drained = drainFuture.get(waitMillis, TimeUnit.MILLISECONDS);
                    if (!Boolean.TRUE.equals(drained)) {
                        log.warn("NATS 连接 drain 未正常完成（返回 " + drained + "），将兜底执行 close()");
                        needFallbackClose = true;
                    }
                }
            } catch (InterruptedException ex) {
                // 延迟至兜底 close() 完成后再统一恢复中断位，避免 close() 立即再次被中断导致连接泄漏
                interrupted = true;
                log.warn("等待 NATS 连接 drain 完成时线程被中断，将兜底执行 close()", ex);
                needFallbackClose = true;
            } catch (TimeoutException | ExecutionException | RuntimeException ex) {
                log.warn("NATS 连接 drain 失败或超时（drainTimeout=" + drainTimeout + "），将兜底执行 close()", ex);
                needFallbackClose = true;
            }

            if (needFallbackClose && connection.getStatus() != Connection.Status.CLOSED) {
                try {
                    connection.close();
                } catch (InterruptedException ex) {
                    interrupted = true;
                    log.warn("兜底关闭 NATS 连接时线程被中断", ex);
                } catch (RuntimeException ex) {
                    log.warn("兜底关闭 NATS 连接时发生异常", ex);
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
