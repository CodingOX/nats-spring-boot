// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * JetStream 拉取消费额度账本（严格执行 §6.3 {@code prefetch} 与 {@code concurrency} 计数口径）。
 * <p>
 * 全链路使用 {@link ReentrantLock} + {@link Condition} 维护核心并发不变量（避免 JDK 21 虚拟线程 Pinning）：
 * <ul>
 *     <li>{@code occupied = inFlightTasks + bufferedMessages + inFlightPullRequested <= prefetch}</li>
 *     <li>{@code inFlightTasks <= concurrency}</li>
 * </ul>
 * 拉取前预占 {@code inFlightPullRequested}，收到消息原子转入 {@code bufferedMessages}，
 * 派发执行原子转入 {@code inFlightTasks}；未返回的 Pull 额度在拉取结束时归还。
 */
public final class PullCreditLedger {

    private final int concurrency;
    private final int prefetch;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition creditAvailable = lock.newCondition();
    private final Condition idle = lock.newCondition();

    private int inFlightTasks;
    private int bufferedMessages;
    private int inFlightPullRequested;
    private boolean stopped;

    public PullCreditLedger(int concurrency, int prefetch) {
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1, got: " + concurrency);
        }
        if (prefetch < concurrency) {
            throw new IllegalArgumentException(
                    "prefetch (" + prefetch + ") must be >= concurrency (" + concurrency + ")");
        }
        this.concurrency = concurrency;
        this.prefetch = prefetch;
    }

    /**
     * 阻塞等待可用拉取额度并原子预占。
     *
     * @param maxBatchCap 单次 Pull 最大批量上限（{@code <= 0} 表示不额外限制）
     * @return 实际预占的 Pull 批量；若账本已停止则返回 {@code 0}
     */
    public int awaitPullBatch(int maxBatchCap) throws InterruptedException {
        lock.lock();
        try {
            while (!stopped && availableLocked() <= 0) {
                creditAvailable.await();
            }
            if (stopped) {
                return 0;
            }
            int available = availableLocked();
            int batch = maxBatchCap > 0 ? Math.min(available, maxBatchCap) : available;
            inFlightPullRequested += batch;
            return batch;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 限时阻塞等待可用拉取额度并原子预占，用于避免满 {@code prefetch} 时永久阻塞而无法感知连接关闭等外部状态变化。
     *
     * @param maxBatchCap 单次 Pull 最大批量上限（{@code <= 0} 表示不额外限制）
     * @param waitTimeout 单次最长等待时长
     * @return {@code > 0} 为实际预占的 Pull 批量；{@code 0} 表示账本已停止；{@code -1} 表示等待超时仍无可用额度
     */
    public int awaitPullBatch(int maxBatchCap, Duration waitTimeout) throws InterruptedException {
        long remainingNanos = waitTimeout != null ? Math.max(0L, waitTimeout.toNanos()) : 0L;
        lock.lock();
        try {
            while (!stopped && availableLocked() <= 0) {
                if (remainingNanos <= 0L) {
                    return -1;
                }
                remainingNanos = creditAvailable.awaitNanos(remainingNanos);
            }
            if (stopped) {
                return 0;
            }
            int available = availableLocked();
            int batch = maxBatchCap > 0 ? Math.min(available, maxBatchCap) : available;
            inFlightPullRequested += batch;
            return batch;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 非阻塞尝试预占拉取额度（供确定性单元测试与快路径使用）。
     */
    public int tryReservePullBatch(int maxBatchCap) {
        lock.lock();
        try {
            if (stopped) {
                return 0;
            }
            int available = availableLocked();
            if (available <= 0) {
                return 0;
            }
            int batch = maxBatchCap > 0 ? Math.min(available, maxBatchCap) : available;
            inFlightPullRequested += batch;
            return batch;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 收到一条消息时，将 1 个额度从 {@code inFlightPullRequested} 原子转移到 {@code bufferedMessages}。
     */
    public void onMessageReceived() {
        lock.lock();
        try {
            if (inFlightPullRequested <= 0) {
                throw new IllegalStateException("No in-flight pull permits available to convert to buffered message");
            }
            inFlightPullRequested--;
            bufferedMessages++;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 单次 Pull 结束时释放未返回消息对应的剩余额度。
     */
    public void onPullCompleted(int unfulfilled) {
        if (unfulfilled < 0) {
            throw new IllegalArgumentException("unfulfilled must be >= 0, got: " + unfulfilled);
        }
        lock.lock();
        try {
            if (unfulfilled > inFlightPullRequested) {
                throw new IllegalStateException(
                        "Cannot release " + unfulfilled + " unfulfilled pull permits; only "
                                + inFlightPullRequested + " in flight");
            }
            inFlightPullRequested -= unfulfilled;
            if (unfulfilled > 0) {
                creditAvailable.signalAll();
            }
            signalIdleIfEmptyLocked();
        } finally {
            lock.unlock();
        }
    }

    /**
     * 若存在本地缓冲消息且并发槽位未满，原子将 1 个额度从 {@code bufferedMessages} 转移到 {@code inFlightTasks}。
     */
    public boolean tryAcquireExecutionSlot() {
        lock.lock();
        try {
            if (bufferedMessages > 0 && inFlightTasks < concurrency) {
                bufferedMessages--;
                inFlightTasks++;
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 丢弃一条未执行的本地缓冲消息（如停机时主动 NAK 或宽限期耗尽放弃最后投递）。
     */
    public void onBufferedMessageDiscarded() {
        lock.lock();
        try {
            if (bufferedMessages <= 0) {
                throw new IllegalStateException("No buffered message permits available to discard");
            }
            bufferedMessages--;
            creditAvailable.signalAll();
            signalIdleIfEmptyLocked();
        } finally {
            lock.unlock();
        }
    }

    /**
     * 在途任务终态落地（ACK/NAK/TERM/REVOKED）后释放执行槽位并唤醒拉取线程。
     */
    public void onTaskCompleted() {
        lock.lock();
        try {
            if (inFlightTasks <= 0) {
                throw new IllegalStateException("No in-flight task permits available to release");
            }
            inFlightTasks--;
            creditAvailable.signalAll();
            signalIdleIfEmptyLocked();
        } finally {
            lock.unlock();
        }
    }

    /**
     * 停止接受新的 Pull 预占，并唤醒所有等待线程。
     */
    public void stop() {
        lock.lock();
        try {
            stopped = true;
            creditAvailable.signalAll();
            idle.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public int getPrefetch() {
        return prefetch;
    }

    public int getConcurrency() {
        return concurrency;
    }

    public int getInFlightTasks() {
        lock.lock();
        try {
            return inFlightTasks;
        } finally {
            lock.unlock();
        }
    }

    public int getBufferedMessages() {
        lock.lock();
        try {
            return bufferedMessages;
        } finally {
            lock.unlock();
        }
    }

    public int getInFlightPullRequested() {
        lock.lock();
        try {
            return inFlightPullRequested;
        } finally {
            lock.unlock();
        }
    }

    public int getOccupiedCount() {
        lock.lock();
        try {
            return occupiedLocked();
        } finally {
            lock.unlock();
        }
    }

    public boolean isIdle() {
        lock.lock();
        try {
            return occupiedLocked() == 0;
        } finally {
            lock.unlock();
        }
    }

    public boolean isStopped() {
        lock.lock();
        try {
            return stopped;
        } finally {
            lock.unlock();
        }
    }

    private int occupiedLocked() {
        return inFlightTasks + bufferedMessages + inFlightPullRequested;
    }

    private int availableLocked() {
        return Math.max(0, prefetch - occupiedLocked());
    }

    private void signalIdleIfEmptyLocked() {
        if (occupiedLocked() == 0) {
            idle.signalAll();
        }
    }
}
