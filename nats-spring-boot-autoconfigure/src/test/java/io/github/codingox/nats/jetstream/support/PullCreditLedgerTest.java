// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link PullCreditLedger} 单元测试：验证 {@code prefetch} 与 {@code concurrency} 额度账本及并发不变量。
 */
class PullCreditLedgerTest {

    @Test
    void validatesConstructorBounds() {
        assertThatThrownBy(() -> new PullCreditLedger(0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PullCreditLedger(2, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void accountsExactLifecycleAcrossReserveReceiveDispatchAndComplete() {
        PullCreditLedger ledger = new PullCreditLedger(2, 4);

        assertThat(ledger.getConcurrency()).isEqualTo(2);
        assertThat(ledger.getPrefetch()).isEqualTo(4);
        assertThat(ledger.isIdle()).isTrue();
        assertThat(ledger.isStopped()).isFalse();

        // 首次申请全部可用额度（4）
        assertThat(ledger.tryReservePullBatch(0)).isEqualTo(4);
        assertThat(ledger.getInFlightPullRequested()).isEqualTo(4);
        assertThat(ledger.getOccupiedCount()).isEqualTo(4);
        assertThat(ledger.isIdle()).isFalse();
        assertThat(ledger.tryReservePullBatch(0)).isZero();

        // 收到 3 条消息，剩余 1 条未返回额度在拉取结束时释放
        ledger.onMessageReceived();
        ledger.onMessageReceived();
        ledger.onMessageReceived();
        assertThat(ledger.getInFlightPullRequested()).isEqualTo(1);
        assertThat(ledger.getBufferedMessages()).isEqualTo(3);

        ledger.onPullCompleted(1);
        assertThat(ledger.getInFlightPullRequested()).isZero();
        assertThat(ledger.getOccupiedCount()).isEqualTo(3);

        // 最多仅允许 2 个执行槽位（受 concurrency=2 约束）
        assertThat(ledger.tryAcquireExecutionSlot()).isTrue();
        assertThat(ledger.tryAcquireExecutionSlot()).isTrue();
        assertThat(ledger.tryAcquireExecutionSlot()).isFalse();
        assertThat(ledger.getInFlightTasks()).isEqualTo(2);
        assertThat(ledger.getBufferedMessages()).isEqualTo(1);

        // 此时占用为 2 + 1 + 0 = 3，可补拉 1 条
        assertThat(ledger.tryReservePullBatch(0)).isEqualTo(1);
        assertThat(ledger.getOccupiedCount()).isEqualTo(4);

        // 完成 1 个任务后释放执行槽位并可派发缓冲消息
        ledger.onTaskCompleted();
        assertThat(ledger.getInFlightTasks()).isEqualTo(1);
        assertThat(ledger.tryAcquireExecutionSlot()).isTrue();
        assertThat(ledger.getInFlightTasks()).isEqualTo(2);
        assertThat(ledger.getBufferedMessages()).isZero();

        // 空拉取归还额度
        ledger.onPullCompleted(1);
        assertThat(ledger.getInFlightPullRequested()).isZero();

        // 完成剩余任务回到空闲
        ledger.onTaskCompleted();
        ledger.onTaskCompleted();
        assertThat(ledger.getOccupiedCount()).isZero();
        assertThat(ledger.isIdle()).isTrue();
    }

    @Test
    void respectsMaxBatchCapWhenReserving() {
        PullCreditLedger ledger = new PullCreditLedger(2, 10);

        assertThat(ledger.tryReservePullBatch(3)).isEqualTo(3);
        assertThat(ledger.getInFlightPullRequested()).isEqualTo(3);
        assertThat(ledger.tryReservePullBatch(4)).isEqualTo(4);
        assertThat(ledger.getInFlightPullRequested()).isEqualTo(7);
        assertThat(ledger.tryReservePullBatch(10)).isEqualTo(3);
        assertThat(ledger.getOccupiedCount()).isEqualTo(10);
        assertThat(ledger.tryReservePullBatch(1)).isZero();
    }

    @Test
    void discardsBufferedMessageAndRestoresIdleState() {
        PullCreditLedger ledger = new PullCreditLedger(1, 2);

        assertThat(ledger.tryReservePullBatch(0)).isEqualTo(2);
        ledger.onMessageReceived();
        ledger.onMessageReceived();
        ledger.onPullCompleted(0);

        assertThat(ledger.getBufferedMessages()).isEqualTo(2);
        ledger.onBufferedMessageDiscarded();
        assertThat(ledger.getBufferedMessages()).isEqualTo(1);
        assertThat(ledger.isIdle()).isFalse();

        ledger.onBufferedMessageDiscarded();
        assertThat(ledger.getBufferedMessages()).isZero();
        assertThat(ledger.isIdle()).isTrue();
    }

    @Test
    void guardsInvalidStateTransitions() {
        PullCreditLedger ledger = new PullCreditLedger(1, 2);

        assertThatThrownBy(ledger::onMessageReceived)
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ledger::onBufferedMessageDiscarded)
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ledger::onTaskCompleted)
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> ledger.onPullCompleted(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ledger.onPullCompleted(1))
                .isInstanceOf(IllegalStateException.class);

        assertThat(ledger.tryReservePullBatch(0)).isEqualTo(2);
        assertThatThrownBy(() -> ledger.onPullCompleted(3))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void awaitPullBatchUnblocksOnTaskCompletedAndOnStop() throws Exception {
        PullCreditLedger ledger = new PullCreditLedger(1, 1);
        assertThat(ledger.awaitPullBatch(0)).isEqualTo(1);
        ledger.onMessageReceived();
        ledger.onPullCompleted(0);
        assertThat(ledger.tryAcquireExecutionSlot()).isTrue();

        CountDownLatch waiterStarted = new CountDownLatch(1);
        AtomicInteger reservedRef = new AtomicInteger(-1);
        Thread waiter = Thread.ofVirtual().start(() -> {
            waiterStarted.countDown();
            try {
                reservedRef.set(ledger.awaitPullBatch(0));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        });

        assertThat(waiterStarted.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(50);
        assertThat(reservedRef.get()).isEqualTo(-1);

        ledger.onTaskCompleted();
        waiter.join(2000);
        assertThat(waiter.isAlive()).isFalse();
        assertThat(reservedRef.get()).isEqualTo(1);

        // 额度被再次占满后，stop() 必须立即唤醒等待线程并返回 0
        CountDownLatch stopWaiterStarted = new CountDownLatch(1);
        AtomicInteger stopReservedRef = new AtomicInteger(-1);
        Thread stopWaiter = Thread.ofVirtual().start(() -> {
            stopWaiterStarted.countDown();
            try {
                stopReservedRef.set(ledger.awaitPullBatch(0));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        });

        assertThat(stopWaiterStarted.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(50);
        assertThat(stopReservedRef.get()).isEqualTo(-1);

        ledger.stop();
        assertThat(ledger.isStopped()).isTrue();
        stopWaiter.join(2000);
        assertThat(stopWaiter.isAlive()).isFalse();
        assertThat(stopReservedRef.get()).isZero();
        assertThat(ledger.tryReservePullBatch(0)).isZero();
    }

    @Test
    void concurrentStressNeverViolatesPrefetchOrConcurrencyInvariants() throws Exception {
        int concurrency = 4;
        int prefetch = 8;
        int totalMessages = 400;
        PullCreditLedger ledger = new PullCreditLedger(concurrency, prefetch);
        AtomicInteger completed = new AtomicInteger();
        AtomicBoolean violated = new AtomicBoolean(false);
        AtomicInteger produced = new AtomicInteger();

        try (ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor()) {
            Thread puller = Thread.ofVirtual().start(() -> {
                try {
                    while (produced.get() < totalMessages && !ledger.isStopped()) {
                        int batch = ledger.awaitPullBatch(3);
                        if (batch <= 0) {
                            break;
                        }
                        int received = 0;
                        try {
                            for (int i = 0; i < batch; i++) {
                                if (produced.incrementAndGet() > totalMessages) {
                                    break;
                                }
                                ledger.onMessageReceived();
                                received++;
                                checkInvariants(ledger, concurrency, prefetch, violated);
                            }
                        } finally {
                            ledger.onPullCompleted(batch - received);
                        }
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            });

            List<Future<?>> dispatchFutures = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                dispatchFutures.add(workers.submit(() -> {
                    while (completed.get() < totalMessages && !violated.get()) {
                        if (ledger.tryAcquireExecutionSlot()) {
                            checkInvariants(ledger, concurrency, prefetch, violated);
                            Thread.yield();
                            ledger.onTaskCompleted();
                            completed.incrementAndGet();
                        } else {
                            Thread.yield();
                        }
                    }
                }));
            }

            for (Future<?> f : dispatchFutures) {
                f.get(10, TimeUnit.SECONDS);
            }
            ledger.stop();
            puller.join(5000);
        }

        assertThat(violated).isFalse();
        assertThat(completed.get()).isEqualTo(totalMessages);
        assertThat(ledger.isIdle()).isTrue();
    }

    @Test
    void timedAwaitPullBatchReturnsMinusOneOnTimeoutZeroOnStopAndBatchWhenAvailable() throws Exception {
        PullCreditLedger ledger = new PullCreditLedger(1, 1);

        assertThat(ledger.awaitPullBatch(1, Duration.ofMillis(50))).isEqualTo(1);
        ledger.onMessageReceived();
        ledger.onPullCompleted(0);
        assertThat(ledger.tryAcquireExecutionSlot()).isTrue();

        // 满额且无释放时必须在超时后返回 -1，且不破坏已有占用计数
        assertThat(ledger.awaitPullBatch(1, Duration.ofMillis(50))).isEqualTo(-1);
        assertThat(ledger.getOccupiedCount()).isEqualTo(1);

        // 释放槽位后立即返回可用批量
        ledger.onTaskCompleted();
        assertThat(ledger.awaitPullBatch(1, Duration.ofSeconds(1))).isEqualTo(1);
        ledger.onPullCompleted(1);

        // 停止后立即返回 0
        ledger.stop();
        assertThat(ledger.awaitPullBatch(1, Duration.ofSeconds(1))).isZero();
    }

    private static void checkInvariants(
            PullCreditLedger ledger,
            int concurrency,
            int prefetch,
            AtomicBoolean violated) {
        if (ledger.getOccupiedCount() > prefetch || ledger.getInFlightTasks() > concurrency) {
            violated.set(true);
        }
    }
}
