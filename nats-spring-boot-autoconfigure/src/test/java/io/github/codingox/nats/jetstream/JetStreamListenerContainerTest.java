// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.codingox.nats.annotation.AckMode;
import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.codec.JacksonNatsMessageCodec;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.NatsNonRetryableException;
import io.github.codingox.nats.jetstream.support.PullFetchSource;
import io.github.codingox.nats.listener.support.ListenerInvocationMode;
import io.github.codingox.nats.listener.support.NatsListenerMethodInvoker;
import io.nats.client.Connection;
import io.nats.client.JetStreamStatusCheckedException;
import io.nats.client.JetStreamStatusException;
import io.nats.client.Message;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import io.nats.client.impl.NatsJetStreamMetaData;
import io.nats.client.support.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.util.ReflectionUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link JetStreamListenerContainer} 核心状态机单元测试（覆盖流控、确认模式、续期撤销、优雅停机、故障重绑与重连退避）。
 */
class JetStreamListenerContainerTest {

    private final NatsMessageCodec codec = new JacksonNatsMessageCodec(new ObjectMapper());
    private ScheduledExecutorService sharedTimer;

    @BeforeEach
    void setUp() {
        sharedTimer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "test-js-timer");
            t.setDaemon(true);
            return t;
        });
    }

    @AfterEach
    void tearDown() {
        sharedTimer.shutdownNow();
    }

    @Test
    void enforcesPrefetchAndConcurrencyForAsyncAutoListener() throws Exception {
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();
        CountDownLatch twoStarted = new CountDownLatch(2);
        CompletableFuture<Void> gate = new CompletableFuture<>();
        AtomicInteger totalCompleted = new AtomicInteger();

        class AsyncHandler {
            CompletableFuture<Void> handle(String payload) {
                int now = active.incrementAndGet();
                maxActive.accumulateAndGet(now, Math::max);
                twoStarted.countDown();
                return gate.thenRun(() -> {
                    active.decrementAndGet();
                    totalCompleted.incrementAndGet();
                });
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message m1 = mockJsMessage("order.created", "1", 1, 1);
        Message m2 = mockJsMessage("order.created", "2", 2, 1);
        Message m3 = mockJsMessage("order.created", "3", 3, 1);
        Message m4 = mockJsMessage("order.created", "4", 4, 1);
        source.enqueue(m1, m2, m3, m4);

        JetStreamListenerContainer container = buildContainer(
                "async-flow",
                new AsyncHandler(),
                "handle",
                AckMode.AUTO,
                2,
                3,
                false,
                Duration.ofMinutes(5),
                Duration.ofSeconds(5),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(twoStarted.await(3, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(100);
        // concurrency=2, prefetch=3：最多同时执行 2 个，且总拉取量绝不超过 3
        assertThat(maxActive.get()).isEqualTo(2);
        assertThat(source.totalDelivered()).isEqualTo(3);
        verify(m1, never()).ack();
        verify(m2, never()).ack();

        // 放行异步任务后应继续拉取第 4 条并全部 ack
        gate.complete(null);
        verify(m1, timeout(3000)).ack();
        verify(m2, timeout(3000)).ack();
        verify(m3, timeout(3000)).ack();
        verify(m4, timeout(3000)).ack();
        assertThat(totalCompleted.get()).isEqualTo(4);

        container.stop(Duration.ofSeconds(2));
        assertThat(container.isRunning()).isFalse();
    }

    @Test
    void autoModeRoutesTermNakWithDelayAndExhaustedNak() throws Exception {
        class FailingHandler {
            void handle(String payload) {
                if ("non-retryable".equals(payload)) {
                    throw new NatsNonRetryableException("poison");
                }
                throw new IllegalStateException("transient failure");
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message nonRetryable = mockJsMessage("order.created", "non-retryable", 1, 1);
        Message retryable = mockJsMessage("order.created", "boom", 2, 1);
        Message exhausted = mockJsMessage("order.created", "boom", 3, 3);
        source.enqueue(nonRetryable, retryable, exhausted);

        DefaultJetStreamFailureHandler handler = new DefaultJetStreamFailureHandler(
                Duration.ofMillis(200), 2.0, Duration.ofSeconds(5));
        JetStreamListenerContainer container = buildContainer(
                "auto-fail",
                new FailingHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofMinutes(5),
                Duration.ofSeconds(5),
                consumerConfig(Duration.ofSeconds(30), 3),
                source,
                mock(JetStreamResourceManager.class),
                handler,
                mockConnectedConnection());

        container.start();
        verify(nonRetryable, timeout(3000)).term();
        verify(retryable, timeout(3000)).nakWithDelay(Duration.ofMillis(200));
        verify(exhausted, timeout(3000)).nak();
        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void fallsBackToDefaultHandlerWhenCustomFailureHandlerThrowsOrReturnsNull() throws Exception {
        class AlwaysFailHandler {
            void handle(String payload) {
                throw new RuntimeException("boom");
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message throwCase = mockJsMessage("order.created", "a", 1, 1);
        Message nullCase = mockJsMessage("order.created", "b", 2, 3);
        source.enqueue(throwCase, nullCase);

        JetStreamFailureHandler brokenHandler = ctx -> {
            if (ctx.streamSequence() == 1) {
                throw new IllegalStateException("handler crashed");
            }
            return null;
        };

        JetStreamListenerContainer container = buildContainer(
                "broken-handler",
                new AlwaysFailHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofMinutes(5),
                Duration.ofSeconds(5),
                consumerConfig(Duration.ofSeconds(30), 3),
                source,
                mock(JetStreamResourceManager.class),
                brokenHandler,
                mockConnectedConnection());

        container.start();
        verify(throwCase, timeout(3000)).nakWithDelay(Duration.ofMillis(100));
        verify(nullCase, timeout(3000)).nak();
        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void manualModeHandlesAckDeserTermForgotAckAndExceptionAfterAck() throws Exception {
        record Payload(String name) {}

        AtomicInteger forgotCalled = new AtomicInteger();
        AtomicReference<Throwable> duplicateAckErr = new AtomicReference<>();

        class ManualHandler {
            void handle(Payload payload, JetStreamAcknowledgment ack) {
                switch (payload.name()) {
                    case "ok" -> ack.ack();
                    case "forgot" -> forgotCalled.incrementAndGet();
                    case "throw-after-ack" -> {
                        ack.ack();
                        assertThatThrownBy(ack::nak).isInstanceOf(IllegalStateException.class);
                        throw new RuntimeException("post-ack failure");
                    }
                    case "dup" -> {
                        ack.ack();
                        try {
                            ack.ack();
                        } catch (Throwable ex) {
                            duplicateAckErr.set(ex);
                        }
                    }
                    default -> ack.nak();
                }
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message okMsg = mockJsMessage("order.created", codec.encode(new Payload("ok")), 1, 1);
        Message badJson = mockJsMessage("order.created", "not-json".getBytes(StandardCharsets.UTF_8), 2, 1);
        Message forgotMsg = mockJsMessage("order.created", codec.encode(new Payload("forgot")), 3, 1);
        Message postAckErr = mockJsMessage("order.created", codec.encode(new Payload("throw-after-ack")), 4, 1);
        Message dupMsg = mockJsMessage("order.created", codec.encode(new Payload("dup")), 5, 1);
        source.enqueue(okMsg, badJson, forgotMsg, postAckErr, dupMsg);

        JetStreamListenerContainer container = buildContainer(
                "manual-test",
                new ManualHandler(),
                "handle",
                AckMode.MANUAL,
                1,
                1,
                false,
                Duration.ofMinutes(5),
                Duration.ofSeconds(5),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        verify(okMsg, timeout(3000)).ack();
        verify(badJson, timeout(3000)).term();
        verify(postAckErr, timeout(3000)).ack();
        verify(dupMsg, timeout(3000)).ack();
        Thread.sleep(150);

        assertThat(forgotCalled.get()).isEqualTo(1);
        verify(forgotMsg, never()).ack();
        verify(forgotMsg, never()).nak();
        verify(forgotMsg, never()).term();
        verify(postAckErr, never()).nak();
        verify(postAckErr, never()).term();
        assertThat(duplicateAckErr.get()).isInstanceOf(IllegalStateException.class);

        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void renewsInProgressAndRevokesOnMaxDurationPreventingLateAck() throws Exception {
        CompletableFuture<Void> slowGate = new CompletableFuture<>();
        AtomicBoolean cancelledObserved = new AtomicBoolean(false);
        CountDownLatch started = new CountDownLatch(1);

        class SlowAsyncHandler {
            CompletableFuture<Void> handle(String payload) {
                started.countDown();
                slowGate.whenComplete((v, err) -> {
                    if (err != null) {
                        cancelledObserved.set(true);
                    }
                });
                return slowGate;
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message msg = mockJsMessage("order.created", "slow", 1, 1);
        source.enqueue(msg);

        JetStreamListenerContainer container = buildContainer(
                "auto-renew",
                new SlowAsyncHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                true,
                Duration.ofMillis(450),
                Duration.ofSeconds(5),
                consumerConfig(Duration.ofMillis(300), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
        // ackWait=300ms -> interval=100ms，maxDuration=450ms 内至少应续期 2 次
        verify(msg, timeout(1500).atLeast(2)).inProgress();
        Thread.sleep(600);
        assertThat(cancelledObserved).isTrue();

        // 即使迟到完成也不得再发送 ack()
        slowGate.complete(null);
        Thread.sleep(100);
        verify(msg, never()).ack();
        verify(msg, never()).nak();

        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void gracefulShutdownNaksNonLastBufferedAndRunsLastDeliveryWithinGrace() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CompletableFuture<Void> firstGate = new CompletableFuture<>();
        CountDownLatch lastStarted = new CountDownLatch(1);
        AtomicInteger processedCount = new AtomicInteger();

        class ShutdownHandler {
            CompletableFuture<Void> handle(String payload) {
                processedCount.incrementAndGet();
                if ("in-flight".equals(payload)) {
                    firstStarted.countDown();
                    return firstGate;
                }
                if ("last-delivery".equals(payload)) {
                    lastStarted.countDown();
                }
                return CompletableFuture.completedFuture(null);
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message inFlight = mockJsMessage("order.created", "in-flight", 1, 1);
        Message bufferedRetryable = mockJsMessage("order.created", "retryable", 2, 1);
        Message bufferedLast = mockJsMessage("order.created", "last-delivery", 3, 3);
        source.enqueue(inFlight, bufferedRetryable, bufferedLast);

        JetStreamListenerContainer container = buildContainer(
                "graceful-stop",
                new ShutdownHandler(),
                "handle",
                AckMode.AUTO,
                1,
                3,
                false,
                Duration.ofMinutes(5),
                Duration.ofSeconds(3),
                consumerConfig(Duration.ofSeconds(30), 3),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(firstStarted.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(source.waitForDelivered(3, 3000)).isTrue();

        // 异步触发停机：bufferedRetryable 应立即 nak；bufferedLast 不得 nak，需等 inFlight 完成后在宽限期内执行
        CompletableFuture<Void> stopFuture = CompletableFuture.runAsync(
                () -> container.stop(Duration.ofSeconds(3)));

        verify(bufferedRetryable, timeout(2000)).nak();
        verify(bufferedLast, never()).nak();
        assertThat(lastStarted.getCount()).isEqualTo(1);

        firstGate.complete(null);
        stopFuture.get(3, TimeUnit.SECONDS);

        verify(inFlight).ack();
        verify(bufferedLast).ack();
        verify(bufferedLast, never()).nak();
        assertThat(container.isRunning()).isFalse();
        assertThat(processedCount.get()).isEqualTo(2);
    }

    @Test
    void gracefulShutdownDropsUnstartedLastDeliveryWithoutAckOrNakAndRevokesExpiredInFlight() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CompletableFuture<Void> neverDone = new CompletableFuture<>();

        class HangingHandler {
            CompletableFuture<Void> handle(String payload) {
                firstStarted.countDown();
                return neverDone;
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message inFlight = mockJsMessage("order.created", "hang", 1, 1);
        Message bufferedLast = mockJsMessage("order.created", "last", 2, 2);
        source.enqueue(inFlight, bufferedLast);

        JetStreamListenerContainer container = buildContainer(
                "expired-stop",
                new HangingHandler(),
                "handle",
                AckMode.AUTO,
                1,
                2,
                false,
                Duration.ofMinutes(5),
                Duration.ofMillis(250),
                consumerConfig(Duration.ofSeconds(30), 2),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(firstStarted.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(source.waitForDelivered(2, 3000)).isTrue();

        container.stop(Duration.ofMillis(250));
        assertThat(container.isRunning()).isFalse();

        // 宽限期耗尽：bufferedLast 既不 ack 也不 nak；迟到完成的 inFlight 也绝不 ack
        neverDone.complete(null);
        Thread.sleep(100);
        verify(bufferedLast, never()).ack();
        verify(bufferedLast, never()).nak();
        verify(inFlight, never()).ack();
        verify(inFlight, never()).nak();
    }

    @Test
    void rebindsConsumerWhenDeletedAndRecoversAfterReconnect() throws Exception {
        AtomicInteger handled = new AtomicInteger();
        class SimpleHandler {
            void handle(String payload) {
                handled.incrementAndGet();
            }
        }

        Connection conn = mock(Connection.class);
        AtomicReference<Connection.Status> connStatus = new AtomicReference<>(Connection.Status.CONNECTED);
        when(conn.getStatus()).thenAnswer(inv -> connStatus.get());

        JetStreamResourceManager resourceManager = mock(JetStreamResourceManager.class);
        JetStreamBinding rebound = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        when(resourceManager.bind(any())).thenReturn(rebound);

        FakePullFetchSource source = new FakePullFetchSource();
        source.enqueueError(new JetStreamStatusCheckedException(
                new JetStreamStatusException(new Status(409, "Consumer Deleted"))));
        Message recovered = mockJsMessage("order.created", "after-rebind", 1, 1);
        source.enqueue(recovered);

        JetStreamListenerContainer container = buildContainer(
                "rebind-test",
                new SimpleHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofMinutes(5),
                Duration.ofSeconds(3),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                resourceManager,
                defaultHandler(),
                conn);

        container.start();
        verify(resourceManager, timeout(3000).times(1)).bind(any());
        verify(recovered, timeout(3000)).ack();

        // 模拟短暂断连后恢复
        connStatus.set(Connection.Status.RECONNECTING);
        Thread.sleep(150);
        Message afterReconnect = mockJsMessage("order.created", "after-reconnect", 2, 1);
        source.enqueue(afterReconnect);
        connStatus.set(Connection.Status.CONNECTED);

        verify(afterReconnect, timeout(3000)).ack();
        assertThat(source.invalidations()).isGreaterThanOrEqualTo(2);
        assertThat(handled.get()).isEqualTo(2);

        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void supportsRestartAndConcurrentStop() throws Exception {
        class EchoHandler {
            void handle(String payload) {
            }
        }

        JetStreamResourceManager resourceManager = mock(JetStreamResourceManager.class);
        JetStreamBinding rebound = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        when(resourceManager.bind(any())).thenReturn(rebound);

        FakePullFetchSource source = new FakePullFetchSource();
        Message first = mockJsMessage("order.created", "1", 1, 1);
        source.enqueue(first);

        JetStreamListenerContainer container = buildContainer(
                "restart-test",
                new EchoHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofMinutes(5),
                Duration.ofSeconds(3),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                resourceManager,
                defaultHandler(),
                mockConnectedConnection());

        // 首次启动使用 initialBinding，不重复调用 bind()
        container.start();
        verify(first, timeout(3000)).ack();
        verify(resourceManager, never()).bind(any());

        // 并发 stop 应全部等待完全停止后返回
        CompletableFuture<Void> s1 = CompletableFuture.runAsync(() -> container.stop(Duration.ofSeconds(2)));
        CompletableFuture<Void> s2 = CompletableFuture.runAsync(() -> container.stop(Duration.ofSeconds(2)));
        CompletableFuture.allOf(s1, s2).get(3, TimeUnit.SECONDS);
        assertThat(container.isRunning()).isFalse();

        // 重启应重新调用 bind() 并继续消费
        Message second = mockJsMessage("order.created", "2", 2, 1);
        source.enqueue(second);
        container.start();
        verify(resourceManager, timeout(3000).times(1)).bind(any());
        verify(second, timeout(3000)).ack();

        container.stop(Duration.ofSeconds(2));
        assertThat(source.openedCount()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void gracefulShutdownWaitsForBoundaryFinalDeliveryReturnedDuringPullJoin() throws Exception {
        CountDownLatch enteredFetch = new CountDownLatch(1);
        CountDownLatch releaseFetch = new CountDownLatch(1);
        CountDownLatch handlerFinished = new CountDownLatch(1);
        AtomicBoolean handlerStarted = new AtomicBoolean(false);
        Message boundaryLast = mockJsMessage("order.created", "boundary-last", 99, 3);

        PullFetchSource boundarySource = new PullFetchSource() {
            private final AtomicBoolean returned = new AtomicBoolean(false);

            @Override
            public PullBatch openFetch(String stream, String durable, int maxMessages, Duration expiresIn) {
                return new PullBatch() {
                    @Override
                    public Message nextMessage() {
                        if (returned.compareAndSet(false, true)) {
                            enteredFetch.countDown();
                            // 模拟 stop() 已执行完首次排水并进入 pullThread.join() 后才从网络返回最后投递消息
                            long deadline = System.currentTimeMillis() + 3000;
                            while (releaseFetch.getCount() > 0 && System.currentTimeMillis() < deadline) {
                                try {
                                    releaseFetch.await(20, TimeUnit.MILLISECONDS);
                                } catch (InterruptedException ignored) {
                                    // 忽略停机中断以精确复现网络边界恰好返回消息的窗口
                                }
                            }
                            return boundaryLast;
                        }
                        return null;
                    }

                    @Override
                    public void stop() {
                    }

                    @Override
                    public void close() {
                    }
                };
            }

            @Override
            public void invalidate() {
            }
        };

        class SlowLastHandler {
            void handle(String payload) throws InterruptedException {
                handlerStarted.set(true);
                Thread.sleep(150);
                handlerFinished.countDown();
            }
        }

        JetStreamListenerContainer container = buildContainer(
                "boundary-stop",
                new SlowLastHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofMinutes(5),
                Duration.ofSeconds(3),
                consumerConfig(Duration.ofSeconds(30), 3),
                boundarySource,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(enteredFetch.await(3, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Void> stopFuture = CompletableFuture.runAsync(
                () -> container.stop(Duration.ofSeconds(3)));
        // 等待 stop() 穿过首次空排水并进入 pullThread.join()
        Thread.sleep(100);
        releaseFetch.countDown();

        stopFuture.get(3, TimeUnit.SECONDS);
        assertThat(handlerStarted).isTrue();
        assertThat(handlerFinished.getCount()).isZero();
        verify(boundaryLast).ack();
        verify(boundaryLast, never()).nak();
    }

    @Test
    void autoDeliveryReleasesSlotWhenTimerSchedulingThrows() throws Exception {
        AtomicBoolean handlerCalled = new AtomicBoolean(false);
        class SimpleHandler {
            void handle(String payload) {
                handlerCalled.set(true);
            }
        }

        ScheduledExecutorService rejectingTimer = stubTimer((task, delay, unit) -> {
            throw new RejectedExecutionException("timer shut down");
        });

        FakePullFetchSource source = new FakePullFetchSource();
        Message msg = mockJsMessage("order.created", "1", 1, 1);
        source.enqueue(msg);

        ListenerInvocationMode mode = ListenerInvocationMode.JETSTREAM_AUTO;
        SimpleHandler target = new SimpleHandler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, findMethod(SimpleHandler.class, "handle"), SimpleHandler.class, mode, codec, s -> s);
        JetStreamResourceSpec spec = new JetStreamResourceSpec(
                "timer-reject", "order.created", "ORDERS", "d1", null, null, StartPolicy.ALL);
        JetStreamBinding initial = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        JetStreamListenerContainer container = new JetStreamListenerContainer(
                "timer-reject",
                spec,
                initial,
                AckMode.AUTO,
                true,
                1,
                1,
                true,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                mockConnectedConnection(),
                mock(JetStreamResourceManager.class),
                source,
                invoker,
                defaultHandler(),
                defaultHandler(),
                rejectingTimer);

        container.start();
        assertThat(source.waitForDelivered(1, 3000)).isTrue();
        Thread.sleep(100);
        // 定时调度失败不得泄漏槽位，也不得误调用业务或 ACK；容器必须能立即优雅停止
        long stopStart = System.currentTimeMillis();
        container.stop(Duration.ofSeconds(2));
        assertThat(System.currentTimeMillis() - stopStart).isLessThan(1500);
        assertThat(container.isRunning()).isFalse();
        assertThat(handlerCalled).isFalse();
        verify(msg, never()).ack();
    }

    @Test
    @SuppressWarnings("unchecked")
    void autoDeliverySkipsInvokeWhenRevokedBeforeInvoke() throws Exception {
        AtomicBoolean handlerCalled = new AtomicBoolean(false);
        class SimpleHandler {
            void handle(String payload) {
                handlerCalled.set(true);
            }
        }

        AtomicBoolean firstScheduled = new AtomicBoolean(false);
        ScheduledFuture<?> noopFuture = mock(ScheduledFuture.class);
        ScheduledExecutorService immediateRevokeTimer = stubTimer((task, delay, unit) -> {
            if (firstScheduled.compareAndSet(false, true)) {
                // 在 scheduleRenewalTimers 返回前立即触发 maxDuration 撤销回调并等待撤销落地
                task.run();
                try {
                    Thread.sleep(60);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
            return noopFuture;
        });

        FakePullFetchSource source = new FakePullFetchSource();
        Message msg = mockJsMessage("order.created", "1", 1, 1);
        source.enqueue(msg);

        SimpleHandler target = new SimpleHandler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, findMethod(SimpleHandler.class, "handle"), SimpleHandler.class,
                ListenerInvocationMode.JETSTREAM_AUTO, codec, s -> s);
        JetStreamResourceSpec spec = new JetStreamResourceSpec(
                "pre-invoke-revoke", "order.created", "ORDERS", "d1", null, null, StartPolicy.ALL);
        JetStreamBinding initial = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        JetStreamListenerContainer container = new JetStreamListenerContainer(
                "pre-invoke-revoke",
                spec,
                initial,
                AckMode.AUTO,
                true,
                1,
                1,
                true,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                mockConnectedConnection(),
                mock(JetStreamResourceManager.class),
                source,
                invoker,
                defaultHandler(),
                defaultHandler(),
                immediateRevokeTimer);

        container.start();
        assertThat(source.waitForDelivered(1, 3000)).isTrue();
        Thread.sleep(150);
        container.stop(Duration.ofSeconds(2));
        assertThat(handlerCalled).isFalse();
        verify(msg, never()).ack();
        verify(msg, never()).nak();
    }

    @Test
    void manualDeliveryRevokesInFlightAndSkipsRevokedDelayedDelivery() throws Exception {
        // (a) 在途 MANUAL 任务超过停机宽限期被撤销后，再调用 ack.ack() 必须抛 IllegalStateException 且不真正发送 ACK
        CountDownLatch inFlightStarted = new CountDownLatch(1);
        CountDownLatch allowAckAttempt = new CountDownLatch(1);
        CountDownLatch ackAttempted = new CountDownLatch(1);
        AtomicReference<Throwable> postRevokeAckError = new AtomicReference<>();
        AtomicInteger invokedCount = new AtomicInteger();

        class ManualHandler {
            void handle(String payload, JetStreamAcknowledgment ack) {
                invokedCount.incrementAndGet();
                inFlightStarted.countDown();
                try {
                    allowAckAttempt.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    // 预期停机超时触发中断，继续验证被撤销后的 ack() 守卫
                }
                try {
                    ack.ack();
                } catch (Throwable ex) {
                    postRevokeAckError.set(ex);
                } finally {
                    ackAttempted.countDown();
                }
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message inFlightMsg = mockJsMessage("order.created", "1", 1, 1);
        source.enqueue(inFlightMsg);

        JetStreamListenerContainer container = buildContainer(
                "manual-expire",
                new ManualHandler(),
                "handle",
                AckMode.MANUAL,
                1,
                1,
                false,
                Duration.ofMinutes(5),
                Duration.ofMillis(200),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(inFlightStarted.await(3, TimeUnit.SECONDS)).isTrue();

        container.stop(Duration.ofMillis(200));
        allowAckAttempt.countDown();
        assertThat(ackAttempted.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(postRevokeAckError.get())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("revoked");
        verify(inFlightMsg, never()).ack();

        // (b) 延迟调度的 MANUAL 任务在 run() 执行前已被 onShutdownExpired() 撤销时，绝不得再进入业务方法
        AtomicBoolean delayedInvoked = new AtomicBoolean(false);
        class DelayedManualHandler {
            void handle(String payload, JetStreamAcknowledgment ack) {
                delayedInvoked.set(true);
                ack.ack();
            }
        }
        Message delayedMsg = mockJsMessage("order.created", "2", 2, 1);
        JetStreamListenerContainer delayedContainer = buildContainer(
                "manual-delayed-revoke",
                new DelayedManualHandler(),
                "handle",
                AckMode.MANUAL,
                1,
                1,
                false,
                Duration.ofMinutes(5),
                Duration.ofMillis(200),
                consumerConfig(Duration.ofSeconds(30), 5),
                new FakePullFetchSource(),
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        // 通过构造内部会话与 ManualDelivery 确定性复现「先撤销、后执行 run()」竞态窗口
        Class<?> sessionClass = Class.forName(JetStreamListenerContainer.class.getName() + "$Session");
        var sessionCtor = sessionClass.getDeclaredConstructor(
                JetStreamBinding.class, int.class, int.class, String.class);
        sessionCtor.setAccessible(true);
        Object session = sessionCtor.newInstance(
                binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5)), 1, 1, "manual-delayed-revoke");
        var ledger = (io.github.codingox.nats.jetstream.support.PullCreditLedger)
                org.springframework.test.util.ReflectionTestUtils.getField(session, "ledger");
        ledger.tryReservePullBatch(1);
        ledger.onMessageReceived();
        ledger.onPullCompleted(0);
        assertThat(ledger.tryAcquireExecutionSlot()).isTrue();
        org.springframework.test.util.ReflectionTestUtils.setField(session, "inFlightCount", 1);

        Class<?> manualClass = Class.forName(JetStreamListenerContainer.class.getName() + "$ManualDelivery");
        var manualCtor = manualClass.getDeclaredConstructor(
                JetStreamListenerContainer.class, sessionClass, Message.class);
        manualCtor.setAccessible(true);
        Object manualDelivery = manualCtor.newInstance(delayedContainer, session, delayedMsg);

        var expireMethod = manualClass.getDeclaredMethod("onShutdownExpired");
        expireMethod.setAccessible(true);
        assertThat((Boolean) expireMethod.invoke(manualDelivery)).isTrue();

        var runMethod = manualClass.getDeclaredMethod("run");
        runMethod.setAccessible(true);
        runMethod.invoke(manualDelivery);

        assertThat(delayedInvoked).isFalse();
        verify(delayedMsg, never()).ack();
        assertThat(ledger.isIdle()).isTrue();
    }

    @Test
    void stopsContainerWhenConnectionClosesAndAllowsRestart() throws Exception {
        class EchoHandler {
            void handle(String payload) {
            }
        }

        Connection conn = mock(Connection.class);
        AtomicReference<Connection.Status> status = new AtomicReference<>(Connection.Status.CLOSED);
        when(conn.getStatus()).thenAnswer(inv -> status.get());

        JetStreamResourceManager resourceManager = mock(JetStreamResourceManager.class);
        JetStreamBinding rebound = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        when(resourceManager.bind(any())).thenReturn(rebound);

        FakePullFetchSource source = new FakePullFetchSource();
        JetStreamListenerContainer container = buildContainer(
                "conn-closed",
                new EchoHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofMinutes(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                resourceManager,
                defaultHandler(),
                conn);

        container.start();
        long deadline = System.currentTimeMillis() + 2000;
        while (container.isRunning() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertThat(container.isRunning()).isFalse();

        // 连接恢复后必须能安全重新 start() 并继续消费
        status.set(Connection.Status.CONNECTED);
        Message msg = mockJsMessage("order.created", "after-reopen", 1, 1);
        source.enqueue(msg);
        container.start();
        assertThat(container.isRunning()).isTrue();
        verify(msg, timeout(3000)).ack();

        container.stop(Duration.ofSeconds(2));
        assertThat(container.isRunning()).isFalse();
    }

    private JetStreamListenerContainer buildContainer(
            String id,
            Object target,
            String methodName,
            AckMode ackMode,
            int concurrency,
            int prefetch,
            boolean autoInProgress,
            Duration maxDuration,
            Duration stopTimeout,
            ConsumerConfiguration cfg,
            PullFetchSource source,
            JetStreamResourceManager resourceManager,
            JetStreamFailureHandler failureHandler,
            Connection connection) {
        ListenerInvocationMode mode = ackMode == AckMode.MANUAL
                ? ListenerInvocationMode.JETSTREAM_MANUAL
                : ListenerInvocationMode.JETSTREAM_AUTO;
        Method method = findMethod(target.getClass(), methodName);
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, method, target.getClass(), mode, codec, s -> s);
        JetStreamResourceSpec spec = new JetStreamResourceSpec(
                id, "order.created", "ORDERS", "d1", null, null, StartPolicy.ALL);
        JetStreamBinding initial = binding("ORDERS", "d1", cfg);
        DefaultJetStreamFailureHandler fallback = new DefaultJetStreamFailureHandler(
                Duration.ofMillis(100), 2.0, Duration.ofSeconds(1));
        return new JetStreamListenerContainer(
                id,
                spec,
                initial,
                ackMode,
                true,
                concurrency,
                prefetch,
                autoInProgress,
                maxDuration,
                stopTimeout,
                connection,
                resourceManager,
                source,
                invoker,
                failureHandler,
                fallback,
                sharedTimer);
    }

    @FunctionalInterface
    private interface ScheduleAction {
        ScheduledFuture<?> schedule(Runnable task, long delay, TimeUnit unit);
    }

    private static ScheduledExecutorService stubTimer(ScheduleAction action) {
        return (ScheduledExecutorService) Proxy.newProxyInstance(
                JetStreamListenerContainerTest.class.getClassLoader(),
                new Class<?>[]{ScheduledExecutorService.class},
                (proxy, method, args) -> {
                    if ("schedule".equals(method.getName()) && args != null && args.length == 3) {
                        Runnable runnable = switch (args[0]) {
                            case Runnable r -> r;
                            case Callable<?> c -> () -> {
                                try {
                                    c.call();
                                } catch (Exception ex) {
                                    throw new RuntimeException(ex);
                                }
                            };
                            default -> throw new IllegalArgumentException("Unexpected task: " + args[0]);
                        };
                        return action.schedule(runnable, (Long) args[1], (TimeUnit) args[2]);
                    }
                    return null;
                });
    }

    private static DefaultJetStreamFailureHandler defaultHandler() {
        return new DefaultJetStreamFailureHandler(Duration.ofMillis(100), 2.0, Duration.ofSeconds(1));
    }

    private static Connection mockConnectedConnection() {
        Connection conn = mock(Connection.class);
        when(conn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        return conn;
    }

    private static ConsumerConfiguration consumerConfig(Duration ackWait, long maxDeliver) {
        return ConsumerConfiguration.builder()
                .durable("d1")
                .ackPolicy(AckPolicy.Explicit)
                .filterSubject("order.created")
                .ackWait(ackWait)
                .maxDeliver(maxDeliver)
                .build();
    }

    private static JetStreamBinding binding(String stream, String durable, ConsumerConfiguration cfg) {
        StreamInfo streamInfo = mock(StreamInfo.class);
        when(streamInfo.getConfiguration()).thenReturn(
                StreamConfiguration.builder().name(stream).subjects("order.>").build());
        ConsumerInfo consumerInfo = mock(ConsumerInfo.class);
        when(consumerInfo.getConsumerConfiguration()).thenReturn(cfg);
        return new JetStreamBinding(stream, durable, "order.created", streamInfo, consumerInfo, false, false);
    }

    private static Message mockJsMessage(String subject, String payload, long streamSeq, long deliveredCount) {
        return mockJsMessage(subject, payload.getBytes(StandardCharsets.UTF_8), streamSeq, deliveredCount);
    }

    private static Message mockJsMessage(String subject, byte[] data, long streamSeq, long deliveredCount) {
        Message msg = mock(Message.class);
        NatsJetStreamMetaData meta = mock(NatsJetStreamMetaData.class);
        when(meta.streamSequence()).thenReturn(streamSeq);
        when(meta.deliveredCount()).thenReturn(deliveredCount);
        when(msg.getSubject()).thenReturn(subject);
        when(msg.getData()).thenReturn(data);
        when(msg.metaData()).thenReturn(meta);
        return msg;
    }

    private static Method findMethod(Class<?> type, String name) {
        for (Method m : ReflectionUtils.getDeclaredMethods(type)) {
            if (m.getName().equals(name)) {
                return m;
            }
        }
        throw new IllegalArgumentException("Method not found: " + name);
    }

    private static final class FakePullFetchSource implements PullFetchSource {
        private final BlockingQueue<Object> items = new LinkedBlockingQueue<>();
        private final AtomicInteger delivered = new AtomicInteger();
        private final AtomicInteger invalidations = new AtomicInteger();
        private final AtomicInteger opened = new AtomicInteger();

        void enqueue(Message... messages) {
            for (Message m : messages) {
                items.add(m);
            }
        }

        void enqueueError(JetStreamStatusCheckedException ex) {
            items.add(ex);
        }

        int totalDelivered() {
            return delivered.get();
        }

        int invalidations() {
            return invalidations.get();
        }

        int openedCount() {
            return opened.get();
        }

        boolean waitForDelivered(int expected, long timeoutMs) throws InterruptedException {
            long deadline = System.currentTimeMillis() + timeoutMs;
            while (System.currentTimeMillis() < deadline) {
                if (delivered.get() >= expected) {
                    return true;
                }
                Thread.sleep(10);
            }
            return delivered.get() >= expected;
        }

        @Override
        public PullBatch openFetch(String stream, String durable, int maxMessages, Duration expiresIn) throws IOException {
            opened.incrementAndGet();
            return new PullBatch() {
                private final AtomicBoolean stopped = new AtomicBoolean(false);
                private int returned = 0;

                @Override
                public Message nextMessage() throws InterruptedException, JetStreamStatusCheckedException {
                    if (stopped.get() || returned >= maxMessages) {
                        return null;
                    }
                    Object next = items.poll(100, TimeUnit.MILLISECONDS);
                    if (next == null || stopped.get()) {
                        return null;
                    }
                    if (next instanceof JetStreamStatusCheckedException ex) {
                        throw ex;
                    }
                    returned++;
                    delivered.incrementAndGet();
                    return (Message) next;
                }

                @Override
                public void stop() {
                    stopped.set(true);
                }

                @Override
                public void close() {
                    stopped.set(true);
                }
            };
        }

        @Override
        public void invalidate() {
            invalidations.incrementAndGet();
        }
    }
}
