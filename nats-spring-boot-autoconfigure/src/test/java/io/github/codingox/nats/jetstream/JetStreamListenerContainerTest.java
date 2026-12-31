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
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.exception.NatsNonRetryableException;
import io.github.codingox.nats.jetstream.support.PullCreditLedger;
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
import static org.mockito.Mockito.times;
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

    @Test
    void deliveriesSkipInvokeAndBlockAckWhenGraceExpired() throws Exception {
        // 切片 1 (P0): graceExpired=true 后进入 run() 的 AutoDelivery 与 ManualDelivery 均不得调用业务方法或 ACK
        AtomicBoolean autoInvoked = new AtomicBoolean(false);
        class AutoHandler {
            void handle(String payload) {
                autoInvoked.set(true);
            }
        }

        Message autoMsg = mockJsMessage("order.created", "late-auto", 1, 1);
        JetStreamListenerContainer autoContainer = buildContainer(
                "grace-auto",
                new AutoHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofSeconds(30), 5),
                new FakePullFetchSource(),
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        Class<?> sessionClass = Class.forName(JetStreamListenerContainer.class.getName() + "$Session");
        var sessionCtor = sessionClass.getDeclaredConstructor(
                JetStreamBinding.class, int.class, int.class, String.class);
        sessionCtor.setAccessible(true);
        Object autoSession = sessionCtor.newInstance(
                binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5)), 1, 1, "grace-auto");
        PullCreditLedger autoLedger = (PullCreditLedger)
                org.springframework.test.util.ReflectionTestUtils.getField(autoSession, "ledger");
        autoLedger.tryReservePullBatch(1);
        autoLedger.onMessageReceived();
        autoLedger.onPullCompleted(0);
        assertThat(autoLedger.tryAcquireExecutionSlot()).isTrue();
        org.springframework.test.util.ReflectionTestUtils.setField(autoSession, "inFlightCount", 1);
        org.springframework.test.util.ReflectionTestUtils.setField(autoSession, "graceExpired", true);

        Class<?> autoClass = Class.forName(JetStreamListenerContainer.class.getName() + "$AutoDelivery");
        var autoCtor = autoClass.getDeclaredConstructor(
                JetStreamListenerContainer.class, sessionClass, Message.class, ConsumerConfiguration.class);
        autoCtor.setAccessible(true);
        Object autoDelivery = autoCtor.newInstance(
                autoContainer, autoSession, autoMsg, consumerConfig(Duration.ofSeconds(30), 5));
        var autoRun = autoClass.getDeclaredMethod("run");
        autoRun.setAccessible(true);
        autoRun.invoke(autoDelivery);

        assertThat(autoInvoked).isFalse();
        verify(autoMsg, never()).ack();
        assertThat(autoLedger.isIdle()).isTrue();

        // MANUAL: 未调 onShutdownExpired() 仅置 graceExpired=true 时，run() 必须跳过且 ack 句柄立即拒绝操作
        AtomicBoolean manualInvoked = new AtomicBoolean(false);
        class ManualHandler {
            void handle(String payload, JetStreamAcknowledgment ack) {
                manualInvoked.set(true);
                ack.ack();
            }
        }

        Message manualMsg = mockJsMessage("order.created", "late-manual", 2, 1);
        JetStreamListenerContainer manualContainer = buildContainer(
                "grace-manual",
                new ManualHandler(),
                "handle",
                AckMode.MANUAL,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofSeconds(30), 5),
                new FakePullFetchSource(),
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());
        Object manualSession = sessionCtor.newInstance(
                binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5)), 1, 1, "grace-manual");
        PullCreditLedger manualLedger = (PullCreditLedger)
                org.springframework.test.util.ReflectionTestUtils.getField(manualSession, "ledger");
        manualLedger.tryReservePullBatch(1);
        manualLedger.onMessageReceived();
        manualLedger.onPullCompleted(0);
        assertThat(manualLedger.tryAcquireExecutionSlot()).isTrue();
        org.springframework.test.util.ReflectionTestUtils.setField(manualSession, "inFlightCount", 1);

        Class<?> manualClass = Class.forName(JetStreamListenerContainer.class.getName() + "$ManualDelivery");
        var manualCtor = manualClass.getDeclaredConstructor(
                JetStreamListenerContainer.class, sessionClass, Message.class);
        manualCtor.setAccessible(true);
        Object manualDelivery = manualCtor.newInstance(manualContainer, manualSession, manualMsg);
        JetStreamAcknowledgment ackHandle = (JetStreamAcknowledgment)
                org.springframework.test.util.ReflectionTestUtils.getField(manualDelivery, "acknowledgment");

        org.springframework.test.util.ReflectionTestUtils.setField(manualSession, "graceExpired", true);
        assertThatThrownBy(ackHandle::ack).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ackHandle::nak).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ackHandle::term).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ackHandle::inProgress).isInstanceOf(IllegalStateException.class);

        var manualRun = manualClass.getDeclaredMethod("run");
        manualRun.setAccessible(true);
        manualRun.invoke(manualDelivery);

        assertThat(manualInvoked).isFalse();
        verify(manualMsg, never()).ack();
        assertThat(manualLedger.isIdle()).isTrue();
    }

    @Test
    void bufferedMessageRenewsInProgressBeforeDispatch() throws Exception {
        // 切片 2a (P1): prefetch=2, concurrency=1 时滞留在 pendingQueue 的第 2 条消息在执行前必须已开始自动续期
        CountDownLatch firstStarted = new CountDownLatch(1);
        CompletableFuture<Void> firstGate = new CompletableFuture<>();
        AtomicBoolean secondStarted = new AtomicBoolean(false);

        class BlockingHandler {
            CompletableFuture<Void> handle(String payload) {
                if ("m1".equals(payload)) {
                    firstStarted.countDown();
                    return firstGate;
                }
                secondStarted.set(true);
                return CompletableFuture.completedFuture(null);
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message m1 = mockJsMessage("order.created", "m1", 1, 1);
        Message m2 = mockJsMessage("order.created", "m2", 2, 1);
        source.enqueue(m1, m2);

        JetStreamListenerContainer container = buildContainer(
                "buffered-renew",
                new BlockingHandler(),
                "handle",
                AckMode.AUTO,
                1,
                2,
                true,
                Duration.ofSeconds(3),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofMillis(300), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(firstStarted.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(source.waitForDelivered(2, 3000)).isTrue();

        // ackWait=300ms -> 首次 100ms 续期；m2 尚未进入业务方法前必须收到 >=2 次 inProgress()
        verify(m2, timeout(1500).atLeast(2)).inProgress();
        assertThat(secondStarted).isFalse();

        firstGate.complete(null);
        verify(m1, timeout(3000)).ack();
        verify(m2, timeout(3000)).ack();
        assertThat(secondStarted).isTrue();

        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void bufferedMessageExpiredByMaxDurationIsDiscardedWithoutInvokeOrAck() throws Exception {
        // 切片 2b (P1): 滞留 pendingQueue 期间触发 maxDuration 超时，必须停止续期、释放缓冲额度、永不调用业务或 ACK/NAK
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicBoolean secondInvoked = new AtomicBoolean(false);
        AtomicInteger secondRenewals = new AtomicInteger();

        class SlowHandler {
            void handle(String payload) {
                if ("m1".equals(payload)) {
                    firstStarted.countDown();
                    long end = System.currentTimeMillis() + 5000;
                    while (releaseFirst.getCount() > 0 && System.currentTimeMillis() < end) {
                        try {
                            releaseFirst.await(100, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException ignored) {
                            // 不可中断等待，确保 m2 在过期前不会被提前释槽派发
                        }
                    }
                    return;
                }
                secondInvoked.set(true);
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message m1 = mockJsMessage("order.created", "m1", 1, 1);
        Message m2 = mockJsMessage("order.created", "m2", 2, 1);
        org.mockito.Mockito.doAnswer(inv -> {
            secondRenewals.incrementAndGet();
            return null;
        }).when(m2).inProgress();
        source.enqueue(m1, m2);

        JetStreamListenerContainer container = buildContainer(
                "buffered-expire",
                new SlowHandler(),
                "handle",
                AckMode.AUTO,
                1,
                2,
                true,
                Duration.ofMillis(350),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofMillis(300), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(firstStarted.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(source.waitForDelivered(2, 3000)).isTrue();

        Thread.sleep(600);
        int renewalsAfterExpire = secondRenewals.get();
        Thread.sleep(250);
        assertThat(secondRenewals.get()).isEqualTo(renewalsAfterExpire);
        releaseFirst.countDown();
        Thread.sleep(150);
        assertThat(secondInvoked).isFalse();
        verify(m1, never()).ack();
        verify(m2, never()).ack();
        verify(m2, never()).nak();

        container.stop(Duration.ofSeconds(2));
        Object session = org.springframework.test.util.ReflectionTestUtils.getField(container, "activeSession");
        assertThat(session).isNull();
        assertThat(container.isRunning()).isFalse();
    }

    @Test
    void maxDurationReachedDoesNotReleaseExecutionSlotWhileSyncTaskStillRunning() throws Exception {
        // 切片 3 (P1): 同步业务忽略中断时，maxDuration 到达只能撤销 ACK 资格，不得提前释放并发槽位突破 concurrency=1
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        AtomicInteger concurrent = new AtomicInteger();
        AtomicInteger peakConcurrent = new AtomicInteger();

        class UninterruptibleSyncHandler {
            void handle(String payload) {
                int now = concurrent.incrementAndGet();
                peakConcurrent.accumulateAndGet(now, Math::max);
                try {
                    if ("m1".equals(payload)) {
                        firstStarted.countDown();
                        long end = System.currentTimeMillis() + 5000;
                        while (releaseFirst.getCount() > 0 && System.currentTimeMillis() < end) {
                            try {
                                releaseFirst.await(100, TimeUnit.MILLISECONDS);
                            } catch (InterruptedException ignored) {
                                // 故意吞掉中断，验证并发槽位不被提前归还
                            }
                        }
                    } else {
                        secondStarted.countDown();
                    }
                } finally {
                    concurrent.decrementAndGet();
                }
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message m1 = mockJsMessage("order.created", "m1", 1, 1);
        Message m2 = mockJsMessage("order.created", "m2", 2, 1);
        source.enqueue(m1);

        JetStreamListenerContainer container = buildContainer(
                "max-dur-slot",
                new UninterruptibleSyncHandler(),
                "handle",
                AckMode.AUTO,
                1,
                2,
                true,
                Duration.ofMillis(350),
                Duration.ofSeconds(3),
                consumerConfig(Duration.ofMillis(300), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(firstStarted.await(3, TimeUnit.SECONDS)).isTrue();

        // 等待 m1 触发 maxDuration=350ms 撤销后再入队全新的 m2（确保 m2 本身未过期）
        Thread.sleep(450);
        source.enqueue(m2);
        assertThat(source.waitForDelivered(2, 3000)).isTrue();

        // m1 虽已超时撤销但同步线程尚未退出，m2 绝不得启动（严守 concurrency=1）
        Thread.sleep(150);
        assertThat(secondStarted.getCount()).isEqualTo(1);
        assertThat(peakConcurrent.get()).isEqualTo(1);

        // 放行 m1 后 m1 不得 ACK/NAK，m2 立即启动并正常 ACK
        releaseFirst.countDown();
        assertThat(secondStarted.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(peakConcurrent.get()).isEqualTo(1);
        verify(m1, never()).ack();
        verify(m1, never()).nak();
        verify(m2, timeout(3000)).ack();

        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void rebindFailureBlocksSubsequentPullUntilRebindSucceedsAndUsesNewConfig() throws Exception {
        // 切片 4 (P1): 重绑失败后必须保持 rebindRequired 门闩，重绑成功前严禁继续 openFetch
        AtomicInteger bindAttempts = new AtomicInteger();
        CountDownLatch firstBindFailed = new CountDownLatch(1);
        AtomicBoolean allowSecondBind = new AtomicBoolean(false);
        AtomicInteger opensBeforeSuccess = new AtomicInteger(-1);

        JetStreamResourceManager resourceManager = mock(JetStreamResourceManager.class);
        JetStreamBinding reboundNewCfg = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 2));
        when(resourceManager.bind(any())).thenAnswer(inv -> {
            int attempt = bindAttempts.incrementAndGet();
            if (attempt == 1 || !allowSecondBind.get()) {
                firstBindFailed.countDown();
                throw new NatsConfigurationException("consumer recreated with invalid config");
            }
            return reboundNewCfg;
        });

        FakePullFetchSource source = new FakePullFetchSource();
        source.enqueueError(new JetStreamStatusCheckedException(
                new JetStreamStatusException(new Status(409, "Consumer Deleted"))));
        Message afterRebind = mockJsMessage("order.created", "after-rebind", 1, 2);
        source.enqueue(afterRebind);

        class FailingHandler {
            void handle(String payload) {
                throw new RuntimeException("boom");
            }
        }

        JetStreamListenerContainer container = buildContainer(
                "rebind-gate",
                new FailingHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                resourceManager,
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(firstBindFailed.await(3, TimeUnit.SECONDS)).isTrue();
        opensBeforeSuccess.set(source.openedCount());

        // 退避重试期间第 2、3 次重绑仍失败，openFetch 计数绝不得增加
        long bindWaitDeadline = System.currentTimeMillis() + 1500;
        while (bindAttempts.get() < 2 && System.currentTimeMillis() < bindWaitDeadline) {
            Thread.sleep(20);
        }
        assertThat(bindAttempts.get()).isGreaterThanOrEqualTo(2);
        assertThat(source.openedCount()).isEqualTo(opensBeforeSuccess.get());
        verify(afterRebind, never()).nak();
        verify(afterRebind, never()).nakWithDelay(any());

        // 放行重绑成功后，才允许继续拉取并使用新的 maxDeliver=2（deliveredCount=2 应走普通 nak() 而非 nakWithDelay()）
        allowSecondBind.set(true);
        verify(afterRebind, timeout(3000)).nak();
        verify(afterRebind, never()).nakWithDelay(any());

        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void lateCompletionAfterMaxDurationDeadlineSkipsAckAndFailureActionEvenIfTimerLags() throws Exception {
        // 切片 5 (P1): 即使定时回调迟迟未触发，settleSuccess/settleFailure 也必须用 nanoTime 复核截止时间并跳过 ACK/NAK
        ScheduledFuture<?> noopFuture = mock(ScheduledFuture.class);
        ScheduledExecutorService laggingTimer = stubTimer((task, delay, unit) -> noopFuture);

        class SlowOutcomeHandler {
            void handle(String payload) throws InterruptedException {
                Thread.sleep(160);
                if ("fail".equals(payload)) {
                    throw new RuntimeException("late boom");
                }
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message okMsg = mockJsMessage("order.created", "ok", 1, 1);
        Message failMsg = mockJsMessage("order.created", "fail", 2, 1);
        source.enqueue(okMsg, failMsg);

        SlowOutcomeHandler target = new SlowOutcomeHandler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, findMethod(SlowOutcomeHandler.class, "handle"), SlowOutcomeHandler.class,
                ListenerInvocationMode.JETSTREAM_AUTO, codec, s -> s);
        JetStreamResourceSpec spec = new JetStreamResourceSpec(
                "deadline-lag", "order.created", "ORDERS", "d1", null, null, StartPolicy.ALL);
        JetStreamBinding initial = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        JetStreamListenerContainer container = new JetStreamListenerContainer(
                "deadline-lag",
                spec,
                initial,
                AckMode.AUTO,
                true,
                1,
                1,
                true,
                Duration.ofMillis(80),
                Duration.ofSeconds(2),
                mockConnectedConnection(),
                mock(JetStreamResourceManager.class),
                source,
                invoker,
                defaultHandler(),
                defaultHandler(),
                laggingTimer);

        container.start();
        assertThat(source.waitForDelivered(2, 3000)).isTrue();
        Thread.sleep(300);

        verify(okMsg, never()).ack();
        verify(okMsg, never()).nak();
        verify(failMsg, never()).nak();
        verify(failMsg, never()).nakWithDelay(any());
        verify(failMsg, never()).term();

        container.stop(Duration.ofSeconds(2));
        assertThat(container.isRunning()).isFalse();
    }

    @Test
    void connectionClosedTransitionsThroughStoppingRevokesInFlightAndBufferedAndBlocksOverlapStart()
            throws Exception {
        // 切片 6 (P1): CLOSED 收尾必须经 STOPPING 撤销在途与缓冲消息及续期定时器，阻止重叠 start() 并允许后续重启
        CountDownLatch firstStarted = new CountDownLatch(1);
        CompletableFuture<Void> firstGate = new CompletableFuture<>();
        AtomicBoolean secondInvoked = new AtomicBoolean(false);
        AtomicInteger m1Renewals = new AtomicInteger();
        AtomicInteger m2Renewals = new AtomicInteger();
        AtomicReference<Throwable> overlapStartError = new AtomicReference<>();

        class HangingHandler {
            CompletableFuture<Void> handle(String payload) {
                if ("m1".equals(payload)) {
                    firstStarted.countDown();
                    return firstGate;
                }
                if ("m2".equals(payload)) {
                    secondInvoked.set(true);
                }
                return CompletableFuture.completedFuture(null);
            }
        }

        Connection conn = mock(Connection.class);
        AtomicReference<Connection.Status> status = new AtomicReference<>(Connection.Status.CONNECTED);
        when(conn.getStatus()).thenAnswer(inv -> status.get());

        JetStreamResourceManager resourceManager = mock(JetStreamResourceManager.class);
        JetStreamBinding rebound = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        when(resourceManager.bind(any())).thenReturn(rebound);

        FakePullFetchSource source = new FakePullFetchSource();
        Message m1 = mockJsMessage("order.created", "m1", 1, 1);
        Message m2 = mockJsMessage("order.created", "m2", 2, 1);
        org.mockito.Mockito.doAnswer(inv -> {
            m1Renewals.incrementAndGet();
            return null;
        }).when(m1).inProgress();
        // 改为让 m2.inProgress() 短暂阻塞以稳定保持 STOPPING 状态窗口，避免依赖异步 cancel 回调时机
        CountDownLatch m2CloseEntered = new CountDownLatch(1);
        CountDownLatch releaseM2Close = new CountDownLatch(1);
        org.mockito.Mockito.doAnswer(inv -> {
            int count = m2Renewals.incrementAndGet();
            if (status.get() == Connection.Status.CLOSED && count >= 2) {
                m2CloseEntered.countDown();
                try {
                    releaseM2Close.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    // 等待主线程在 STOPPING 窗口内验证并发 start() 被拒
                }
            }
            return null;
        }).when(m2).inProgress();
        source.enqueue(m1, m2);

        // prefetch=3 留出 1 个拉取余量，使 pullThread 可在 poll 返回后感知 CLOSED 并进入收尾
        JetStreamListenerContainer container = buildContainer(
                "conn-closed-full",
                new HangingHandler(),
                "handle",
                AckMode.AUTO,
                1,
                3,
                true,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofMillis(300), 5),
                source,
                resourceManager,
                defaultHandler(),
                conn);

        container.start();
        assertThat(firstStarted.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(source.waitForDelivered(2, 3000)).isTrue();
        verify(m1, timeout(1000).atLeast(1)).inProgress();
        verify(m2, timeout(1000).atLeast(1)).inProgress();

        // 连接关闭 -> 收尾阶段应经 STOPPING 阻断重叠启动、撤销 m1/m2 且停止后续续期
        status.set(Connection.Status.CLOSED);
        long deadline = System.currentTimeMillis() + 3000;
        while (container.isRunning() && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }
        if (container.isStopping()) {
            try {
                container.start();
            } catch (Throwable ex) {
                overlapStartError.set(ex);
            }
        }
        releaseM2Close.countDown();
        long stopWaitDeadline = System.currentTimeMillis() + 3000;
        while (container.isStopping() && System.currentTimeMillis() < stopWaitDeadline) {
            Thread.sleep(10);
        }
        assertThat(container.isRunning()).isFalse();
        assertThat(container.isStopping()).isFalse();
        if (overlapStartError.get() != null) {
            assertThat(overlapStartError.get())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("stopping");
        }

        int m1CountAfterClose = m1Renewals.get();
        int m2CountAfterClose = m2Renewals.get();
        Thread.sleep(300);
        assertThat(m1Renewals.get()).isEqualTo(m1CountAfterClose);
        assertThat(m2Renewals.get()).isEqualTo(m2CountAfterClose);
        assertThat(secondInvoked).isFalse();

        // 迟到完成 m1 绝不得 ACK
        firstGate.complete(null);
        Thread.sleep(100);
        verify(m1, never()).ack();
        verify(m2, never()).ack();

        // 恢复连接后可安全重启并正常消费
        status.set(Connection.Status.CONNECTED);
        Message m3 = mockJsMessage("order.created", "m3", 3, 1);
        source.enqueue(m3);
        container.start();
        assertThat(container.isRunning()).isTrue();
        verify(m3, timeout(3000)).ack();

        container.stop(Duration.ofSeconds(2));
        assertThat(container.isRunning()).isFalse();
    }

    @Test
    void manualBlockedFullPrefetchStopsWhenConnectionCloses() throws Exception {
        // 切片 A (P0): prefetch=1 满额且 MANUAL 永久阻塞时，connection CLOSED 后仍须及时退出 RUNNING 并撤销句柄
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<JetStreamAcknowledgment> capturedAck = new AtomicReference<>();

        class StuckManualHandler {
            void handle(String payload, JetStreamAcknowledgment ack) {
                capturedAck.set(ack);
                started.countDown();
                long end = System.currentTimeMillis() + 5000;
                while (release.getCount() > 0 && System.currentTimeMillis() < end) {
                    try {
                        release.await(100, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException ignored) {
                        // 模拟阻塞且暂未退出的业务调用
                    }
                }
            }
        }

        Connection conn = mock(Connection.class);
        AtomicReference<Connection.Status> status = new AtomicReference<>(Connection.Status.CONNECTED);
        when(conn.getStatus()).thenAnswer(inv -> status.get());

        FakePullFetchSource source = new FakePullFetchSource();
        Message msg = mockJsMessage("order.created", "stuck-manual", 1, 1);
        source.enqueue(msg);

        JetStreamListenerContainer container = buildContainer(
                "full-prefetch-closed",
                new StuckManualHandler(),
                "handle",
                AckMode.MANUAL,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                conn);

        container.start();
        assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();

        status.set(Connection.Status.CLOSED);
        long deadline = System.currentTimeMillis() + 1500;
        while ((container.isRunning() || container.isStopping()) && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        assertThat(container.isRunning()).isFalse();
        assertThat(container.isStopping()).isFalse();
        assertThatThrownBy(() -> capturedAck.get().ack()).isInstanceOf(IllegalStateException.class);
        verify(msg, never()).ack();

        release.countDown();
    }

    @Test
    void settleFailureRechecksDeadlineInsideAckLockAfterSlowFailureHandler() throws Exception {
        // 切片 B1 (P1): 慢 FailureHandler 跨过 maxDuration 后，进 ackLock 必须二次复核截止时间且不发送 NAK/TERM
        ScheduledFuture<?> noopFuture = mock(ScheduledFuture.class);
        ScheduledExecutorService laggingTimer = stubTimer((task, delay, unit) -> noopFuture);

        AtomicBoolean handlerCalled = new AtomicBoolean(false);
        JetStreamFailureHandler slowFailureHandler = ctx -> {
            handlerCalled.set(true);
            try {
                Thread.sleep(220);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return FailureAction.nakWithDelay(Duration.ofSeconds(1));
        };

        class FailingHandler {
            void handle(String payload) {
                throw new RuntimeException("boom");
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message msg = mockJsMessage("order.created", "slow-fh", 1, 1);
        source.enqueue(msg);

        FailingHandler target = new FailingHandler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, findMethod(FailingHandler.class, "handle"), FailingHandler.class,
                ListenerInvocationMode.JETSTREAM_AUTO, codec, s -> s);
        JetStreamResourceSpec spec = new JetStreamResourceSpec(
                "slow-fh", "order.created", "ORDERS", "d1", null, null, StartPolicy.ALL);
        JetStreamBinding initial = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        JetStreamListenerContainer container = new JetStreamListenerContainer(
                "slow-fh",
                spec,
                initial,
                AckMode.AUTO,
                true,
                1,
                1,
                true,
                Duration.ofMillis(120),
                Duration.ofSeconds(2),
                mockConnectedConnection(),
                mock(JetStreamResourceManager.class),
                source,
                invoker,
                slowFailureHandler,
                defaultHandler(),
                laggingTimer);

        container.start();
        assertThat(source.waitForDelivered(1, 3000)).isTrue();
        Thread.sleep(500);

        assertThat(handlerCalled).isTrue();
        verify(msg, never()).nak();
        verify(msg, never()).nakWithDelay(any());
        verify(msg, never()).term();

        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void settleSuccessRechecksDeadlineInsideAckLockAfterSlowInProgress() throws Exception {
        // 切片 B2 (P1): performInProgress 持 ackLock 跨过 maxDuration 时，settleSuccess 获取 ackLock 后必须复核并放弃 ACK
        CountDownLatch inProgressEntered = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicBoolean handlerCompleted = new AtomicBoolean(false);

        class FastAfterRenewHandler {
            void handle(String payload) throws InterruptedException {
                inProgressEntered.await(2, TimeUnit.SECONDS);
                Thread.sleep(20);
                handlerCompleted.set(true);
                done.countDown();
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message msg = mockJsMessage("order.created", "slow-renew", 1, 1);
        org.mockito.Mockito.doAnswer(inv -> {
            inProgressEntered.countDown();
            Thread.sleep(260);
            return null;
        }).when(msg).inProgress();
        source.enqueue(msg);

        JetStreamListenerContainer container = buildContainer(
                "slow-renew-ack",
                new FastAfterRenewHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                true,
                Duration.ofMillis(200),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofMillis(300), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(done.await(3, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(350);

        assertThat(handlerCompleted).isTrue();
        verify(msg, never()).ack();
        verify(msg, never()).nak();

        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void shutdownBufferedNakSerializesWithInProgressViaAckLock() throws Exception {
        // 切片 C (P1): shutdownSession 对非最后缓冲消息发 NAK 必须持 ackLock，绝不与进行中的 inProgress 并发重叠
        CountDownLatch m1Started = new CountDownLatch(1);
        CountDownLatch m2InProgressEntered = new CountDownLatch(1);
        CompletableFuture<Void> m1Gate = new CompletableFuture<>();
        AtomicBoolean inProgressActive = new AtomicBoolean(false);
        AtomicBoolean nakOverlapped = new AtomicBoolean(false);
        AtomicBoolean m2NakCalled = new AtomicBoolean(false);

        class BlockingHandler {
            CompletableFuture<Void> handle(String payload) {
                if ("m1".equals(payload)) {
                    m1Started.countDown();
                    return m1Gate;
                }
                return CompletableFuture.completedFuture(null);
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message m1 = mockJsMessage("order.created", "m1", 1, 1);
        Message m2 = mockJsMessage("order.created", "m2", 2, 1);
        org.mockito.Mockito.doAnswer(inv -> {
            inProgressActive.set(true);
            m2InProgressEntered.countDown();
            try {
                Thread.sleep(220);
            } finally {
                inProgressActive.set(false);
            }
            return null;
        }).when(m2).inProgress();
        org.mockito.Mockito.doAnswer(inv -> {
            if (inProgressActive.get()) {
                nakOverlapped.set(true);
            }
            m2NakCalled.set(true);
            return null;
        }).when(m2).nak();
        source.enqueue(m1, m2);

        JetStreamListenerContainer container = buildContainer(
                "nak-acklock",
                new BlockingHandler(),
                "handle",
                AckMode.AUTO,
                1,
                2,
                true,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofMillis(300), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(m1Started.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(source.waitForDelivered(2, 3000)).isTrue();
        assertThat(m2InProgressEntered.await(3, TimeUnit.SECONDS)).isTrue();

        // 在 m2.inProgress() 正持锁执行期间触发停机 NAK
        CompletableFuture<Void> stopFuture = CompletableFuture.runAsync(() -> container.stop(Duration.ofSeconds(2)));
        Thread.sleep(60);
        m1Gate.complete(null);
        stopFuture.get(4, TimeUnit.SECONDS);

        assertThat(m2NakCalled).isTrue();
        assertThat(nakOverlapped).isFalse();
    }

    @Test
    void routeReceivedMessageDistinguishesGraceExpiredFromSelfRevoked() throws Exception {
        // 切片 D (P1): 快检后 graceExpired 置为 true 时，非最后投递必须 NAK_NOW、最后投递必须走 DROP_FINAL_EXPIRED 不 NAK
        class DummyHandler {
            void handle(String payload) {
            }
        }

        ScheduledFuture<?> noopFuture = mock(ScheduledFuture.class);
        AtomicReference<Object> sessionRef = new AtomicReference<>();
        AtomicBoolean flipGraceOnSchedule = new AtomicBoolean(false);
        ScheduledExecutorService flippingTimer = stubTimer((task, delay, unit) -> {
            if (flipGraceOnSchedule.compareAndSet(true, false)) {
                Object s = sessionRef.get();
                org.springframework.test.util.ReflectionTestUtils.setField(s, "accepting", false);
                org.springframework.test.util.ReflectionTestUtils.setField(s, "graceExpired", true);
            }
            return noopFuture;
        });

        DummyHandler target = new DummyHandler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, findMethod(DummyHandler.class, "handle"), DummyHandler.class,
                ListenerInvocationMode.JETSTREAM_AUTO, codec, s -> s);
        JetStreamResourceSpec spec = new JetStreamResourceSpec(
                "route-grace", "order.created", "ORDERS", "d1", null, null, StartPolicy.ALL);
        JetStreamBinding initial = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        JetStreamListenerContainer container = new JetStreamListenerContainer(
                "route-grace",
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
                new FakePullFetchSource(),
                invoker,
                defaultHandler(),
                defaultHandler(),
                flippingTimer);

        Class<?> sessionClass = Class.forName(JetStreamListenerContainer.class.getName() + "$Session");
        var sessionCtor = sessionClass.getDeclaredConstructor(
                JetStreamBinding.class, int.class, int.class, String.class);
        sessionCtor.setAccessible(true);
        Method routeMethod = JetStreamListenerContainer.class.getDeclaredMethod(
                "routeReceivedMessage", sessionClass, Message.class);
        routeMethod.setAccessible(true);

        // 1) 非最后投递 (deliveredCount=1 < maxDeliver=5) -> 必须调用 nak() 并归还额度
        Object s1 = sessionCtor.newInstance(initial, 1, 1, "route-grace-1");
        PullCreditLedger l1 = (PullCreditLedger) org.springframework.test.util.ReflectionTestUtils.getField(s1, "ledger");
        l1.tryReservePullBatch(1);
        l1.onMessageReceived();
        sessionRef.set(s1);
        flipGraceOnSchedule.set(true);
        Message nonLast = mockJsMessage("order.created", "non-last", 1, 1);
        routeMethod.invoke(container, s1, nonLast);
        verify(nonLast, times(1)).nak();
        assertThat(l1.getBufferedMessages()).isZero();

        // 2) 最后投递 (deliveredCount=5 >= maxDeliver=5) -> 不得 ACK/NAK 且归还额度
        Object s2 = sessionCtor.newInstance(initial, 1, 1, "route-grace-2");
        PullCreditLedger l2 = (PullCreditLedger) org.springframework.test.util.ReflectionTestUtils.getField(s2, "ledger");
        l2.tryReservePullBatch(1);
        l2.onMessageReceived();
        sessionRef.set(s2);
        flipGraceOnSchedule.set(true);
        Message last = mockJsMessage("order.created", "last", 2, 5);
        routeMethod.invoke(container, s2, last);
        verify(last, never()).ack();
        verify(last, never()).nak();
        assertThat(l2.getBufferedMessages()).isZero();
    }

    @Test
    void stopReturnsBoundedlyAndBlocksRestartWhilePreviousExecutorHasUnfinishedTasks() throws Exception {
        // 切片 E (P1): stop() 后旧 executor 尚未终止时必须有界返回并拒绝重叠 start()，退出后方可成功重启
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch restartedHandled = new CountDownLatch(1);

        class UninterruptibleHandler {
            void handle(String payload) {
                if ("hang".equals(payload)) {
                    started.countDown();
                    long end = System.currentTimeMillis() + 5000;
                    while (release.getCount() > 0 && System.currentTimeMillis() < end) {
                        try {
                            release.await(100, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException ignored) {
                            // 故意吞掉中断保持旧 executor 线程存活
                        }
                    }
                    return;
                }
                restartedHandled.countDown();
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message hang = mockJsMessage("order.created", "hang", 1, 1);
        source.enqueue(hang);

        JetStreamResourceManager resourceManager = mock(JetStreamResourceManager.class);
        JetStreamBinding rebound = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        when(resourceManager.bind(any())).thenReturn(rebound);

        JetStreamListenerContainer container = buildContainer(
                "lingering-exec",
                new UninterruptibleHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofMillis(200),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                resourceManager,
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();

        long stopBegin = System.currentTimeMillis();
        container.stop(Duration.ofMillis(200));
        assertThat(System.currentTimeMillis() - stopBegin).isLessThan(1500);
        assertThat(container.isRunning()).isFalse();

        // 旧任务未退出前必须拒绝重叠 start()
        assertThatThrownBy(container::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("unfinished");

        // 放行旧任务并等待旧 executor 终止后，必须可以安全重启
        release.countDown();
        Thread.sleep(200);
        Message after = mockJsMessage("order.created", "after", 2, 1);
        source.enqueue(after);
        container.start();
        assertThat(restartedHandled.await(3, TimeUnit.SECONDS)).isTrue();
        verify(after, timeout(3000)).ack();

        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void shutdownDoesNotHangWhenBufferedInProgressBlocksAckLock() throws Exception {
        // 切片 1 (P1): 缓冲消息 performInProgress() 不可中断阻塞 ackLock 时，stop() 必须在有界预算内返回而非卡死
        CountDownLatch m1Started = new CountDownLatch(1);
        CountDownLatch m2InProgressEntered = new CountDownLatch(1);
        CountDownLatch releaseInProgress = new CountDownLatch(1);
        CompletableFuture<Void> m1Gate = new CompletableFuture<>();

        class BlockingHandler {
            CompletableFuture<Void> handle(String payload) {
                if ("m1".equals(payload)) {
                    m1Started.countDown();
                    return m1Gate;
                }
                return CompletableFuture.completedFuture(null);
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message m1 = mockJsMessage("order.created", "m1", 1, 1);
        Message m2 = mockJsMessage("order.created", "m2", 2, 1);
        org.mockito.Mockito.doAnswer(inv -> {
            m2InProgressEntered.countDown();
            long end = System.currentTimeMillis() + 3000;
            while (releaseInProgress.getCount() > 0 && System.currentTimeMillis() < end) {
                try {
                    releaseInProgress.await(100, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ignored) {
                    // 故意忽略中断，模拟底层 socket 网络 I/O 不可中断阻塞
                }
            }
            return null;
        }).when(m2).inProgress();
        source.enqueue(m1, m2);

        JetStreamListenerContainer container = buildContainer(
                "buffered-acklock-hang",
                new BlockingHandler(),
                "handle",
                AckMode.AUTO,
                1,
                2,
                true,
                Duration.ofSeconds(5),
                Duration.ofMillis(250),
                consumerConfig(Duration.ofMillis(300), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(m1Started.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(source.waitForDelivered(2, 3000)).isTrue();
        assertThat(m2InProgressEntered.await(3, TimeUnit.SECONDS)).isTrue();

        long stopBegin = System.currentTimeMillis();
        container.stop(Duration.ofMillis(250));
        long elapsed = System.currentTimeMillis() - stopBegin;

        releaseInProgress.countDown();
        assertThat(elapsed).isLessThan(1500);
        assertThat(container.isRunning()).isFalse();
        assertThat(container.isStopping()).isFalse();
        verify(m2, never()).nak();
    }

    @Test
    void manualShutdownAndConnectionClosedDoNotHangWhileInProgressHoldsAckLock() throws Exception {
        // 切片 2 (P1): MANUAL 监听器在 ack.inProgress() 不可中断阻塞时，stop() 与 CLOSED 收尾均不得滞留 STOPPING
        for (boolean closeConnection : List.of(false, true)) {
            CountDownLatch inProgressEntered = new CountDownLatch(1);
            CountDownLatch releaseInProgress = new CountDownLatch(1);
            AtomicReference<JetStreamAcknowledgment> capturedAck = new AtomicReference<>();

            class ManualRenewBlockingHandler {
                void handle(String payload, JetStreamAcknowledgment ack) {
                    capturedAck.set(ack);
                    ack.inProgress();
                }
            }

            Connection conn = mock(Connection.class);
            AtomicReference<Connection.Status> status = new AtomicReference<>(Connection.Status.CONNECTED);
            when(conn.getStatus()).thenAnswer(inv -> status.get());

            FakePullFetchSource source = new FakePullFetchSource();
            Message msg = mockJsMessage("order.created", "manual-block", 1, 1);
            org.mockito.Mockito.doAnswer(inv -> {
                inProgressEntered.countDown();
                long end = System.currentTimeMillis() + 3000;
                while (releaseInProgress.getCount() > 0 && System.currentTimeMillis() < end) {
                    try {
                        releaseInProgress.await(100, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException ignored) {
                        // 故意忽略中断，模拟底层网络 I/O 卡住
                    }
                }
                return null;
            }).when(msg).inProgress();
            source.enqueue(msg);

            JetStreamListenerContainer container = buildContainer(
                    closeConnection ? "manual-closed-hang" : "manual-stop-hang",
                    new ManualRenewBlockingHandler(),
                    "handle",
                    AckMode.MANUAL,
                    1,
                    1,
                    false,
                    Duration.ofSeconds(5),
                    Duration.ofMillis(200),
                    consumerConfig(Duration.ofSeconds(30), 5),
                    source,
                    mock(JetStreamResourceManager.class),
                    defaultHandler(),
                    conn);

            container.start();
            assertThat(inProgressEntered.await(3, TimeUnit.SECONDS)).isTrue();

            long begin = System.currentTimeMillis();
            if (closeConnection) {
                status.set(Connection.Status.CLOSED);
                long deadline = begin + 1500;
                while ((container.isRunning() || container.isStopping()) && System.currentTimeMillis() < deadline) {
                    Thread.sleep(20);
                }
            } else {
                container.stop(Duration.ofMillis(200));
            }
            long elapsed = System.currentTimeMillis() - begin;
            releaseInProgress.countDown();

            assertThat(elapsed).isLessThan(1500);
            assertThat(container.isRunning()).isFalse();
            assertThat(container.isStopping()).isFalse();
            assertThatThrownBy(() -> capturedAck.get().ack()).isInstanceOf(IllegalStateException.class);
            verify(msg, never()).ack();
        }
    }

    @Test
    void rejectsMaxExpiresBelowOneSecondOnCreateAndRebind() throws Exception {
        // P2-1: jnats 最小 fetch expires 为 1s，Consumer maxExpires < 1s 必须在构造与重绑时 Fail-Fast
        class SimpleHandler {
            void handle(String payload) {
            }
        }

        ConsumerConfiguration invalidCfg = ConsumerConfiguration.builder()
                .durable("d1")
                .ackPolicy(AckPolicy.Explicit)
                .filterSubject("order.created")
                .ackWait(Duration.ofSeconds(30))
                .maxDeliver(5)
                .maxExpires(Duration.ofMillis(500))
                .build();

        assertThatThrownBy(() -> buildContainer(
                "bad-max-expires",
                new SimpleHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                invalidCfg,
                new FakePullFetchSource(),
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection()))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("maxExpires");

        // PullFetchSource 也不得静默将 < 1s 的 expires 反向放大
        io.nats.client.JetStream js = mock(io.nats.client.JetStream.class);
        when(js.getConsumerContext("ORDERS", "d1")).thenReturn(mock(io.nats.client.ConsumerContext.class));
        PullFetchSource.JnatsPullFetchSource jnatsSource = new PullFetchSource.JnatsPullFetchSource(js);
        assertThatThrownBy(() -> jnatsSource.openFetch("ORDERS", "d1", 1, Duration.ofMillis(500)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expiresIn");

        // 重绑返回 maxExpires < 1s 时必须保持 rebindRequired 禁拉，直至恢复合法配置
        AtomicInteger bindAttempts = new AtomicInteger();
        CountDownLatch invalidRebindHit = new CountDownLatch(1);
        AtomicBoolean allowValidRebind = new AtomicBoolean(false);
        JetStreamResourceManager resourceManager = mock(JetStreamResourceManager.class);
        JetStreamBinding invalidRebound = binding("ORDERS", "d1", invalidCfg);
        JetStreamBinding validRebound = binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5));
        when(resourceManager.bind(any())).thenAnswer(inv -> {
            int attempt = bindAttempts.incrementAndGet();
            if (attempt == 1 || !allowValidRebind.get()) {
                invalidRebindHit.countDown();
                return invalidRebound;
            }
            return validRebound;
        });

        FakePullFetchSource source = new FakePullFetchSource();
        source.enqueueError(new JetStreamStatusCheckedException(
                new JetStreamStatusException(new Status(409, "Consumer Deleted"))));
        Message afterValid = mockJsMessage("order.created", "ok", 1, 1);
        source.enqueue(afterValid);

        JetStreamListenerContainer container = buildContainer(
                "rebind-bad-expires",
                new SimpleHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                resourceManager,
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(invalidRebindHit.await(3, TimeUnit.SECONDS)).isTrue();
        int opensWhileBlocked = source.openedCount();
        Thread.sleep(300);
        assertThat(source.openedCount()).isEqualTo(opensWhileBlocked);

        allowValidRebind.set(true);
        verify(afterValid, timeout(3000)).ack();
        container.stop(Duration.ofSeconds(2));
    }

    @Test
    void absoluteShutdownDeadlineBlocksAckAndManualHandleEvenBeforeGraceExpiredFlag() throws Exception {
        // P2-2: shutdownDeadlineNanos 到期后即使 graceExpired 仍为 false，也必须拒绝业务执行与确认
        AtomicBoolean autoInvoked = new AtomicBoolean(false);
        class AutoHandler {
            void handle(String payload) {
                autoInvoked.set(true);
            }
        }
        class ManualHandler {
            void handle(String payload, JetStreamAcknowledgment ack) {
                ack.ack();
            }
        }

        Class<?> sessionClass = Class.forName(JetStreamListenerContainer.class.getName() + "$Session");
        var sessionCtor = sessionClass.getDeclaredConstructor(
                JetStreamBinding.class, int.class, int.class, String.class);
        sessionCtor.setAccessible(true);
        Object session = sessionCtor.newInstance(
                binding("ORDERS", "d1", consumerConfig(Duration.ofSeconds(30), 5)), 1, 1, "abs-deadline");
        PullCreditLedger ledger = (PullCreditLedger)
                org.springframework.test.util.ReflectionTestUtils.getField(session, "ledger");
        ledger.tryReservePullBatch(1);
        ledger.onMessageReceived();
        ledger.onPullCompleted(0);
        assertThat(ledger.tryAcquireExecutionSlot()).isTrue();
        org.springframework.test.util.ReflectionTestUtils.setField(session, "inFlightCount", 1);
        org.springframework.test.util.ReflectionTestUtils.setField(
                session, "shutdownDeadlineNanos", System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(10));
        org.springframework.test.util.ReflectionTestUtils.setField(session, "shutdownDeadlineSet", true);

        Message autoMsg = mockJsMessage("order.created", "late-auto", 1, 1);
        JetStreamListenerContainer autoContainer = buildContainer(
                "abs-auto",
                new AutoHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofSeconds(30), 5),
                new FakePullFetchSource(),
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());
        Class<?> autoClass = Class.forName(JetStreamListenerContainer.class.getName() + "$AutoDelivery");
        var autoCtor = autoClass.getDeclaredConstructor(
                JetStreamListenerContainer.class, sessionClass, Message.class, ConsumerConfiguration.class);
        autoCtor.setAccessible(true);
        Object autoDelivery = autoCtor.newInstance(
                autoContainer, session, autoMsg, consumerConfig(Duration.ofSeconds(30), 5));
        Method autoRun = autoClass.getDeclaredMethod("run");
        autoRun.setAccessible(true);
        autoRun.invoke(autoDelivery);
        assertThat(autoInvoked).isFalse();
        verify(autoMsg, never()).ack();

        Message manualMsg = mockJsMessage("order.created", "late-manual", 2, 1);
        JetStreamListenerContainer manualContainer = buildContainer(
                "abs-manual",
                new ManualHandler(),
                "handle",
                AckMode.MANUAL,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                consumerConfig(Duration.ofSeconds(30), 5),
                new FakePullFetchSource(),
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());
        Class<?> manualClass = Class.forName(JetStreamListenerContainer.class.getName() + "$ManualDelivery");
        var manualCtor = manualClass.getDeclaredConstructor(
                JetStreamListenerContainer.class, sessionClass, Message.class);
        manualCtor.setAccessible(true);
        Object manualDelivery = manualCtor.newInstance(manualContainer, session, manualMsg);
        JetStreamAcknowledgment ackHandle = (JetStreamAcknowledgment)
                org.springframework.test.util.ReflectionTestUtils.getField(manualDelivery, "acknowledgment");
        assertThatThrownBy(ackHandle::ack)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("revoked");
        verify(manualMsg, never()).ack();
    }

    @Test
    void shutdownDoesNotBlockOnSlowCompletableFutureCancelCallback() throws Exception {
        // P2-3: 返回的 CompletableFuture 上挂载阻塞回调时，异步取消不得拖慢停机路径
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch callbackEntered = new CountDownLatch(1);
        CountDownLatch releaseCallback = new CountDownLatch(1);
        CompletableFuture<Void> slowFuture = new CompletableFuture<>();
        slowFuture.whenComplete((v, err) -> {
            callbackEntered.countDown();
            try {
                releaseCallback.await(3, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        });

        class SlowCancelHandler {
            CompletableFuture<Void> handle(String payload) {
                started.countDown();
                return slowFuture;
            }
        }

        FakePullFetchSource source = new FakePullFetchSource();
        Message msg = mockJsMessage("order.created", "slow-cancel", 1, 1);
        source.enqueue(msg);

        JetStreamListenerContainer container = buildContainer(
                "slow-cancel",
                new SlowCancelHandler(),
                "handle",
                AckMode.AUTO,
                1,
                1,
                false,
                Duration.ofSeconds(5),
                Duration.ofMillis(200),
                consumerConfig(Duration.ofSeconds(30), 5),
                source,
                mock(JetStreamResourceManager.class),
                defaultHandler(),
                mockConnectedConnection());

        container.start();
        assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();

        long begin = System.currentTimeMillis();
        container.stop(Duration.ofMillis(200));
        long elapsed = System.currentTimeMillis() - begin;
        releaseCallback.countDown();

        assertThat(callbackEntered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(elapsed).isLessThan(1200);
        assertThat(container.isRunning()).isFalse();
        assertThat(container.isStopping()).isFalse();
        verify(msg, never()).ack();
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
