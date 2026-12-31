// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.codingox.nats.codec.JacksonNatsMessageCodec;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.listener.support.ListenerInvocationMode;
import io.github.codingox.nats.listener.support.NatsListenerMethodInvoker;
import io.nats.client.Connection;
import io.nats.client.Dispatcher;
import io.nats.client.Message;
import io.nats.client.MessageHandler;
import io.nats.client.impl.Headers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.util.ReflectionUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link CoreNatsListenerContainer} 并发流控、过载策略、异步许可与优雅停机单元测试。
 */
class CoreNatsListenerContainerTest {

    private final NatsMessageCodec codec = new JacksonNatsMessageCodec(new ObjectMapper());
    private ScheduledExecutorService timer;
    private Connection connection;
    private Dispatcher dispatcher;
    private AtomicReference<MessageHandler> handlerRef;

    @BeforeEach
    void setUp() {
        timer = Executors.newSingleThreadScheduledExecutor();
        connection = mock(Connection.class);
        dispatcher = mock(Dispatcher.class);
        handlerRef = new AtomicReference<>();
        when(connection.createDispatcher(any(MessageHandler.class))).thenAnswer(inv -> {
            handlerRef.set(inv.getArgument(0));
            return dispatcher;
        });
    }

    @AfterEach
    void tearDown() {
        timer.shutdownNow();
    }

    @Test
    void shouldRunListenerOffCallbackThreadAndDropWhenQueueFull() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondDone = new CountDownLatch(1);
        List<String> executed = new CopyOnWriteArrayList<>();
        AtomicReference<Thread> workerThreadRef = new AtomicReference<>();

        class Handler {
            void onMessage(String payload) throws InterruptedException {
                workerThreadRef.set(Thread.currentThread());
                executed.add(payload);
                if ("m1".equals(payload)) {
                    firstStarted.countDown();
                    releaseFirst.await(2, TimeUnit.SECONDS);
                } else if ("m2".equals(payload)) {
                    secondDone.countDown();
                }
            }
        }
        Handler handler = new Handler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, findMethod(Handler.class, "onMessage"), Handler.class,
                ListenerInvocationMode.CORE_LISTENER, codec, s -> s);

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "listener-1", "events.test", "g1", ListenerInvocationMode.CORE_LISTENER,
                true, 1, 1, null, Duration.ofSeconds(2),
                connection, invoker, null, timer);

        container.start();
        verify(dispatcher).subscribe("events.test", "g1");

        // m1 开始执行并占住唯一的 concurrency=1 许可
        handlerRef.get().onMessage(mockMessage("events.test", null, "m1"));
        assertThat(firstStarted.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(workerThreadRef.get()).isNotSameAs(Thread.currentThread());
        assertThat(workerThreadRef.get().isVirtual()).isTrue();

        // m2 进入容量为 1 的等待队列，m3 触发队列满非阻塞丢弃
        handlerRef.get().onMessage(mockMessage("events.test", null, "m2"));
        long startNanos = System.nanoTime();
        handlerRef.get().onMessage(mockMessage("events.test", null, "m3"));
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)).isLessThan(100);

        releaseFirst.countDown();
        assertThat(secondDone.await(2, TimeUnit.SECONDS)).isTrue();
        container.stop(Duration.ofSeconds(2));

        assertThat(executed).containsExactly("m1", "m2");
        verify(connection).closeDispatcher(dispatcher);
    }

    @Test
    void shouldRejectOverloadedResponderImmediatelyAndSkipMessagesWithoutReplyTo() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondDone = new CountDownLatch(1);
        AtomicInteger callCount = new AtomicInteger();

        class Handler {
            String handle(String req) throws InterruptedException {
                callCount.incrementAndGet();
                if ("r1".equals(req)) {
                    firstStarted.countDown();
                    releaseFirst.await(2, TimeUnit.SECONDS);
                } else if ("r2".equals(req)) {
                    secondDone.countDown();
                }
                return "ok:" + req;
            }
        }
        Handler handler = new Handler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, findMethod(Handler.class, "handle"), Handler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        ResponderReplyWriter replyWriter = new ResponderReplyWriter(
                connection, codec, new DefaultResponderErrorHandler(false));

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "resp-1", "rpc.echo", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 1, null, Duration.ofSeconds(2),
                connection, invoker, replyWriter, timer);
        container.start();

        // 无 replyTo 的消息直接跳过
        handlerRef.get().onMessage(mockMessage("rpc.echo", null, "orphan"));
        assertThat(callCount.get()).isZero();

        // r1 占用 concurrency，r2 占满队列，r3 立即回包 SERVICE_UNAVAILABLE
        handlerRef.get().onMessage(mockMessage("rpc.echo", "_INBOX.1", "r1"));
        assertThat(firstStarted.await(2, TimeUnit.SECONDS)).isTrue();
        handlerRef.get().onMessage(mockMessage("rpc.echo", "_INBOX.2", "r2"));
        handlerRef.get().onMessage(mockMessage("rpc.echo", "_INBOX.3", "r3"));

        ArgumentCaptor<Headers> errHeaders = ArgumentCaptor.forClass(Headers.class);
        ArgumentCaptor<byte[]> errBody = ArgumentCaptor.forClass(byte[].class);
        verify(connection).publish(eq("_INBOX.3"), errHeaders.capture(), errBody.capture());
        assertThat(errHeaders.getValue().getFirst(ResponderError.HEADER_ERROR_CODE))
                .isEqualTo(ResponderError.CODE_SERVICE_UNAVAILABLE);
        assertThat(new String(errBody.getValue(), StandardCharsets.UTF_8)).isEqualTo("Service overloaded");

        releaseFirst.countDown();
        assertThat(secondDone.await(2, TimeUnit.SECONDS)).isTrue();
        container.stop(Duration.ofSeconds(2));

        verify(connection).publish("_INBOX.1", "ok:r1".getBytes(StandardCharsets.UTF_8));
        verify(connection).publish("_INBOX.2", "ok:r2".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void shouldHoldConcurrencyPermitUntilCompletableFutureCompletesAndGuardAsyncTimeout() throws Exception {
        List<CompletableFuture<String>> futures = new CopyOnWriteArrayList<>();
        AtomicInteger startedCount = new AtomicInteger();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);

        class AsyncHandler {
            CompletableFuture<String> handle(String req) {
                int idx = startedCount.incrementAndGet();
                CompletableFuture<String> future = new CompletableFuture<>();
                futures.add(future);
                if (idx == 1) {
                    firstStarted.countDown();
                } else if (idx == 2) {
                    secondStarted.countDown();
                }
                return future;
            }
        }
        AsyncHandler handler = new AsyncHandler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, findMethod(AsyncHandler.class, "handle"), AsyncHandler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        ResponderReplyWriter replyWriter = new ResponderReplyWriter(
                connection, codec, new DefaultResponderErrorHandler(false));

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "async-resp", "rpc.async", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 8, Duration.ofMillis(150), Duration.ofSeconds(2),
                connection, invoker, replyWriter, timer);
        container.start();

        handlerRef.get().onMessage(mockMessage("rpc.async", "_INBOX.1", "a1"));
        handlerRef.get().onMessage(mockMessage("rpc.async", "_INBOX.2", "a2"));
        assertThat(firstStarted.await(2, TimeUnit.SECONDS)).isTrue();
        // Future 未完成且未超时前，a2 不得开始执行（许可绝不提前释放）
        assertThat(secondStarted.await(60, TimeUnit.MILLISECONDS)).isFalse();

        // a1 触发 asyncTimeout 后：回包 INTERNAL_ERROR、取消 Future、释放许可让 a2 启动
        assertThat(secondStarted.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(futures.getFirst().isCancelled()).isTrue();
        verify(connection).publish(eq("_INBOX.1"), any(Headers.class), any(byte[].class));

        // 迟到完成不会触发重复回包
        futures.getFirst().complete("late-value");
        verify(connection, never()).publish(eq("_INBOX.1"), any(byte[].class));

        // 正常完成 a2
        futures.get(1).complete("ok-a2");
        container.stop(Duration.ofSeconds(2));
        verify(connection).publish("_INBOX.2", "ok-a2".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void shouldWaitInFlightOnGracefulShutdownAbortOnTimeoutAndSupportRestart() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch neverComplete = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();

        class Handler {
            String handle(String req) throws InterruptedException {
                int n = attempts.incrementAndGet();
                if (n == 1) {
                    started.countDown();
                    neverComplete.await(5, TimeUnit.SECONDS);
                }
                return "restarted:" + req;
            }
        }
        Handler handler = new Handler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, findMethod(Handler.class, "handle"), Handler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        ResponderReplyWriter replyWriter = new ResponderReplyWriter(
                connection, codec, new DefaultResponderErrorHandler(false));

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "restartable", "rpc.restart", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, null, Duration.ofSeconds(2),
                connection, invoker, replyWriter, timer);

        container.start();
        handlerRef.get().onMessage(mockMessage("rpc.restart", "_INBOX.1", "hang"));
        assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();

        long stopStart = System.nanoTime();
        container.stop(Duration.ofMillis(120));
        long stopElapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopStart);
        assertThat(container.isRunning()).isFalse();
        assertThat(stopElapsed).isGreaterThanOrEqualTo(100).isLessThan(1000);
        // 超时被中止后不应发送成功回包
        verify(connection, never()).publish(eq("_INBOX.1"), any(byte[].class));

        // 重启后可继续正常服务
        Dispatcher dispatcher2 = mock(Dispatcher.class);
        AtomicReference<MessageHandler> handlerRef2 = new AtomicReference<>();
        when(connection.createDispatcher(any(MessageHandler.class))).thenAnswer(inv -> {
            handlerRef2.set(inv.getArgument(0));
            return dispatcher2;
        });

        container.start();
        assertThat(container.isRunning()).isTrue();
        handlerRef2.get().onMessage(mockMessage("rpc.restart", "_INBOX.2", "ok"));
        container.stop(Duration.ofSeconds(2));
        verify(connection).publish("_INBOX.2", "restarted:ok".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void shouldDrainPendingResponderQueueWithServiceUnavailableOnShutdown() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        List<String> processed = new ArrayList<>();

        class Handler {
            String handle(String req) throws InterruptedException {
                processed.add(req);
                if ("r1".equals(req)) {
                    firstStarted.countDown();
                    releaseFirst.await(2, TimeUnit.SECONDS);
                }
                return "done:" + req;
            }
        }
        Handler handler = new Handler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, findMethod(Handler.class, "handle"), Handler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        ResponderReplyWriter replyWriter = new ResponderReplyWriter(
                connection, codec, new DefaultResponderErrorHandler(false));

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "drain-resp", "rpc.drain", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, null, Duration.ofSeconds(2),
                connection, invoker, replyWriter, timer);
        container.start();

        handlerRef.get().onMessage(mockMessage("rpc.drain", "_INBOX.1", "r1"));
        assertThat(firstStarted.await(2, TimeUnit.SECONDS)).isTrue();
        handlerRef.get().onMessage(mockMessage("rpc.drain", "_INBOX.2", "r2"));

        Thread stopThread = Thread.ofVirtual().start(() -> container.stop(Duration.ofSeconds(2)));
        // 留短暂窗口确保 stop 进入排水流程并清理排队中的 r2
        Thread.sleep(60);
        releaseFirst.countDown();
        stopThread.join(2000);

        verify(connection).publish("_INBOX.1", "done:r1".getBytes(StandardCharsets.UTF_8));
        ArgumentCaptor<Headers> h = ArgumentCaptor.forClass(Headers.class);
        verify(connection).publish(eq("_INBOX.2"), h.capture(), any(byte[].class));
        assertThat(h.getValue().getFirst(ResponderError.HEADER_ERROR_CODE))
                .isEqualTo(ResponderError.CODE_SERVICE_UNAVAILABLE);
        verify(connection, never()).publish(eq("_INBOX.2"), any(byte[].class));
        assertThat(processed).containsExactly("r1");
    }

    @Test
    void shouldNeverReplyInternalErrorOrStartNewTaskAfterStopUnderConcurrentDispatch() throws Exception {
        for (int round = 0; round < 30; round++) {
            Connection roundConn = mock(Connection.class);
            Dispatcher roundDispatcher = mock(Dispatcher.class);
            AtomicReference<MessageHandler> roundHandler = new AtomicReference<>();
            when(roundConn.createDispatcher(any(MessageHandler.class))).thenAnswer(inv -> {
                roundHandler.set(inv.getArgument(0));
                return roundDispatcher;
            });

            java.util.concurrent.atomic.AtomicBoolean stopped = new java.util.concurrent.atomic.AtomicBoolean(false);
            java.util.concurrent.atomic.AtomicBoolean invokedAfterStop = new java.util.concurrent.atomic.AtomicBoolean(false);
            java.util.concurrent.atomic.AtomicBoolean repliedAfterStop = new java.util.concurrent.atomic.AtomicBoolean(false);
            java.util.concurrent.atomic.AtomicBoolean sawInternalError = new java.util.concurrent.atomic.AtomicBoolean(false);
            org.mockito.Mockito.doAnswer(inv -> {
                Headers h = inv.getArgument(1);
                if (ResponderError.CODE_INTERNAL_ERROR.equals(h.getFirst(ResponderError.HEADER_ERROR_CODE))) {
                    sawInternalError.set(true);
                }
                if (stopped.get() && ResponderError.CODE_SERVICE_UNAVAILABLE.equals(h.getFirst(ResponderError.HEADER_ERROR_CODE))) {
                    repliedAfterStop.set(true);
                }
                return null;
            }).when(roundConn).publish(anyString(), any(Headers.class), any(byte[].class));

            class FastHandler {
                String handle(String req) {
                    if (stopped.get()) {
                        invokedAfterStop.set(true);
                    }
                    return "ok:" + req;
                }
            }
            FastHandler h = new FastHandler();
            NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                    h, findMethod(FastHandler.class, "handle"), FastHandler.class,
                    ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
            ResponderReplyWriter writer = new ResponderReplyWriter(
                    roundConn, codec, new DefaultResponderErrorHandler(false));

            CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                    "race-" + round, "rpc.race", null, ListenerInvocationMode.CORE_RESPONDER,
                    true, 2, 16, null, Duration.ofSeconds(2),
                    roundConn, invoker, writer, timer);
            container.start();

            CountDownLatch startGun = new CountDownLatch(1);
            Thread producer = Thread.ofVirtual().start(() -> {
                try {
                    startGun.await();
                    for (int i = 0; i < 16; i++) {
                        roundHandler.get().onMessage(mockMessage("rpc.race", "_INBOX." + i, "m" + i));
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            });
            Thread stopper = Thread.ofVirtual().start(() -> {
                try {
                    startGun.await();
                    container.stop(Duration.ofSeconds(2));
                    stopped.set(true);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            });
            startGun.countDown();
            producer.join(2000);
            stopper.join(2000);

            assertThat(sawInternalError).as("Round %d should never reply INTERNAL_ERROR during shutdown", round).isFalse();
            assertThat(invokedAfterStop).as("Round %d should never invoke handler after stop() returned", round).isFalse();
            assertThat(repliedAfterStop).as("Round %d should never send SERVICE_UNAVAILABLE after stop() returned", round).isFalse();
            assertThat(container.isRunning()).isFalse();
        }
    }

    @Test
    void shouldSettleAndReleaseSlotWhenTimeoutSchedulerAlreadyShutdown() throws Exception {
        ScheduledExecutorService deadTimer = Executors.newSingleThreadScheduledExecutor();
        deadTimer.shutdownNow();

        class AsyncHandler {
            CompletableFuture<String> handle(String req) {
                return new CompletableFuture<>();
            }
        }
        AsyncHandler handler = new AsyncHandler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, findMethod(AsyncHandler.class, "handle"), AsyncHandler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        ResponderReplyWriter replyWriter = new ResponderReplyWriter(
                connection, codec, new DefaultResponderErrorHandler(false));

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "dead-timer", "rpc.deadtimer", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, Duration.ofMillis(100), Duration.ofSeconds(2),
                connection, invoker, replyWriter, deadTimer);
        container.start();

        handlerRef.get().onMessage(mockMessage("rpc.deadtimer", "_INBOX.dt", "x"));

        // 即使调度器已关闭，仍应回包 INTERNAL_ERROR 且 stop() 毫秒级返回（不泄漏许可）
        ArgumentCaptor<Headers> errHeaders = ArgumentCaptor.forClass(Headers.class);
        org.mockito.Mockito.verify(connection, org.mockito.Mockito.timeout(1000))
                .publish(eq("_INBOX.dt"), errHeaders.capture(), any(byte[].class));
        assertThat(errHeaders.getValue().getFirst(ResponderError.HEADER_ERROR_CODE))
                .isEqualTo(ResponderError.CODE_INTERNAL_ERROR);

        long start = System.nanoTime();
        container.stop(Duration.ofSeconds(2));
        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isLessThan(500);
    }

    @Test
    void shouldCloseCreatedDispatcherWhenSubscribeFailsAndAllowRestart() {
        org.mockito.Mockito.doThrow(new IllegalStateException("subscribe denied"))
                .doReturn(dispatcher)
                .when(dispatcher).subscribe("rpc.subfail");

        class Handler {
            String handle(String req) {
                return req;
            }
        }
        Handler handler = new Handler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, findMethod(Handler.class, "handle"), Handler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        ResponderReplyWriter replyWriter = new ResponderReplyWriter(
                connection, codec, new DefaultResponderErrorHandler(false));

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "sub-fail", "rpc.subfail", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, null, Duration.ofSeconds(2),
                connection, invoker, replyWriter, timer);

        org.assertj.core.api.Assertions.assertThatThrownBy(container::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("subscribe denied");
        verify(connection).closeDispatcher(dispatcher);
        assertThat(container.isRunning()).isFalse();

        container.start();
        assertThat(container.isRunning()).isTrue();
        container.stop(Duration.ofSeconds(1));
    }

    @Test
    void shouldNotStarveOtherContainerTimeoutWhenOneErrorHandlerBlocks() throws Exception {
        Connection connA = mock(Connection.class);
        Dispatcher dispA = mock(Dispatcher.class);
        AtomicReference<MessageHandler> handlerA = new AtomicReference<>();
        when(connA.createDispatcher(any(MessageHandler.class))).thenAnswer(inv -> {
            handlerA.set(inv.getArgument(0));
            return dispA;
        });

        Connection connB = mock(Connection.class);
        Dispatcher dispB = mock(Dispatcher.class);
        AtomicReference<MessageHandler> handlerB = new AtomicReference<>();
        when(connB.createDispatcher(any(MessageHandler.class))).thenAnswer(inv -> {
            handlerB.set(inv.getArgument(0));
            return dispB;
        });

        CountDownLatch slowHandlerEntered = new CountDownLatch(1);
        CountDownLatch fastTimedOut = new CountDownLatch(1);
        ResponderErrorHandler slowErrorHandler = (s, m, c) -> {
            slowHandlerEntered.countDown();
            try {
                Thread.sleep(350);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return ResponderError.of(ResponderError.CODE_INTERNAL_ERROR, "slow");
        };
        ResponderErrorHandler fastErrorHandler = (s, m, c) -> {
            fastTimedOut.countDown();
            return ResponderError.of(ResponderError.CODE_INTERNAL_ERROR, "fast");
        };

        class HangAsync {
            CompletableFuture<String> handle(String req) {
                return new CompletableFuture<>();
            }
        }
        HangAsync hang = new HangAsync();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                hang, findMethod(HangAsync.class, "handle"), HangAsync.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);

        CoreNatsListenerContainer containerA = new CoreNatsListenerContainer(
                "slow-timeout", "rpc.slow", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, Duration.ofMillis(40), Duration.ofSeconds(2),
                connA, invoker, new ResponderReplyWriter(connA, codec, slowErrorHandler), timer);
        CoreNatsListenerContainer containerB = new CoreNatsListenerContainer(
                "fast-timeout", "rpc.fast", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, Duration.ofMillis(80), Duration.ofSeconds(2),
                connB, invoker, new ResponderReplyWriter(connB, codec, fastErrorHandler), timer);

        containerA.start();
        containerB.start();

        handlerA.get().onMessage(mockMessage("rpc.slow", "_INBOX.a", "a"));
        assertThat(slowHandlerEntered.await(1, TimeUnit.SECONDS)).isTrue();
        handlerB.get().onMessage(mockMessage("rpc.fast", "_INBOX.b", "b"));

        // 若定时器线程被 slowErrorHandler 阻塞 350ms，fastTimedOut 在 220ms 内绝不可能完成
        assertThat(fastTimedOut.await(220, TimeUnit.MILLISECONDS)).isTrue();

        containerA.stop(Duration.ofSeconds(2));
        containerB.stop(Duration.ofSeconds(2));
    }

    @Test
    void shouldWaitForConcurrentStoppingCallToFinish() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        class SlowHandler {
            String handle(String req) throws InterruptedException {
                started.countDown();
                release.await(2, TimeUnit.SECONDS);
                return "done";
            }
        }
        SlowHandler h = new SlowHandler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                h, findMethod(SlowHandler.class, "handle"), SlowHandler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        ResponderReplyWriter replyWriter = new ResponderReplyWriter(
                connection, codec, new DefaultResponderErrorHandler(false));

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "concurrent-stop", "rpc.cstop", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, null, Duration.ofSeconds(2),
                connection, invoker, replyWriter, timer);
        container.start();

        handlerRef.get().onMessage(mockMessage("rpc.cstop", "_INBOX.cs", "go"));
        assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();

        CountDownLatch firstFinished = new CountDownLatch(1);
        CountDownLatch secondFinished = new CountDownLatch(1);
        Thread.ofVirtual().start(() -> {
            container.stop(Duration.ofSeconds(2));
            firstFinished.countDown();
        });
        // 等待第一个 stop 进入 STOPPING 状态
        Thread.sleep(60);
        Thread.ofVirtual().start(() -> {
            container.stop(Duration.ofSeconds(2));
            secondFinished.countDown();
        });

        // 业务尚未释放时，第二个并发 stop 也必须阻塞等待
        assertThat(secondFinished.await(100, TimeUnit.MILLISECONDS)).isFalse();
        release.countDown();
        assertThat(firstFinished.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(secondFinished.await(2, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void shouldUnwrapAsyncResponderErrorFallbackOnEncodeFailureAndTimeoutListenerWithoutReply() throws Exception {
        // 1) 异步 @NatsResponder 抛出 CompletionException(IllegalArgumentException) 应解包并映射 INVALID_REQUEST
        class AsyncBadArgHandler {
            CompletableFuture<String> handle(String req) {
                return CompletableFuture.failedFuture(
                        new java.util.concurrent.CompletionException(new IllegalArgumentException("bad param")));
            }
        }
        AsyncBadArgHandler badArgHandler = new AsyncBadArgHandler();
        NatsListenerMethodInvoker badArgInvoker = new NatsListenerMethodInvoker(
                badArgHandler, findMethod(AsyncBadArgHandler.class, "handle"), AsyncBadArgHandler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        CoreNatsListenerContainer badArgContainer = new CoreNatsListenerContainer(
                "async-badarg", "rpc.badarg", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, null, Duration.ofSeconds(2),
                connection, badArgInvoker, new ResponderReplyWriter(connection, codec, new DefaultResponderErrorHandler(false)), timer);
        badArgContainer.start();
        handlerRef.get().onMessage(mockMessage("rpc.badarg", "_INBOX.ba", "x"));
        ArgumentCaptor<Headers> baHeaders = ArgumentCaptor.forClass(Headers.class);
        org.mockito.Mockito.verify(connection, org.mockito.Mockito.timeout(1000))
                .publish(eq("_INBOX.ba"), baHeaders.capture(), any(byte[].class));
        assertThat(baHeaders.getValue().getFirst(ResponderError.HEADER_ERROR_CODE))
                .isEqualTo(ResponderError.CODE_INVALID_REQUEST);
        badArgContainer.stop(Duration.ofSeconds(1));

        // 2) @NatsResponder 返回值编码失败应降级走 writeError 并映射为 INTERNAL_ERROR（不误标为客户端 INVALID_REQUEST）
        NatsMessageCodec failingEncodeCodec = new NatsMessageCodec() {
            @Override
            public byte[] encode(Object payload) {
                throw new io.github.codingox.nats.exception.NatsSerializationException("encode boom");
            }

            @Override
            public Object decode(byte[] data, org.springframework.core.ResolvableType targetType) {
                return new String(data, StandardCharsets.UTF_8);
            }
        };
        class EncodeFailHandler {
            Object handle(String req) {
                return new Object();
            }
        }
        EncodeFailHandler encodeFailHandler = new EncodeFailHandler();
        NatsListenerMethodInvoker encodeFailInvoker = new NatsListenerMethodInvoker(
                encodeFailHandler, findMethod(EncodeFailHandler.class, "handle"), EncodeFailHandler.class,
                ListenerInvocationMode.CORE_RESPONDER, failingEncodeCodec, s -> s);
        CoreNatsListenerContainer encodeFailContainer = new CoreNatsListenerContainer(
                "encode-fail", "rpc.encfail", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, null, Duration.ofSeconds(2),
                connection, encodeFailInvoker,
                new ResponderReplyWriter(connection, failingEncodeCodec, new DefaultResponderErrorHandler(false)), timer);
        encodeFailContainer.start();
        handlerRef.get().onMessage(mockMessage("rpc.encfail", "_INBOX.ef", "x"));
        ArgumentCaptor<Headers> efHeaders = ArgumentCaptor.forClass(Headers.class);
        org.mockito.Mockito.verify(connection, org.mockito.Mockito.timeout(1000))
                .publish(eq("_INBOX.ef"), efHeaders.capture(), any(byte[].class));
        assertThat(efHeaders.getValue().getFirst(ResponderError.HEADER_ERROR_CODE))
                .isEqualTo(ResponderError.CODE_INTERNAL_ERROR);
        encodeFailContainer.stop(Duration.ofSeconds(1));

        // 2b) 请求体反序列化失败仍应映射为 INVALID_REQUEST
        NatsMessageCodec failingDecodeCodec = new NatsMessageCodec() {
            @Override
            public byte[] encode(Object payload) {
                return new byte[0];
            }

            @Override
            public Object decode(byte[] data, org.springframework.core.ResolvableType targetType) {
                throw new io.github.codingox.nats.exception.NatsSerializationException("decode boom");
            }
        };
        NatsListenerMethodInvoker decodeFailInvoker = new NatsListenerMethodInvoker(
                encodeFailHandler, findMethod(EncodeFailHandler.class, "handle"), EncodeFailHandler.class,
                ListenerInvocationMode.CORE_RESPONDER, failingDecodeCodec, s -> s);
        CoreNatsListenerContainer decodeFailContainer = new CoreNatsListenerContainer(
                "decode-fail", "rpc.decfail", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, null, Duration.ofSeconds(2),
                connection, decodeFailInvoker,
                new ResponderReplyWriter(connection, failingDecodeCodec, new DefaultResponderErrorHandler(false)), timer);
        decodeFailContainer.start();
        handlerRef.get().onMessage(mockMessage("rpc.decfail", "_INBOX.df", "x"));
        ArgumentCaptor<Headers> dfHeaders = ArgumentCaptor.forClass(Headers.class);
        org.mockito.Mockito.verify(connection, org.mockito.Mockito.timeout(1000))
                .publish(eq("_INBOX.df"), dfHeaders.capture(), any(byte[].class));
        assertThat(dfHeaders.getValue().getFirst(ResponderError.HEADER_ERROR_CODE))
                .isEqualTo(ResponderError.CODE_INVALID_REQUEST);
        decodeFailContainer.stop(Duration.ofSeconds(1));

        // 3) @NatsListener（非 Responder）触发 asyncTimeout 应释放许可让下一条消息继续执行且不回包
        AtomicInteger listenerCalls = new AtomicInteger();
        CountDownLatch secondListenerDone = new CountDownLatch(1);
        class AsyncListenerHandler {
            CompletableFuture<Void> onEvent(String req) {
                if (listenerCalls.incrementAndGet() == 1) {
                    return new CompletableFuture<>();
                }
                secondListenerDone.countDown();
                return CompletableFuture.completedFuture(null);
            }
        }
        AsyncListenerHandler listenerHandler = new AsyncListenerHandler();
        NatsListenerMethodInvoker listenerInvoker = new NatsListenerMethodInvoker(
                listenerHandler, findMethod(AsyncListenerHandler.class, "onEvent"), AsyncListenerHandler.class,
                ListenerInvocationMode.CORE_LISTENER, codec, s -> s);
        CoreNatsListenerContainer listenerContainer = new CoreNatsListenerContainer(
                "async-listener-to", "evt.timeout", null, ListenerInvocationMode.CORE_LISTENER,
                true, 1, 4, Duration.ofMillis(80), Duration.ofSeconds(2),
                connection, listenerInvoker, null, timer);
        listenerContainer.start();
        handlerRef.get().onMessage(mockMessage("evt.timeout", "_INBOX.shouldNotReply", "first"));
        handlerRef.get().onMessage(mockMessage("evt.timeout", null, "second"));
        assertThat(secondListenerDone.await(2, TimeUnit.SECONDS)).isTrue();
        verify(connection, never()).publish(eq("_INBOX.shouldNotReply"), any(Headers.class), any(byte[].class));
        verify(connection, never()).publish(eq("_INBOX.shouldNotReply"), any(byte[].class));
        listenerContainer.stop(Duration.ofSeconds(1));
    }

    @Test
    void shouldNotLeakDispatcherWhenStopRacesWithStartCreateDispatcher() throws Exception {
        CountDownLatch createEntered = new CountDownLatch(1);
        CountDownLatch allowCreateReturn = new CountDownLatch(1);
        CountDownLatch startFinished = new CountDownLatch(1);
        CountDownLatch stopFinished = new CountDownLatch(1);

        when(connection.createDispatcher(any(MessageHandler.class))).thenAnswer(inv -> {
            handlerRef.set(inv.getArgument(0));
            createEntered.countDown();
            allowCreateReturn.await(2, TimeUnit.SECONDS);
            return dispatcher;
        });

        class Handler {
            String handle(String req) {
                return req;
            }
        }
        Handler handler = new Handler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, findMethod(Handler.class, "handle"), Handler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        ResponderReplyWriter replyWriter = new ResponderReplyWriter(
                connection, codec, new DefaultResponderErrorHandler(false));

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "start-stop-race", "rpc.race-start", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, null, Duration.ofSeconds(2),
                connection, invoker, replyWriter, timer);

        Thread startThread = Thread.ofVirtual().start(() -> {
            container.start();
            startFinished.countDown();
        });
        assertThat(createEntered.await(2, TimeUnit.SECONDS)).isTrue();

        Thread stopThread = Thread.ofVirtual().start(() -> {
            container.stop(Duration.ofSeconds(2));
            stopFinished.countDown();
        });

        // 在 createDispatcher 尚未返回前，stop() 不得跳过 closeDispatcher 提前结束
        boolean stoppedEarly = stopFinished.await(120, TimeUnit.MILLISECONDS);
        allowCreateReturn.countDown();
        assertThat(startFinished.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(stopFinished.await(2, TimeUnit.SECONDS)).isTrue();
        startThread.join(2000);
        stopThread.join(2000);

        assertThat(stoppedEarly).isFalse();
        assertThat(container.isRunning()).isFalse();
        verify(connection).closeDispatcher(dispatcher);
    }

    @Test
    void shouldCleanupDispatcherAndAllowRestartWhenStartSubscribeThrowsError() {
        AssertionError fatalError = new AssertionError("subscribe fatal error");
        org.mockito.Mockito.doThrow(fatalError)
                .doReturn(dispatcher)
                .when(dispatcher).subscribe("rpc.err");

        class Handler {
            String handle(String req) {
                return req;
            }
        }
        Handler handler = new Handler();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                handler, findMethod(Handler.class, "handle"), Handler.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        ResponderReplyWriter replyWriter = new ResponderReplyWriter(
                connection, codec, new DefaultResponderErrorHandler(false));
        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                "start-error", "rpc.err", null, ListenerInvocationMode.CORE_RESPONDER,
                true, 1, 4, null, Duration.ofSeconds(2),
                connection, invoker, replyWriter, timer);

        org.assertj.core.api.Assertions.assertThatThrownBy(container::start)
                .isSameAs(fatalError);
        assertThat(container.isRunning()).isFalse();
        verify(connection).closeDispatcher(dispatcher);

        // 异常清理彻底后，允许再次 start() 成功
        container.start();
        assertThat(container.isRunning()).isTrue();
        container.stop(Duration.ofSeconds(1));
        assertThat(container.isRunning()).isFalse();
    }

    private static Message mockMessage(String subject, String replyTo, String payload) {
        Message msg = mock(Message.class);
        when(msg.getSubject()).thenReturn(subject);
        when(msg.getReplyTo()).thenReturn(replyTo);
        when(msg.getData()).thenReturn(payload.getBytes(StandardCharsets.UTF_8));
        return msg;
    }

    private static Method findMethod(Class<?> type, String name) {
        for (Method method : ReflectionUtils.getDeclaredMethods(type)) {
            if (method.getName().equals(name)) {
                return method;
            }
        }
        throw new IllegalArgumentException("Method not found: " + name);
    }
}
