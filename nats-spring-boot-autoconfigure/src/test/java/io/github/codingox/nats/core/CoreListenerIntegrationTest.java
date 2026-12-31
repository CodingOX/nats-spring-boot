// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.codingox.nats.annotation.NatsHeader;
import io.github.codingox.nats.annotation.NatsListener;
import io.github.codingox.nats.annotation.NatsResponder;
import io.github.codingox.nats.annotation.NatsSubject;
import io.github.codingox.nats.autoconfigure.NatsAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsCodecAutoConfiguration;
import io.github.codingox.nats.exception.NatsNoRespondersException;
import io.github.codingox.nats.exception.NatsRemoteException;
import io.github.codingox.nats.listener.NatsListenerEndpointRegistry;
import io.nats.client.Connection;
import io.nats.client.impl.Headers;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.ParameterizedTypeReference;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 面向真实 NATS Server（纯 Core 模式，不启用 {@code -js}）的 M3 端到端集成测试。
 */
@Testcontainers
class CoreListenerIntegrationTest {

    @Container
    static final GenericContainer<?> NATS_CONTAINER = new GenericContainer<>(
            System.getProperty("nats.test.image", "nats:2.12-alpine"))
            .withExposedPorts(4222)
            .waitingFor(Wait.forListeningPort());

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    NatsCodecAutoConfiguration.class,
                    NatsAutoConfiguration.class));

    record OrderEvent(String id, int amount) {
    }

    private static String natsUrl() {
        return "nats://" + NATS_CONTAINER.getHost() + ":" + NATS_CONTAINER.getMappedPort(4222);
    }

    @Test
    void shouldBroadcastAndLoadBalanceListenersWithWildcardsHeadersAndGenerics() {
        BroadcastAndQueueBean bean = new BroadcastAndQueueBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + natsUrl(),
                        "spring.application.name=it-core-listeners")
                .withBean("handlers", BroadcastAndQueueBean.class, () -> bean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsTemplate template = context.getBean(NatsTemplate.class);
                    Connection conn = context.getBean(Connection.class);
                    conn.flush(Duration.ofSeconds(2));

                    // 1) 广播订阅（2 个无 queueGroup 监听器都应收到，含 @NatsSubject / @NatsHeader / 空 Headers 非空 / 泛型 List）
                    Headers headers = new Headers().add("X-Trace-Id", "trace-bc-1");
                    template.publish("it.bc.orders.v1", List.of(new OrderEvent("O-1", 10)), headers);
                    template.publish("it.bc.empty", new OrderEvent("O-2", 20));
                    conn.flush(Duration.ofSeconds(2));

                    assertThat(bean.broadcastLatch.await(3, TimeUnit.SECONDS)).isTrue();
                    assertThat(bean.emptyHeadersLatch.await(3, TimeUnit.SECONDS)).isTrue();
                    assertThat(bean.broadcastASubjects).containsExactly("it.bc.orders.v1");
                    assertThat(bean.broadcastATraces).containsExactly("trace-bc-1");
                    assertThat(bean.broadcastATenants).containsExactly("default-tenant");
                    assertThat(bean.broadcastAOptional).containsNull();
                    assertThat(bean.broadcastAList).containsExactly(new OrderEvent("O-1", 10));
                    assertThat(bean.broadcastBList).containsExactly(new OrderEvent("O-1", 10));
                    assertThat(bean.emptyHeadersNotNull).isTrue();

                    // 2) 队列组负载均衡：总计发送 12 条，同组两个监听者消费总数严格等于 12
                    for (int i = 0; i < 12; i++) {
                        template.publish("it.qg.work", new OrderEvent("W-" + i, i));
                    }
                    conn.flush(Duration.ofSeconds(2));
                    assertThat(bean.queueLatch.await(3, TimeUnit.SECONDS)).isTrue();
                    // 留短暂窗口确认没有重复投递
                    Thread.sleep(150);
                    assertThat(bean.queueTotal.get()).isEqualTo(12);
                    assertThat(bean.queueOne.get() + bean.queueTwo.get()).isEqualTo(12);
                });
    }

    @Test
    void shouldHandleSyncAsyncVoidNullAndQueueGroupRespondersEndToEnd() {
        ResponderMatrixBean bean = new ResponderMatrixBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + natsUrl(),
                        "spring.application.name=it-core-resp-svc")
                .withBean("respHandlers", ResponderMatrixBean.class, () -> bean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsTemplate template = context.getBean(NatsTemplate.class);
                    Connection conn = context.getBean(Connection.class);
                    conn.flush(Duration.ofSeconds(2));

                    // 同步 DTO
                    OrderEvent syncReply = template.request("it.rpc.sync", new OrderEvent("S-1", 7), OrderEvent.class);
                    assertThat(syncReply).isEqualTo(new OrderEvent("S-1-OK", 14));

                    // 异步 CompletableFuture<List<OrderEvent>>
                    CompletableFuture<List<OrderEvent>> asyncReply = template.requestAsync(
                            "it.rpc.async", new OrderEvent("A-1", 3), new ParameterizedTypeReference<>() {
                            });
                    assertThat(asyncReply.get(3, TimeUnit.SECONDS))
                            .containsExactly(new OrderEvent("A-1", 3), new OrderEvent("A-1", 6));

                    // void 空响应与 null 响应
                    assertThat(template.request("it.rpc.void", "ping", Void.class)).isNull();
                    assertThat(template.request("it.rpc.null", "ping", String.class)).isEqualTo("");

                    // 默认 queueGroup（spring.application.name）负载均衡：单请求仅执行一次
                    for (int i = 0; i < 6; i++) {
                        assertThat(template.request("it.rpc.defaultqg", "m-" + i, String.class)).startsWith("ok:");
                    }
                    assertThat(bean.defaultQgCalls.get()).isEqualTo(6);

                    // NO_QUEUE_GROUP 关闭队列组生效（至少可正常响应）
                    assertThat(template.request("it.rpc.noqg", "hi", String.class)).isEqualTo("noqg:hi");
                });
    }

    @Test
    void shouldReturnChineseBusinessErrorAndFallbackOnHandlerFailureOrIllegalExtraHeaders() {
        ResponderErrorHandler handler = (subject, message, cause) -> {
            if ("it.err.chinese".equals(subject)) {
                return ResponderError.of("BIZ_RULE_VIOLATION", "库存不足，无法下单（SKU-99）");
            }
            if ("it.err.throw".equals(subject)) {
                throw new IllegalStateException("error handler crashed");
            }
            Headers badHeaders = new Headers().add("X-Illegal", "中文非ASCII头");
            return new ResponderError("BIZ_BAD_HEADER", "不应看到此消息", badHeaders);
        };

        contextRunner
                .withPropertyValues(
                        "nats.servers=" + natsUrl(),
                        "spring.application.name=it-core-err")
                .withBean("customErrHandler", ResponderErrorHandler.class, () -> handler)
                .withBean("errResponder", ErrorResponderBean.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsTemplate template = context.getBean(NatsTemplate.class);
                    context.getBean(Connection.class).flush(Duration.ofSeconds(2));

                    assertThatThrownBy(() -> template.request("it.err.chinese", "x", String.class))
                            .isInstanceOf(NatsRemoteException.class)
                            .satisfies(ex -> {
                                NatsRemoteException re = (NatsRemoteException) ex;
                                assertThat(re.getErrorCode()).isEqualTo("BIZ_RULE_VIOLATION");
                                assertThat(re.getErrorMessage()).isEqualTo("库存不足，无法下单（SKU-99）");
                            });

                    assertThatThrownBy(() -> template.request("it.err.throw", "x", String.class,
                            RequestOptions.ofTimeout(Duration.ofSeconds(2))))
                            .isInstanceOf(NatsRemoteException.class)
                            .satisfies(ex -> {
                                NatsRemoteException re = (NatsRemoteException) ex;
                                assertThat(re.getErrorCode()).isEqualTo(ResponderError.CODE_INTERNAL_ERROR);
                                assertThat(re.getErrorMessage()).isEqualTo("Internal error");
                            });

                    assertThatThrownBy(() -> template.request("it.err.badheader", "x", String.class,
                            RequestOptions.ofTimeout(Duration.ofSeconds(2))))
                            .isInstanceOf(NatsRemoteException.class)
                            .satisfies(ex -> {
                                NatsRemoteException re = (NatsRemoteException) ex;
                                assertThat(re.getErrorCode()).isEqualTo(ResponderError.CODE_INTERNAL_ERROR);
                                assertThat(re.getErrorMessage()).isEqualTo("Internal error");
                            });
                });
    }

    @Test
    void shouldRejectOverloadedResponderImmediatelyAndRecoverAfterRelease() {
        OverloadResponderBean bean = new OverloadResponderBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + natsUrl(),
                        "spring.application.name=it-core-overload",
                        "nats.core.default-concurrency=1",
                        "nats.core.max-pending-tasks=1")
                .withBean("overloadBean", OverloadResponderBean.class, () -> bean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsTemplate template = context.getBean(NatsTemplate.class);
                    context.getBean(Connection.class).flush(Duration.ofSeconds(2));

                    // r1 在途阻塞，r2 占满容量 1 的队列
                    CompletableFuture<String> r1 = template.requestAsync("it.rpc.overload", "r1", String.class,
                            RequestOptions.ofTimeout(Duration.ofSeconds(3)));
                    assertThat(bean.r1Started.await(2, TimeUnit.SECONDS)).isTrue();
                    CompletableFuture<String> r2 = template.requestAsync("it.rpc.overload", "r2", String.class,
                            RequestOptions.ofTimeout(Duration.ofSeconds(3)));
                    // 短暂等待 r2 抵达服务端并进入排队队列
                    Thread.sleep(80);

                    // r3 立即被拒 SERVICE_UNAVAILABLE
                    assertThatThrownBy(() -> template.request("it.rpc.overload", "r3", String.class,
                            RequestOptions.ofTimeout(Duration.ofSeconds(2))))
                            .isInstanceOf(NatsRemoteException.class)
                            .satisfies(ex -> {
                                NatsRemoteException re = (NatsRemoteException) ex;
                                assertThat(re.getErrorCode()).isEqualTo(ResponderError.CODE_SERVICE_UNAVAILABLE);
                                assertThat(re.getErrorMessage()).isEqualTo("Service overloaded");
                            });

                    // 释放 r1 后，r1/r2 与新请求 r4 全部正常恢复
                    bean.releaseR1.countDown();
                    assertThat(r1.get(3, TimeUnit.SECONDS)).isEqualTo("ok:r1");
                    assertThat(r2.get(3, TimeUnit.SECONDS)).isEqualTo("ok:r2");
                    assertThat(template.request("it.rpc.overload", "r4", String.class)).isEqualTo("ok:r4");
                });
    }

    @Test
    void shouldApplyOptionalAsyncTimeoutIndependentlyOfRequestTimeout() {
        // 1) 未配置 async-timeout 时，慢于 request-timeout(120ms) 的异步任务不被容器提前截断
        SlowAsyncBean slowBean = new SlowAsyncBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + natsUrl(),
                        "spring.application.name=it-core-no-async-timeout",
                        "nats.core.request-timeout=120ms")
                .withBean("slowAsync", SlowAsyncBean.class, () -> slowBean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsTemplate template = context.getBean(NatsTemplate.class);
                    context.getBean(Connection.class).flush(Duration.ofSeconds(2));

                    String reply = template.request("it.rpc.slow-async", "go", String.class,
                            RequestOptions.ofTimeout(Duration.ofSeconds(2)));
                    assertThat(reply).isEqualTo("slow-ok");
                });

        // 2) 配置 async-timeout=180ms 后，挂起的异步任务超时回错并释放并发许可让后续请求恢复
        HangingAsyncBean hangBean = new HangingAsyncBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + natsUrl(),
                        "spring.application.name=it-core-async-timeout",
                        "nats.core.default-concurrency=1",
                        "nats.core.async-timeout=180ms")
                .withBean("hangAsync", HangingAsyncBean.class, () -> hangBean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsTemplate template = context.getBean(NatsTemplate.class);
                    context.getBean(Connection.class).flush(Duration.ofSeconds(2));

                    assertThatThrownBy(() -> template.request("it.rpc.hang-async", "hang", String.class,
                            RequestOptions.ofTimeout(Duration.ofSeconds(2))))
                            .isInstanceOf(NatsRemoteException.class)
                            .satisfies(ex -> assertThat(((NatsRemoteException) ex).getErrorCode())
                                    .isEqualTo(ResponderError.CODE_INTERNAL_ERROR));

                    // 许可已释放，后续正常请求可立即通过
                    assertThat(template.request("it.rpc.hang-async", "ok", String.class,
                            RequestOptions.ofTimeout(Duration.ofSeconds(2)))).isEqualTo("recovered");
                });
    }

    @Test
    void shouldSupportManualStartStopRestartAndGracefulShutdownWithInFlightRequest() {
        ManualLifecycleBean manualBean = new ManualLifecycleBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + natsUrl(),
                        "spring.application.name=it-core-manual")
                .withBean("manualBean", ManualLifecycleBean.class, () -> manualBean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsListenerEndpointRegistry registry = context.getBean(NatsListenerEndpointRegistry.class);
                    NatsTemplate template = context.getBean(NatsTemplate.class);
                    Connection conn = context.getBean(Connection.class);
                    conn.flush(Duration.ofSeconds(2));

                    // 初始未启动
                    assertThat(registry.isRunning("manual-rpc")).isFalse();
                    assertThatThrownBy(() -> template.request("it.rpc.manual", "hi", String.class,
                            RequestOptions.ofTimeout(Duration.ofMillis(500))))
                            .isInstanceOf(NatsNoRespondersException.class);

                    // 手动启动 -> 正常服务
                    registry.start("manual-rpc");
                    conn.flush(Duration.ofSeconds(2));
                    assertThat(registry.isRunning("manual-rpc")).isTrue();
                    assertThat(template.request("it.rpc.manual", "hi", String.class)).isEqualTo("manual:hi");

                    // 手动停止 -> 无法响应
                    registry.stop("manual-rpc");
                    conn.flush(Duration.ofSeconds(2));
                    assertThat(registry.isRunning("manual-rpc")).isFalse();
                    assertThatThrownBy(() -> template.request("it.rpc.manual", "hi", String.class,
                            RequestOptions.ofTimeout(Duration.ofMillis(500))))
                            .isInstanceOf(NatsNoRespondersException.class);

                    // 再次启动 -> 恢复服务
                    registry.start("manual-rpc");
                    conn.flush(Duration.ofSeconds(2));
                    assertThat(template.request("it.rpc.manual", "again", String.class)).isEqualTo("manual:again");
                });

        // 优雅停机端到端：在途请求执行期间关闭 ApplicationContext，容器等待在途请求完成并成功回包
        GracefulResponderBean gracefulBean = new GracefulResponderBean();
        AtomicReference<CompletableFuture<String>> inFlightReplyRef = new AtomicReference<>();
        AtomicReference<Connection> managedConnRef = new AtomicReference<>();
        AtomicReference<Connection> clientConnRef = new AtomicReference<>();

        contextRunner
                .withPropertyValues(
                        "nats.servers=" + natsUrl(),
                        "spring.application.name=it-core-graceful",
                        "nats.shutdown.listener-stop-timeout=3s",
                        "nats.shutdown.drain-timeout=2s")
                .withBean("gracefulBean", GracefulResponderBean.class, () -> gracefulBean)
                .run(context -> {
                    ConfigurableApplicationContext configurable = context;
                    managedConnRef.set(configurable.getBean(Connection.class));
                    Connection callerConn = io.nats.client.Nats.connect(natsUrl());
                    clientConnRef.set(callerConn);
                    NatsTemplate callerTemplate = new DefaultNatsTemplate(
                            callerConn,
                            configurable.getBean(io.github.codingox.nats.codec.NatsMessageCodec.class),
                            Duration.ofSeconds(3));
                    managedConnRef.get().flush(Duration.ofSeconds(2));

                    inFlightReplyRef.set(callerTemplate.requestAsync("it.rpc.graceful", "req-1", String.class));
                    assertThat(gracefulBean.started.await(2, TimeUnit.SECONDS)).isTrue();

                    // 异步释放业务处理（模拟停机期间仍在执行的短耗时请求）
                    Thread.ofVirtual().start(() -> {
                        try {
                            Thread.sleep(200);
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                        }
                        gracefulBean.release.countDown();
                    });
                    // 退出 run(...) 立即触发 context.close() 优雅停机
                });

        try {
            assertThat(inFlightReplyRef.get().get(3, TimeUnit.SECONDS)).isEqualTo("graceful:req-1");
            assertThat(managedConnRef.get().getStatus()).isEqualTo(Connection.Status.CLOSED);
        } catch (InterruptedException | ExecutionException | java.util.concurrent.TimeoutException ex) {
            throw new AssertionError("Graceful shutdown interrupted in-flight reply", ex);
        } finally {
            if (clientConnRef.get() != null) {
                try {
                    clientConnRef.get().close();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    static class BroadcastAndQueueBean {
        final CountDownLatch broadcastLatch = new CountDownLatch(2);
        final List<String> broadcastASubjects = new CopyOnWriteArrayList<>();
        final List<String> broadcastATraces = new CopyOnWriteArrayList<>();
        final List<String> broadcastATenants = new CopyOnWriteArrayList<>();
        final List<String> broadcastAOptional = new CopyOnWriteArrayList<>();
        final List<OrderEvent> broadcastAList = new CopyOnWriteArrayList<>();
        final List<OrderEvent> broadcastBList = new CopyOnWriteArrayList<>();
        final CountDownLatch emptyHeadersLatch = new CountDownLatch(1);
        volatile boolean emptyHeadersNotNull;

        final CountDownLatch queueLatch = new CountDownLatch(12);
        final AtomicInteger queueTotal = new AtomicInteger();
        final AtomicInteger queueOne = new AtomicInteger();
        final AtomicInteger queueTwo = new AtomicInteger();

        @NatsListener(id = "bc-a", subject = "it.bc.orders.*")
        void broadcastA(
                @NatsSubject String subject,
                @NatsHeader("X-Trace-Id") String traceId,
                @NatsHeader(name = "X-Tenant", defaultValue = "default-tenant") String tenant,
                @NatsHeader(name = "X-Optional", required = false) String opt,
                List<OrderEvent> events) {
            broadcastASubjects.add(subject);
            broadcastATraces.add(traceId);
            broadcastATenants.add(tenant);
            broadcastAOptional.add(opt);
            broadcastAList.addAll(events);
            broadcastLatch.countDown();
        }

        @NatsListener(id = "bc-b", subject = "it.bc.orders.>")
        void broadcastB(List<OrderEvent> events) {
            broadcastBList.addAll(events);
            broadcastLatch.countDown();
        }

        @NatsListener(id = "bc-empty", subject = "it.bc.empty")
        void broadcastEmptyHeaders(Headers headers, OrderEvent event) {
            this.emptyHeadersNotNull = (headers != null && headers.isEmpty());
            emptyHeadersLatch.countDown();
        }

        @NatsListener(id = "qg-1", subject = "it.qg.work", queueGroup = "workers")
        void queueOne(OrderEvent event) {
            queueOne.incrementAndGet();
            queueTotal.incrementAndGet();
            queueLatch.countDown();
        }

        @NatsListener(id = "qg-2", subject = "it.qg.work", queueGroup = "workers")
        void queueTwo(OrderEvent event) {
            queueTwo.incrementAndGet();
            queueTotal.incrementAndGet();
            queueLatch.countDown();
        }
    }

    static class ResponderMatrixBean {
        final AtomicInteger defaultQgCalls = new AtomicInteger();

        @NatsResponder(id = "rpc-sync", subject = "it.rpc.sync")
        OrderEvent sync(OrderEvent req) {
            return new OrderEvent(req.id() + "-OK", req.amount() * 2);
        }

        @NatsResponder(id = "rpc-async", subject = "it.rpc.async")
        CompletableFuture<List<OrderEvent>> async(OrderEvent req) {
            return CompletableFuture.supplyAsync(() -> List.of(req, new OrderEvent(req.id(), req.amount() * 2)));
        }

        @NatsResponder(id = "rpc-void", subject = "it.rpc.void")
        void voidReply(String req) {
        }

        @NatsResponder(id = "rpc-null", subject = "it.rpc.null")
        String nullReply(String req) {
            return null;
        }

        @NatsResponder(id = "rpc-dqg-1", subject = "it.rpc.defaultqg")
        String defaultQgOne(String req) {
            defaultQgCalls.incrementAndGet();
            return "ok:1:" + req;
        }

        @NatsResponder(id = "rpc-dqg-2", subject = "it.rpc.defaultqg")
        String defaultQgTwo(String req) {
            defaultQgCalls.incrementAndGet();
            return "ok:2:" + req;
        }

        @NatsResponder(id = "rpc-noqg", subject = "it.rpc.noqg", queueGroup = NatsResponder.NO_QUEUE_GROUP)
        String noQg(String req) {
            return "noqg:" + req;
        }
    }

    static class ErrorResponderBean {
        @NatsResponder(id = "err-chinese", subject = "it.err.chinese")
        String chinese(String req) {
            throw new IllegalStateException("biz");
        }

        @NatsResponder(id = "err-throw", subject = "it.err.throw")
        String throwing(String req) {
            throw new IllegalStateException("boom");
        }

        @NatsResponder(id = "err-badheader", subject = "it.err.badheader")
        String badHeader(String req) {
            throw new IllegalStateException("bad");
        }
    }

    static class OverloadResponderBean {
        final CountDownLatch r1Started = new CountDownLatch(1);
        final CountDownLatch releaseR1 = new CountDownLatch(1);

        @NatsResponder(id = "rpc-overload", subject = "it.rpc.overload")
        String handle(String req) throws InterruptedException {
            if ("r1".equals(req)) {
                r1Started.countDown();
                releaseR1.await(3, TimeUnit.SECONDS);
            }
            return "ok:" + req;
        }
    }

    static class SlowAsyncBean {
        @NatsResponder(id = "rpc-slow-async", subject = "it.rpc.slow-async")
        CompletableFuture<String> handle(String req) {
            CompletableFuture<String> f = new CompletableFuture<>();
            Thread.ofVirtual().start(() -> {
                try {
                    Thread.sleep(250);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                f.complete("slow-ok");
            });
            return f;
        }
    }

    static class HangingAsyncBean {
        @NatsResponder(id = "rpc-hang-async", subject = "it.rpc.hang-async")
        CompletableFuture<String> handle(String req) {
            if ("hang".equals(req)) {
                return new CompletableFuture<>();
            }
            return CompletableFuture.completedFuture("recovered");
        }
    }

    static class ManualLifecycleBean {
        @NatsResponder(id = "manual-rpc", subject = "it.rpc.manual", autoStartup = "false")
        String handle(String req) {
            return "manual:" + req;
        }
    }

    static class GracefulResponderBean {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @NatsResponder(id = "rpc-graceful", subject = "it.rpc.graceful")
        String handle(String req) throws InterruptedException {
            started.countDown();
            release.await(3, TimeUnit.SECONDS);
            return "graceful:" + req;
        }
    }
}
