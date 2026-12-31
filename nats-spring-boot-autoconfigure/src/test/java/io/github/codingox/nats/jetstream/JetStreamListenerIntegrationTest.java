// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import io.github.codingox.nats.annotation.AckMode;
import io.github.codingox.nats.annotation.JetStreamListener;
import io.github.codingox.nats.annotation.NatsHeader;
import io.github.codingox.nats.annotation.NatsSubject;
import io.github.codingox.nats.autoconfigure.JetStreamAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsCodecAutoConfiguration;
import io.github.codingox.nats.exception.NatsNonRetryableException;
import io.github.codingox.nats.listener.NatsListenerEndpointRegistry;
import io.nats.client.Connection;
import io.nats.client.ConsumerContext;
import io.nats.client.Dispatcher;
import io.nats.client.FetchConsumeOptions;
import io.nats.client.FetchConsumer;
import io.nats.client.JetStream;
import io.nats.client.JetStreamManagement;
import io.nats.client.Message;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsJetStreamMetaData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 面向真实 NATS 2.12 JetStream ({@code -js}) 容器的 M5 端到端集成测试。
 */
@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
class JetStreamListenerIntegrationTest {

    @Container
    static final GenericContainer<?> JS_CONTAINER = new GenericContainer<>(
            System.getProperty("nats.test.image", "nats:2.12-alpine"))
            .withCommand("-js")
            .withExposedPorts(4222)
            .waitingFor(Wait.forLogMessage(".*Server is ready.*", 1));

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    NatsCodecAutoConfiguration.class,
                    NatsAutoConfiguration.class,
                    JetStreamAutoConfiguration.class));

    record OrderPayload(String orderId, int amount) {
    }

    private static String jsUrl() {
        return "nats://" + JS_CONTAINER.getHost() + ":" + JS_CONTAINER.getMappedPort(4222);
    }

    @Test
    void autoSyncAndAsyncRespectsPrefetchConcurrencyAndBindsAllParameters() throws Exception {
        SyncAndAsyncBean bean = new SyncAndAsyncBean();

        contextRunner
                .withPropertyValues(
                        "nats.servers=" + jsUrl(),
                        "spring.application.name=it-js-auto",
                        "nats.jetstream.stream-provisioning=create_if_absent")
                .withBean("handlers", SyncAndAsyncBean.class, () -> bean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);

                    // 1) 同步参数绑定（@NatsSubject / @NatsHeader / Headers / NatsJetStreamMetaData / Record）
                    Headers headers = new Headers().add("X-Trace-Id", "tr-js-1");
                    template.publish("it.auto.sync.v1", new OrderPayload("O-1", 100), headers, null);
                    assertThat(bean.syncDone.await(5, TimeUnit.SECONDS)).isTrue();
                    assertThat(bean.syncSubject).isEqualTo("it.auto.sync.v1");
                    assertThat(bean.syncTrace).isEqualTo("tr-js-1");
                    assertThat(bean.syncHeaders).isNotNull();
                    assertThat(bean.syncHeaders.getFirst("X-Trace-Id")).isEqualTo("tr-js-1");
                    assertThat(bean.syncMeta).isNotNull();
                    assertThat(bean.syncMeta.deliveredCount()).isEqualTo(1L);
                    assertThat(bean.syncPayload).isEqualTo(new OrderPayload("O-1", 100));

                    // 2) 异步 CompletableFuture<Void>：concurrency=2, prefetch=3
                    for (int i = 1; i <= 5; i++) {
                        template.publish("it.auto.async.v1", new OrderPayload("A-" + i, i));
                    }
                    assertThat(bean.twoAsyncStarted.await(5, TimeUnit.SECONDS)).isTrue();
                    Thread.sleep(250);
                    assertThat(bean.maxAsyncActive.get()).isEqualTo(2);
                    // 在途未释放时，服务端投递到本实例的消息总数绝不超过 prefetch=3
                    ConsumerInfo duringInfo = jsm.getConsumerInfo("IT_AUTO_ASYNC", "d_auto_async");
                    assertThat(duringInfo.getNumAckPending()).isLessThanOrEqualTo(3);

                    bean.asyncGate.complete(null);
                    assertThat(bean.allAsyncDone.await(5, TimeUnit.SECONDS)).isTrue();
                    awaitCondition(5000, () -> {
                        ConsumerInfo info = jsm.getConsumerInfo("IT_AUTO_ASYNC", "d_auto_async");
                        return info.getAckFloor().getStreamSequence() == 5L && info.getNumAckPending() == 0;
                    });
                });
    }

    @Test
    void manualModeAckNakWithDelayTermDuplicateErrorDeserAdvisoryForgotAckAndPostAckException() throws Exception {
        ManualBean bean = new ManualBean();

        contextRunner
                .withPropertyValues(
                        "nats.servers=" + jsUrl(),
                        "spring.application.name=it-js-manual",
                        "nats.jetstream.stream-provisioning=create_if_absent",
                        "nats.jetstream.consumer.auto-in-progress.enabled=false")
                .withBean("manualHandlers", ManualBean.class, () -> bean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    Connection conn = context.getBean(Connection.class);
                    JetStream js = context.getBean(JetStream.class);
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);

                    List<String> terminatedAdvisories = new CopyOnWriteArrayList<>();
                    CountDownLatch termAdvisoryLatch = new CountDownLatch(2);
                    Dispatcher advDispatcher = conn.createDispatcher(msg -> {
                        terminatedAdvisories.add(new String(msg.getData(), StandardCharsets.UTF_8));
                        termAdvisoryLatch.countDown();
                    });
                    advDispatcher.subscribe("$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.IT_MANUAL.d_manual");
                    conn.flush(Duration.ofSeconds(2));

                    template.publish("it.manual.ev", new OrderPayload("ok", 1));
                    template.publish("it.manual.ev", new OrderPayload("nak-delay", 2));
                    template.publish("it.manual.ev", new OrderPayload("term", 3));
                    template.publish("it.manual.ev", new OrderPayload("forgot-once", 4));
                    template.publish("it.manual.ev", new OrderPayload("throw-after-ack", 5));
                    // 原始非法 JSON：反序列化失败应自动 TERM 并触发真实 MSG_TERMINATED Advisory
                    js.publish("it.manual.ev", "{bad-json".getBytes(StandardCharsets.UTF_8));

                    assertThat(bean.manualAllObserved.await(8, TimeUnit.SECONDS)).isTrue();
                    assertThat(termAdvisoryLatch.await(8, TimeUnit.SECONDS)).isTrue();
                    assertThat(terminatedAdvisories).hasSizeGreaterThanOrEqualTo(2);
                    assertThat(bean.duplicateAckException.get()).isInstanceOf(IllegalStateException.class);
                    assertThat(bean.nakDelayGapMillis.get()).isGreaterThanOrEqualTo(200L);
                    // forgot-once 首次未 ACK 绝不会被 Starter 自动 ACK，应在 ackWait=1s 后重投并在第 2 次确认
                    assertThat(bean.forgotAttempts.get()).isGreaterThanOrEqualTo(2);
                    // throw-after-ack 已 ack 后抛异常绝不会重复确认或重投
                    assertThat(bean.postAckAttempts.get()).isEqualTo(1);
                });
    }

    @Test
    void redeliveryExhaustionNonRetryableAdvisoryAndInfiniteMaxDeliver() throws Exception {
        RetryBean bean = new RetryBean();

        contextRunner
                .withPropertyValues(
                        "nats.servers=" + jsUrl(),
                        "spring.application.name=it-js-retry",
                        "nats.jetstream.stream-provisioning=create_if_absent",
                        "nats.jetstream.consumer.retry.initial-delay=100ms",
                        "nats.jetstream.consumer.retry.multiplier=2.0",
                        "nats.jetstream.consumer.retry.max-delay=250ms")
                .withBean("retryHandlers", RetryBean.class, () -> bean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    Connection conn = context.getBean(Connection.class);
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);

                    CountDownLatch maxDeliverAdvLatch = new CountDownLatch(1);
                    CountDownLatch termAdvLatch = new CountDownLatch(1);
                    Dispatcher disp = conn.createDispatcher(msg -> {
                        if (msg.getSubject().contains("MAX_DELIVERIES")) {
                            maxDeliverAdvLatch.countDown();
                        } else if (msg.getSubject().contains("MSG_TERMINATED")) {
                            termAdvLatch.countDown();
                        }
                    });
                    disp.subscribe("$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.IT_RETRY_FINITE.d_retry_finite");
                    disp.subscribe("$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.IT_RETRY_FINITE.d_retry_finite");
                    conn.flush(Duration.ofSeconds(2));

                    template.publish("it.retry.finite", new OrderPayload("exhaust", 1));
                    template.publish("it.retry.finite", new OrderPayload("non-retryable", 2));
                    template.publish("it.retry.infinite", new OrderPayload("eventually-ok", 3));

                    assertThat(maxDeliverAdvLatch.await(8, TimeUnit.SECONDS)).isTrue();
                    assertThat(termAdvLatch.await(8, TimeUnit.SECONDS)).isTrue();
                    assertThat(bean.exhaustAttempts.get()).isEqualTo(3);
                    assertThat(bean.nonRetryableAttempts.get()).isEqualTo(1);

                    // maxDeliver=-1 超过 5 次失败后仍持续重投并最终成功
                    assertThat(bean.infiniteSucceeded.await(8, TimeUnit.SECONDS)).isTrue();
                    assertThat(bean.infiniteAttempts.get()).isEqualTo(6);
                });
    }

    @Test
    void autoInProgressRenewsNormalAndBackOffAndRevokesOnMaxDuration() throws Exception {
        RenewBean bean = new RenewBean();

        // 预先创建带 BackOff 阶梯的 Consumer，核验真实 NATS 2.12 下 BackOff + inProgress() 续期行为
        try (Connection setupConn = io.nats.client.Nats.connect(jsUrl())) {
            JetStreamManagement jsm = setupConn.jetStreamManagement();
            jsm.addStream(StreamConfiguration.builder()
                    .name("IT_RENEW_BACKOFF")
                    .subjects("it.renew.backoff")
                    .build());
            jsm.createConsumer("IT_RENEW_BACKOFF", ConsumerConfiguration.builder()
                    .durable("d_renew_backoff")
                    .ackPolicy(AckPolicy.Explicit)
                    .filterSubject("it.renew.backoff")
                    .ackWait(Duration.ofSeconds(1))
                    .backoff(Duration.ofMillis(1200), Duration.ofSeconds(3))
                    .maxDeliver(3)
                    .build());
        }

        contextRunner
                .withPropertyValues(
                        "nats.servers=" + jsUrl(),
                        "spring.application.name=it-js-renew",
                        "nats.jetstream.stream-provisioning=create_if_absent",
                        "nats.jetstream.consumer.auto-in-progress.enabled=true",
                        "nats.jetstream.consumer.auto-in-progress.max-duration=1500ms")
                .withBean("renewHandlers", RenewBean.class, () -> bean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);

                    // 1) 普通 ackWait=1s，任务执行 1.2s（小于 maxDuration=1.5s），依赖 inProgress() 保持 deliveredCount=1 且无重投
                    template.publish("it.renew.normal", new OrderPayload("keep-alive", 1));
                    assertThat(bean.normalDone.await(6, TimeUnit.SECONDS)).isTrue();
                    assertThat(bean.normalDeliveredCount.get()).isEqualTo(1L);
                    awaitCondition(4000, () -> jsm.getConsumerInfo("IT_RENEW_NORMAL", "d_renew_normal")
                            .getNumAckPending() == 0);
                    assertThat(bean.normalInvocations.get()).isEqualTo(1);

                    // 2) BackOff 列表（首次 1.2s, ackWait=1s），任务执行 1.35s（小于 maxDuration=1.5s），验证真实 NATS 2.12 续期且无重投
                    template.publish("it.renew.backoff", new OrderPayload("backoff-keep-alive", 2));
                    assertThat(bean.backoffDone.await(6, TimeUnit.SECONDS)).isTrue();
                    assertThat(bean.backoffDeliveredCount.get()).isEqualTo(1L);
                    awaitCondition(4000, () -> jsm.getConsumerInfo("IT_RENEW_BACKOFF", "d_renew_backoff")
                            .getNumAckPending() == 0);
                    assertThat(bean.backoffInvocations.get()).isEqualTo(1);

                    // 3) 超出 maxDuration=1.5s：首次投递撤销确认资格且迟到完成不 ACK；第 2 次投递快速成功并 ACK
                    template.publish("it.renew.expire", new OrderPayload("exceed-max", 3));
                    assertThat(bean.expireSecondDone.await(10, TimeUnit.SECONDS)).isTrue();
                    assertThat(bean.expireDeliveredCounts).containsExactly(1L, 2L);
                    awaitCondition(4000, () -> jsm.getConsumerInfo("IT_RENEW_EXPIRE", "d_renew_expire")
                            .getNumAckPending() == 0);
                });

        // 4) 本地缓冲续期：concurrency=1, prefetch=2, ackWait=1s，第 1 条执行 1.2s 期间第 2 条滞留 pendingQueue，依赖入队续期保持不重投
        BufferedRenewBean bufferedBean = new BufferedRenewBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + jsUrl(),
                        "spring.application.name=it-js-renew-buffered",
                        "nats.jetstream.stream-provisioning=create_if_absent",
                        "nats.jetstream.consumer.auto-in-progress.enabled=true",
                        "nats.jetstream.consumer.auto-in-progress.max-duration=5s")
                .withBean("bufferedRenewBean", BufferedRenewBean.class, () -> bufferedBean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);

                    template.publish("it.renew.buffered", new OrderPayload("b1", 1));
                    template.publish("it.renew.buffered", new OrderPayload("b2", 2));
                    assertThat(bufferedBean.allDone.await(8, TimeUnit.SECONDS)).isTrue();
                    awaitCondition(4000, () -> jsm.getConsumerInfo("IT_RENEW_BUFFERED", "d_renew_buffered")
                            .getNumAckPending() == 0);
                    assertThat(bufferedBean.deliveredCounts).containsExactly(1L, 1L);
                    assertThat(bufferedBean.invocations.get()).isEqualTo(2);
                });
    }

    @Test
    void gracefulShutdownFinishesInFlightNaksNonLastRunsLastOrDropsOnExpiryAndRevokesExpiredInFlight(
            CapturedOutput output) throws Exception {
        // 场景 A：宽限期内在途完成 + 非最后缓冲立即 NAK（被另一消费者秒级接管）
        ShutdownGraceBean graceBean = new ShutdownGraceBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + jsUrl(),
                        "spring.application.name=it-js-shutdown-a",
                        "nats.jetstream.stream-provisioning=create_if_absent",
                        "nats.shutdown.listener-stop-timeout=4s")
                .withBean("shutdownGraceBean", ShutdownGraceBean.class, () -> graceBean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);
                    JetStream js = context.getBean(JetStream.class);
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                    NatsListenerEndpointRegistry registry = context.getBean(NatsListenerEndpointRegistry.class);

                    // 发布 2 条：第 1 条在途，第 2 条剩余投递非最后（maxDeliver=2，停机时应立即主动 NAK）
                    template.publish("it.sd.grace", new OrderPayload("in-flight", 1));
                    template.publish("it.sd.grace", new OrderPayload("buffered-retryable", 2));
                    assertThat(graceBean.firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
                    awaitCondition(4000, () -> jsm.getConsumerInfo("IT_SD_GRACE", "d_sd_grace")
                            .getNumAckPending() >= 2);

                    CompletableFuture<Void> stopFuture = CompletableFuture.runAsync(registry::stopAll);

                    // 第 2 条应被立即 NAK，另一 FetchConsumer 无需等待 ackWait=30s 即可立刻取到
                    ConsumerContext probeCtx = js.getConsumerContext("IT_SD_GRACE", "d_sd_grace");
                    try (FetchConsumer fetch = probeCtx.fetch(
                            FetchConsumeOptions.builder().maxMessages(1).expiresIn(3000).build())) {
                        Message taken = fetch.nextMessage();
                        assertThat(taken).isNotNull();
                        assertThat(new String(taken.getData(), StandardCharsets.UTF_8))
                                .contains("buffered-retryable");
                        taken.ack();
                    }

                    graceBean.firstGate.complete(null);
                    stopFuture.get(5, TimeUnit.SECONDS);
                    assertThat(graceBean.firstFinished).isTrue();
                    awaitCondition(4000, () -> jsm.getConsumerInfo("IT_SD_GRACE", "d_sd_grace")
                            .getNumAckPending() == 0);
                });

        // 场景 A2：宽限期内缓冲的最后一次投递消息（maxDeliver=1）严禁主动 NAK，须在宽限期内完成并 ACK
        ShutdownLastGraceBean lastGraceBean = new ShutdownLastGraceBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + jsUrl(),
                        "spring.application.name=it-js-shutdown-a2",
                        "nats.jetstream.stream-provisioning=create_if_absent",
                        "nats.shutdown.listener-stop-timeout=4s")
                .withBean("shutdownLastGraceBean", ShutdownLastGraceBean.class, () -> lastGraceBean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);
                    JetStream js = context.getBean(JetStream.class);
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                    Connection conn = context.getBean(Connection.class);
                    NatsListenerEndpointRegistry registry = context.getBean(NatsListenerEndpointRegistry.class);

                    // 订阅 MAX_DELIVERIES Advisory：若最后投递被误 NAK，maxDeliver=1 会立刻触发 Advisory
                    io.nats.client.Subscription advisorySub = conn.subscribe(
                            "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.IT_SD_LASTGRACE.d_sd_lastgrace");
                    conn.flush(Duration.ofSeconds(2));

                    template.publish("it.sd.lastgrace", new OrderPayload("in-flight", 1));
                    template.publish("it.sd.lastgrace", new OrderPayload("buffered-last", 2));
                    assertThat(lastGraceBean.firstStarted.await(5, TimeUnit.SECONDS)).isTrue();
                    awaitCondition(4000, () -> jsm.getConsumerInfo("IT_SD_LASTGRACE", "d_sd_lastgrace")
                            .getNumAckPending() >= 2);

                    CompletableFuture<Void> stopFuture = CompletableFuture.runAsync(registry::stopAll);

                    // 确定性等待第 2 条最后投递消息已真实转入 shutdownLastDeliveryQueue，消除 sleep 竞态
                    String listenerId = registry.getListenerIds().iterator().next();
                    JetStreamListenerContainer lastGraceContainer = (JetStreamListenerContainer)
                            org.springframework.test.util.ReflectionTestUtils.invokeMethod(
                                    registry, "requireContainer", listenerId);
                    awaitCondition(3000, () -> !registry.isRunning(listenerId)
                            && lastGraceContainer != null
                            && lastGraceContainer.getShutdownLastDeliveryQueueSize() == 1);
                    assertThat(stopFuture).isNotDone();

                    // 放行宽限期内第 1 条消息，验证第 2 条最后投递在宽限期内完成且未触发 MAX_DELIVERIES Advisory
                    lastGraceBean.firstGate.complete(null);
                    stopFuture.get(5, TimeUnit.SECONDS);
                    assertThat(lastGraceBean.firstFinished).isTrue();
                    assertThat(lastGraceBean.lastFinished).isTrue();
                    awaitCondition(4000, () -> {
                        var info = jsm.getConsumerInfo("IT_SD_LASTGRACE", "d_sd_lastgrace");
                        return info.getNumAckPending() == 0 && info.getAckFloor().getStreamSequence() == 2;
                    });
                    assertThat(advisorySub.nextMessage(Duration.ofMillis(500))).isNull();
                    advisorySub.unsubscribe();
                });

        // 场景 B：宽限期耗尽 -> 未启动最后投递放弃且不 ACK/NAK（打印结构化 ERROR），在途超时撤销不 ACK
        ShutdownExpireBean expireBean = new ShutdownExpireBean();
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + jsUrl(),
                        "spring.application.name=it-js-shutdown-b",
                        "nats.jetstream.stream-provisioning=create_if_absent",
                        "nats.shutdown.listener-stop-timeout=400ms")
                .withBean("shutdownExpireBean", ShutdownExpireBean.class, () -> expireBean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                    NatsListenerEndpointRegistry registry = context.getBean(NatsListenerEndpointRegistry.class);

                    template.publish("it.sd.expire", new OrderPayload("hang", 1));
                    template.publish("it.sd.expire", new OrderPayload("last-drop", 2));
                    assertThat(expireBean.hangStarted.await(5, TimeUnit.SECONDS)).isTrue();
                    awaitCondition(4000, () -> jsm.getConsumerInfo("IT_SD_EXPIRE", "d_sd_expire")
                            .getNumAckPending() == 2);

                    registry.stopAll();
                    // 迟到完成也不得 ACK
                    expireBean.hangGate.complete(null);
                    Thread.sleep(200);

                    assertThat(output.getAll()).contains("WITHOUT ack/nak");
                    ConsumerInfo after = jsm.getConsumerInfo("IT_SD_EXPIRE", "d_sd_expire");
                    assertThat(after.getNumAckPending()).isEqualTo(2);
                });
    }

    @Test
    void rebindsDeletedConsumerAndRecoversAcrossRealTcpDisconnectReconnect() throws Exception {
        RecoveryBean bean = new RecoveryBean();
        try (LocalTcpProxy proxy = new LocalTcpProxy(
                JS_CONTAINER.getHost(), JS_CONTAINER.getMappedPort(4222))) {
            proxy.start();

            contextRunner
                    .withPropertyValues(
                            "nats.servers=nats://127.0.0.1:" + proxy.localPort(),
                            "nats.reconnect-wait=200ms",
                            "nats.max-reconnects=-1",
                            "spring.application.name=it-js-recovery",
                            "nats.jetstream.stream-provisioning=create_if_absent")
                    .withBean("recoveryBean", RecoveryBean.class, () -> bean)
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        Connection conn = context.getBean(Connection.class);
                        JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                        JetStreamTemplate template = context.getBean(JetStreamTemplate.class);

                        template.publish("it.recovery.ev", new OrderPayload("before", 1));
                        assertThat(bean.beforeDone.await(5, TimeUnit.SECONDS)).isTrue();

                        // 1) 删除服务端 Consumer：容器应自动检测 409/10014 并重建消费新消息
                        jsm.deleteConsumer("IT_RECOVERY", "d_recovery");
                        Thread.sleep(400);
                        template.publish("it.recovery.ev", new OrderPayload("after-delete", 2));
                        assertThat(bean.afterDeleteDone.await(8, TimeUnit.SECONDS)).isTrue();

                        // 2) 真实断开 TCP 代理迫使 DISCONNECTED -> RECONNECTING，再恢复代理验证重连续消费
                        proxy.pauseAndDropClients();
                        awaitCondition(5000, () -> conn.getStatus() != Connection.Status.CONNECTED);
                        proxy.resume();
                        awaitCondition(8000, () -> conn.getStatus() == Connection.Status.CONNECTED);

                        template.publish("it.recovery.ev", new OrderPayload("after-reconnect", 3));
                        assertThat(bean.afterReconnectDone.await(8, TimeUnit.SECONDS)).isTrue();
                    });
        }
    }

    private static void awaitCondition(long timeoutMs, ThrowingBooleanSupplier condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        Throwable lastError = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                if (condition.getAsBoolean()) {
                    return;
                }
            } catch (Throwable ex) {
                lastError = ex;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Condition not met within " + timeoutMs + "ms", lastError);
    }

    @FunctionalInterface
    private interface ThrowingBooleanSupplier {
        boolean getAsBoolean() throws Exception;
    }

    // ---- Test Listener Beans ----

    static class SyncAndAsyncBean {
        final CountDownLatch syncDone = new CountDownLatch(1);
        volatile String syncSubject;
        volatile String syncTrace;
        volatile Headers syncHeaders;
        volatile NatsJetStreamMetaData syncMeta;
        volatile OrderPayload syncPayload;

        final AtomicInteger asyncActive = new AtomicInteger();
        final AtomicInteger maxAsyncActive = new AtomicInteger();
        final CountDownLatch twoAsyncStarted = new CountDownLatch(2);
        final CountDownLatch allAsyncDone = new CountDownLatch(5);
        final CompletableFuture<Void> asyncGate = new CompletableFuture<>();

        @JetStreamListener(subject = "it.auto.sync.v1", stream = "IT_AUTO_SYNC", durable = "d_auto_sync")
        public void onSync(
                @NatsSubject String subject,
                @NatsHeader("X-Trace-Id") String traceId,
                Headers headers,
                NatsJetStreamMetaData meta,
                OrderPayload payload) {
            this.syncSubject = subject;
            this.syncTrace = traceId;
            this.syncHeaders = headers;
            this.syncMeta = meta;
            this.syncPayload = payload;
            this.syncDone.countDown();
        }

        @JetStreamListener(
                subject = "it.auto.async.v1",
                stream = "IT_AUTO_ASYNC",
                durable = "d_auto_async",
                concurrency = "2",
                prefetch = "3")
        public CompletableFuture<Void> onAsync(OrderPayload payload) {
            int now = asyncActive.incrementAndGet();
            maxAsyncActive.accumulateAndGet(now, Math::max);
            twoAsyncStarted.countDown();
            return asyncGate.thenRun(() -> {
                asyncActive.decrementAndGet();
                allAsyncDone.countDown();
            });
        }
    }

    static class ManualBean {
        final CountDownLatch manualAllObserved = new CountDownLatch(5);
        final AtomicReference<Throwable> duplicateAckException = new AtomicReference<>();
        final AtomicLong firstNakAt = new AtomicLong();
        final AtomicLong nakDelayGapMillis = new AtomicLong();
        final AtomicInteger forgotAttempts = new AtomicInteger();
        final AtomicInteger postAckAttempts = new AtomicInteger();

        @JetStreamListener(
                subject = "it.manual.ev",
                stream = "IT_MANUAL",
                durable = "d_manual",
                ackMode = AckMode.MANUAL,
                ackWait = "1s",
                maxDeliver = "5")
        public void onManual(OrderPayload payload, JetStreamAcknowledgment ack, NatsJetStreamMetaData meta) {
            switch (payload.orderId()) {
                case "ok" -> {
                    ack.ack();
                    try {
                        ack.ack();
                    } catch (Throwable ex) {
                        duplicateAckException.set(ex);
                    }
                    manualAllObserved.countDown();
                }
                case "nak-delay" -> {
                    if (meta.deliveredCount() == 1L) {
                        firstNakAt.set(System.currentTimeMillis());
                        ack.nakWithDelay(Duration.ofMillis(350));
                    } else {
                        nakDelayGapMillis.set(System.currentTimeMillis() - firstNakAt.get());
                        ack.ack();
                        manualAllObserved.countDown();
                    }
                }
                case "term" -> {
                    ack.term();
                    manualAllObserved.countDown();
                }
                case "forgot-once" -> {
                    int attempt = forgotAttempts.incrementAndGet();
                    if (attempt >= 2) {
                        ack.ack();
                        manualAllObserved.countDown();
                    }
                    // 首次故意不确认，验证 Starter 不自动 ACK
                }
                case "throw-after-ack" -> {
                    postAckAttempts.incrementAndGet();
                    ack.ack();
                    manualAllObserved.countDown();
                    throw new IllegalStateException("post-ack error");
                }
                default -> ack.ack();
            }
        }
    }

    static class RetryBean {
        final AtomicInteger exhaustAttempts = new AtomicInteger();
        final AtomicInteger nonRetryableAttempts = new AtomicInteger();
        final AtomicInteger infiniteAttempts = new AtomicInteger();
        final CountDownLatch infiniteSucceeded = new CountDownLatch(1);

        @JetStreamListener(
                subject = "it.retry.finite",
                stream = "IT_RETRY_FINITE",
                durable = "d_retry_finite",
                ackWait = "5s",
                maxDeliver = "3")
        public void onFinite(OrderPayload payload) {
            if ("non-retryable".equals(payload.orderId())) {
                nonRetryableAttempts.incrementAndGet();
                throw new NatsNonRetryableException("poison");
            }
            exhaustAttempts.incrementAndGet();
            throw new IllegalStateException("always fail");
        }

        @JetStreamListener(
                subject = "it.retry.infinite",
                stream = "IT_RETRY_INFINITE",
                durable = "d_retry_infinite",
                ackWait = "5s",
                maxDeliver = "-1")
        public void onInfinite(OrderPayload payload) {
            int attempt = infiniteAttempts.incrementAndGet();
            if (attempt < 6) {
                throw new IllegalStateException("retry #" + attempt);
            }
            infiniteSucceeded.countDown();
        }
    }

    static class RenewBean {
        final CountDownLatch normalDone = new CountDownLatch(1);
        final AtomicLong normalDeliveredCount = new AtomicLong();
        final AtomicInteger normalInvocations = new AtomicInteger();

        final CountDownLatch backoffDone = new CountDownLatch(1);
        final AtomicLong backoffDeliveredCount = new AtomicLong();
        final AtomicInteger backoffInvocations = new AtomicInteger();

        final CountDownLatch expireSecondDone = new CountDownLatch(1);
        final List<Long> expireDeliveredCounts = new CopyOnWriteArrayList<>();

        @JetStreamListener(
                subject = "it.renew.normal",
                stream = "IT_RENEW_NORMAL",
                durable = "d_renew_normal",
                ackWait = "1s",
                maxDeliver = "3")
        public void onNormal(OrderPayload payload, NatsJetStreamMetaData meta) throws InterruptedException {
            normalInvocations.incrementAndGet();
            normalDeliveredCount.set(meta.deliveredCount());
            Thread.sleep(1200);
            normalDone.countDown();
        }

        @JetStreamListener(
                subject = "it.renew.backoff",
                stream = "IT_RENEW_BACKOFF",
                durable = "d_renew_backoff")
        public void onBackoff(OrderPayload payload, NatsJetStreamMetaData meta) throws InterruptedException {
            backoffInvocations.incrementAndGet();
            backoffDeliveredCount.set(meta.deliveredCount());
            Thread.sleep(1350);
            backoffDone.countDown();
        }

        @JetStreamListener(
                subject = "it.renew.expire",
                stream = "IT_RENEW_EXPIRE",
                durable = "d_renew_expire",
                ackWait = "1s",
                maxDeliver = "3")
        public CompletableFuture<Void> onExpire(OrderPayload payload, NatsJetStreamMetaData meta) {
            long count = meta.deliveredCount();
            expireDeliveredCounts.add(count);
            if (count == 1L) {
                // 模拟超过 maxDuration=1.5s 后仍迟到完成的异步任务（不应覆盖重投消息）
                return CompletableFuture.runAsync(() -> {
                    try {
                        Thread.sleep(2800);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            expireSecondDone.countDown();
            return CompletableFuture.completedFuture(null);
        }
    }

    static class BufferedRenewBean {
        final CountDownLatch allDone = new CountDownLatch(2);
        final List<Long> deliveredCounts = new CopyOnWriteArrayList<>();
        final AtomicInteger invocations = new AtomicInteger();

        @JetStreamListener(
                subject = "it.renew.buffered",
                stream = "IT_RENEW_BUFFERED",
                durable = "d_renew_buffered",
                concurrency = "1",
                prefetch = "2",
                ackWait = "1s",
                maxDeliver = "3")
        public void onBuffered(OrderPayload payload, NatsJetStreamMetaData meta) throws InterruptedException {
            invocations.incrementAndGet();
            deliveredCounts.add(meta.deliveredCount());
            if ("b1".equals(payload.orderId())) {
                Thread.sleep(1200);
            }
            allDone.countDown();
        }
    }

    static class ShutdownGraceBean {
        final CountDownLatch firstStarted = new CountDownLatch(1);
        final CompletableFuture<Void> firstGate = new CompletableFuture<>();
        final AtomicBoolean firstFinished = new AtomicBoolean(false);

        @JetStreamListener(
                subject = "it.sd.grace",
                stream = "IT_SD_GRACE",
                durable = "d_sd_grace",
                concurrency = "1",
                prefetch = "2",
                ackWait = "30s",
                maxDeliver = "2")
        public CompletableFuture<Void> onGrace(OrderPayload payload) {
            if ("in-flight".equals(payload.orderId())) {
                firstStarted.countDown();
                return firstGate.thenRun(() -> firstFinished.set(true));
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    static class ShutdownLastGraceBean {
        final CountDownLatch firstStarted = new CountDownLatch(1);
        final CompletableFuture<Void> firstGate = new CompletableFuture<>();
        final AtomicBoolean firstFinished = new AtomicBoolean(false);
        final AtomicBoolean lastFinished = new AtomicBoolean(false);

        @JetStreamListener(
                subject = "it.sd.lastgrace",
                stream = "IT_SD_LASTGRACE",
                durable = "d_sd_lastgrace",
                concurrency = "1",
                prefetch = "2",
                ackWait = "30s",
                maxDeliver = "1")
        public CompletableFuture<Void> onLastGrace(OrderPayload payload) {
            if ("in-flight".equals(payload.orderId())) {
                firstStarted.countDown();
                return firstGate.thenRun(() -> firstFinished.set(true));
            }
            lastFinished.set(true);
            return CompletableFuture.completedFuture(null);
        }
    }

    static class ShutdownExpireBean {
        final CountDownLatch hangStarted = new CountDownLatch(1);
        final CompletableFuture<Void> hangGate = new CompletableFuture<>();

        @JetStreamListener(
                subject = "it.sd.expire",
                stream = "IT_SD_EXPIRE",
                durable = "d_sd_expire",
                concurrency = "1",
                prefetch = "2",
                ackWait = "30s",
                maxDeliver = "1")
        public CompletableFuture<Void> onExpire(OrderPayload payload) {
            hangStarted.countDown();
            return hangGate;
        }
    }

    static class RecoveryBean {
        final CountDownLatch beforeDone = new CountDownLatch(1);
        final CountDownLatch afterDeleteDone = new CountDownLatch(1);
        final CountDownLatch afterReconnectDone = new CountDownLatch(1);

        @JetStreamListener(
                subject = "it.recovery.ev",
                stream = "IT_RECOVERY",
                durable = "d_recovery",
                ackWait = "5s",
                maxDeliver = "5")
        public void onRecovery(OrderPayload payload) {
            switch (payload.orderId()) {
                case "before" -> beforeDone.countDown();
                case "after-delete" -> afterDeleteDone.countDown();
                case "after-reconnect" -> afterReconnectDone.countDown();
                default -> {
                }
            }
        }
    }

    /**
     * 轻量级本地 TCP 代理（无 synchronized，使用 ReentrantLock），用于在集成测试中精确制造真实断线与重连。
     */
    private static final class LocalTcpProxy implements AutoCloseable {
        private final String targetHost;
        private final int targetPort;
        private final AtomicBoolean accepting = new AtomicBoolean(true);
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final ReentrantLock socketsLock = new ReentrantLock();
        private final Set<Socket> activeSockets = ConcurrentHashMap.newKeySet();
        private ServerSocket serverSocket;
        private Thread acceptThread;

        private LocalTcpProxy(String targetHost, int targetPort) {
            this.targetHost = targetHost;
            this.targetPort = targetPort;
        }

        void start() throws IOException {
            this.serverSocket = new ServerSocket();
            this.serverSocket.setReuseAddress(true);
            this.serverSocket.bind(new InetSocketAddress("127.0.0.1", 0));
            this.acceptThread = Thread.ofVirtual().name("tcp-proxy-accept").start(this::acceptLoop);
        }

        int localPort() {
            return serverSocket.getLocalPort();
        }

        void pauseAndDropClients() {
            accepting.set(false);
            List<Socket> toClose;
            socketsLock.lock();
            try {
                toClose = new ArrayList<>(activeSockets);
                activeSockets.clear();
            } finally {
                socketsLock.unlock();
            }
            for (Socket s : toClose) {
                closeQuietly(s);
            }
        }

        void resume() {
            accepting.set(true);
        }

        private void acceptLoop() {
            while (!closed.get()) {
                try {
                    Socket client = serverSocket.accept();
                    if (!accepting.get()) {
                        closeQuietly(client);
                        continue;
                    }
                    Socket upstream = new Socket(targetHost, targetPort);
                    socketsLock.lock();
                    try {
                        if (!accepting.get() || closed.get()) {
                            closeQuietly(client);
                            closeQuietly(upstream);
                            continue;
                        }
                        activeSockets.add(client);
                        activeSockets.add(upstream);
                    } finally {
                        socketsLock.unlock();
                    }
                    Thread.ofVirtual().start(() -> pipe(client, upstream));
                    Thread.ofVirtual().start(() -> pipe(upstream, client));
                } catch (IOException ex) {
                    if (closed.get()) {
                        return;
                    }
                }
            }
        }

        private void pipe(Socket inSocket, Socket outSocket) {
            byte[] buf = new byte[8192];
            try (InputStream in = inSocket.getInputStream(); OutputStream out = outSocket.getOutputStream()) {
                int read;
                while ((read = in.read(buf)) != -1) {
                    out.write(buf, 0, read);
                    out.flush();
                }
            } catch (IOException ignored) {
                // 断连演练时预期触发 IOException
            } finally {
                socketsLock.lock();
                try {
                    activeSockets.remove(inSocket);
                    activeSockets.remove(outSocket);
                } finally {
                    socketsLock.unlock();
                }
                closeQuietly(inSocket);
                closeQuietly(outSocket);
            }
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                pauseAndDropClients();
                try {
                    if (serverSocket != null) {
                        serverSocket.close();
                    }
                } catch (IOException ignored) {
                }
                if (acceptThread != null) {
                    acceptThread.interrupt();
                }
            }
        }

        private static void closeQuietly(Socket socket) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }
}
