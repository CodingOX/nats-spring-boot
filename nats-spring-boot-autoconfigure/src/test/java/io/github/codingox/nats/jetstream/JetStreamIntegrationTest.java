// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.autoconfigure.JetStreamAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsAutoConfiguration;
import io.github.codingox.nats.autoconfigure.NatsCodecAutoConfiguration;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.JetStreamException;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.JetStreamSubscription;
import io.nats.client.Message;
import io.nats.client.PullSubscribeOptions;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.PublishAck;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import io.nats.client.impl.Headers;
import io.nats.client.support.NatsJetStreamConstants;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.Order;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 面向真实 NATS Server（纯 Core 与 JetStream 双容器）的端到端集成测试。
 */
@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
class JetStreamIntegrationTest {

    @Container
    static final GenericContainer<?> CORE_CONTAINER = new GenericContainer<>(
            System.getProperty("nats.test.image", "nats:2.12-alpine"))
            .withExposedPorts(4222)
            .waitingFor(Wait.forListeningPort());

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

    record OrderEvent(String orderId, int amount, Instant createdAt) {
    }

    @Test
    void coreOnlyServerStartsCleanlyWithoutAccessingJetStreamApis() {
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + url(CORE_CONTAINER),
                        "spring.application.name=core-only-it")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(Connection.class);
                    ConfigurableListableBeanFactory bf = context.getBeanFactory();
                    // JetStream 相关懒加载 Bean 不应被实例化，也不应触发服务端 JS API 调用
                    assertThat(bf.containsSingleton("jetStream")).isFalse();
                    assertThat(bf.containsSingleton("jetStreamManagement")).isFalse();
                    assertThat(bf.containsSingleton("jetStreamTemplate")).isFalse();
                    assertThat(bf.containsSingleton("jetStreamStreamResolver")).isFalse();
                    assertThat(bf.containsSingleton("jetStreamResourceManager")).isFalse();
                    // 确认 Core 连接可正常工作
                    context.getBean(Connection.class).flush(Duration.ofSeconds(2));
                });
    }

    @Test
    void publishSyncAndAsyncWithCodecHeadersIsolationAndMessageIdDeduplication() {
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + url(JS_CONTAINER),
                        "spring.application.name=js-publish-it")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);
                    JetStream js = context.getBean(JetStream.class);
                    NatsMessageCodec codec = context.getBean(NatsMessageCodec.class);

                    jsm.addStream(StreamConfiguration.builder()
                            .name("IT_ORDERS_PUB")
                            .subjects("it.pub.order.*")
                            .duplicateWindow(Duration.ofMinutes(2))
                            .build());

                    OrderEvent syncEvent = new OrderEvent("ORD-1", 100, Instant.parse("2026-12-31T08:00:00Z"));
                    Headers customHeaders = new Headers().add("X-Trace", "trace-1");

                    PublishAck syncAck = template.publish("it.pub.order.created", syncEvent, customHeaders, null);
                    assertThat(syncAck.getStream()).isEqualTo("IT_ORDERS_PUB");
                    assertThat(syncAck.isDuplicate()).isFalse();
                    // 调用方传入的 Headers 不应被修改或污染
                    assertThat(customHeaders.get("X-Trace")).containsExactly("trace-1");
                    assertThat(customHeaders.containsKey(NatsJetStreamConstants.MSG_ID_HDR)).isFalse();

                    // 相同 messageId 同步+异步重复发布，应命中服务端去重
                    PublishAck first = template.publish("it.pub.order.dedup", syncEvent, "dedup-msg-1");
                    PublishAck second = template.publishAsync("it.pub.order.dedup", syncEvent, "dedup-msg-1").join();
                    assertThat(first.isDuplicate()).isFalse();
                    assertThat(second.isDuplicate()).isTrue();

                    StreamInfo info = jsm.getStreamInfo("IT_ORDERS_PUB");
                    assertThat(info.getStreamState().getMsgCount()).isEqualTo(2);

                    // 验证真实消息内容可正确解码
                    JetStreamSubscription sub = js.subscribe("it.pub.order.created",
                            PullSubscribeOptions.builder().stream("IT_ORDERS_PUB").durable("pub-verify").build());
                    List<Message> messages = sub.fetch(1, Duration.ofSeconds(2));
                    assertThat(messages).hasSize(1);
                    Message msg = messages.get(0);
                    OrderEvent decoded = (OrderEvent) codec.decode(
                            msg.getData(), ResolvableType.forClass(OrderEvent.class));
                    assertThat(decoded).isEqualTo(syncEvent);
                    assertThat(msg.getHeaders().getFirst("X-Trace")).isEqualTo("trace-1");
                    msg.ackSync(Duration.ofSeconds(2));

                    // 真实 jnats 异步发布到无匹配 Stream 的 Subject：应抛 JetStreamException 且 cause 直接为 IOException 或 JetStreamApiException
                    assertThatThrownBy(() -> template.publishAsync("it.unmatched.subject", "lost").join())
                            .isInstanceOf(CompletionException.class)
                            .hasCauseInstanceOf(JetStreamException.class)
                            .cause()
                            .satisfies(ex -> assertThat(ex.getCause())
                                    .isInstanceOfAny(IOException.class, JetStreamApiException.class));
                });
    }

    @Test
    void consumerCreateWithOrderedCustomizersAndReusePreservesCursor() {
        OrderedCustomizersConfig.reset();

        contextRunner
                .withPropertyValues(
                        "nats.servers=" + url(JS_CONTAINER),
                        "spring.application.name=js-bind-it",
                        "nats.jetstream.stream-provisioning=BIND_ONLY",
                        "nats.jetstream.consumer-provisioning=CREATE_IF_ABSENT")
                .withUserConfiguration(OrderedCustomizersConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                    JetStream js = context.getBean(JetStream.class);
                    JetStreamTemplate template = context.getBean(JetStreamTemplate.class);
                    JetStreamResourceManager manager = context.getBean(JetStreamResourceManager.class);

                    jsm.addStream(StreamConfiguration.builder()
                            .name("IT_ORDERS_BIND")
                            .subjects("it.bind.order.>")
                            .build());

                    template.publish("it.bind.order.created", "msg-1");
                    template.publish("it.bind.order.created", "msg-2");

                    JetStreamResourceSpec spec = new JetStreamResourceSpec(
                            "orderListener", "it.bind.order.created", "IT_ORDERS_BIND",
                            "it-bind-durable", Duration.ofSeconds(20), 4, StartPolicy.ALL);

                    // 首次绑定：新建 Consumer 并按 @Order 执行 Customizer
                    JetStreamBinding first = manager.bind(spec);
                    assertThat(first.consumerCreated()).isTrue();
                    assertThat(OrderedCustomizersConfig.CALL_ORDER).containsExactly("first", "second");
                    assertThat(OrderedCustomizersConfig.INVOKE_COUNT.get()).isEqualTo(2);
                    assertThat(first.consumerInfo().getConsumerConfiguration().getDescription())
                            .isEqualTo("customized-by-order-2");
                    assertThat(first.consumerInfo().getConsumerConfiguration().getMaxAckPending()).isEqualTo(32);

                    // 拉取并 ACK 第一条消息以推进服务端游标
                    JetStreamSubscription sub = js.subscribe("it.bind.order.created",
                            PullSubscribeOptions.bind("IT_ORDERS_BIND", "it-bind-durable"));
                    List<Message> fetched = sub.fetch(1, Duration.ofSeconds(2));
                    assertThat(fetched).hasSize(1);
                    fetched.get(0).ackSync(Duration.ofSeconds(2));
                    long ackFloorBefore = jsm.getConsumerInfo("IT_ORDERS_BIND", "it-bind-durable")
                            .getAckFloor().getStreamSequence();
                    assertThat(ackFloorBefore).isGreaterThanOrEqualTo(1);

                    // 再次绑定：复用已有 Consumer，不调用 Customizer，不覆盖配置，不重置进度
                    JetStreamBinding second = manager.bind(spec);
                    assertThat(second.consumerCreated()).isFalse();
                    assertThat(OrderedCustomizersConfig.INVOKE_COUNT.get()).isEqualTo(2);
                    ConsumerInfo afterInfo = jsm.getConsumerInfo("IT_ORDERS_BIND", "it-bind-durable");
                    assertThat(afterInfo.getAckFloor().getStreamSequence()).isEqualTo(ackFloorBefore);
                    assertThat(afterInfo.getConsumerConfiguration().getDescription())
                            .isEqualTo("customized-by-order-2");
                });
    }

    @Test
    void consumerDriftAndSemanticIncompatibilityValidation(CapturedOutput output) {
        // 默认非严格模式（独立 Stream/Consumer）：显式参数漂移仅 WARN 并绑定服务端值；未显式声明不告警
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + url(JS_CONTAINER),
                        "spring.application.name=js-drift-it",
                        "nats.jetstream.strict-validation=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                    JetStreamResourceManager manager = context.getBean(JetStreamResourceManager.class);

                    jsm.addStream(StreamConfiguration.builder()
                            .name("IT_ORDERS_DRIFT_WARN")
                            .subjects("it.driftwarn.>")
                            .build());

                    jsm.createConsumer("IT_ORDERS_DRIFT_WARN", ConsumerConfiguration.builder()
                            .durable("drift-warn-pull")
                            .ackPolicy(AckPolicy.Explicit)
                            .filterSubject("it.driftwarn.created")
                            .ackWait(Duration.ofSeconds(15))
                            .maxDeliver(3)
                            .build());

                    // 未显式声明：无 WARN
                    manager.bind(new JetStreamResourceSpec(
                            "l1", "it.driftwarn.created", "IT_ORDERS_DRIFT_WARN", "drift-warn-pull", null, null, null));
                    assertThat(output.getOut()).doesNotContain("parameter drift");

                    // 显式参数漂移：WARN 并保留服务端值
                    JetStreamBinding drifted = manager.bind(new JetStreamResourceSpec(
                            "l1", "it.driftwarn.created", "IT_ORDERS_DRIFT_WARN", "drift-warn-pull",
                            Duration.ofSeconds(60), 9, null));
                    assertThat(drifted.consumerInfo().getConsumerConfiguration().getAckWait())
                            .isEqualTo(Duration.ofSeconds(15));
                    assertThat(drifted.consumerInfo().getConsumerConfiguration().getMaxDeliver()).isEqualTo(3);
                    assertThat(output.getOut()).contains("WARN").contains("ackWait").contains("maxDeliver");

                    // 语义不兼容：Push / AckPolicy.None / 不同 filterSubject 即使非严格模式也直接失败
                    jsm.createConsumer("IT_ORDERS_DRIFT_WARN", ConsumerConfiguration.builder()
                            .durable("drift-warn-push")
                            .deliverSubject("it.push.inbox")
                            .ackPolicy(AckPolicy.Explicit)
                            .filterSubject("it.driftwarn.created")
                            .build());
                    jsm.createConsumer("IT_ORDERS_DRIFT_WARN", ConsumerConfiguration.builder()
                            .durable("drift-warn-none-ack")
                            .ackPolicy(AckPolicy.None)
                            .filterSubject("it.driftwarn.created")
                            .build());

                    assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec(
                            "l2", "it.driftwarn.created", "IT_ORDERS_DRIFT_WARN", "drift-warn-push", null, null, null)))
                            .isInstanceOf(NatsConfigurationException.class);
                    assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec(
                            "l3", "it.driftwarn.created", "IT_ORDERS_DRIFT_WARN", "drift-warn-none-ack", null, null, null)))
                            .isInstanceOf(NatsConfigurationException.class);
                    assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec(
                            "l4", "it.driftwarn.other", "IT_ORDERS_DRIFT_WARN", "drift-warn-pull", null, null, null)))
                            .isInstanceOf(NatsConfigurationException.class);
                });

        // 严格模式（独立 Stream/Consumer，避免依赖上一个上下文状态）：显式参数漂移直接抛 NatsConfigurationException
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + url(JS_CONTAINER),
                        "spring.application.name=js-drift-strict-it",
                        "nats.jetstream.strict-validation=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                    JetStreamResourceManager manager = context.getBean(JetStreamResourceManager.class);

                    jsm.addStream(StreamConfiguration.builder()
                            .name("IT_ORDERS_DRIFT_STRICT")
                            .subjects("it.driftstrict.>")
                            .build());
                    jsm.createConsumer("IT_ORDERS_DRIFT_STRICT", ConsumerConfiguration.builder()
                            .durable("drift-strict-pull")
                            .ackPolicy(AckPolicy.Explicit)
                            .filterSubject("it.driftstrict.created")
                            .ackWait(Duration.ofSeconds(15))
                            .maxDeliver(3)
                            .build());

                    assertThatThrownBy(() -> manager.bind(new JetStreamResourceSpec(
                            "l1", "it.driftstrict.created", "IT_ORDERS_DRIFT_STRICT", "drift-strict-pull",
                            Duration.ofSeconds(60), 9, null)))
                            .isInstanceOf(NatsConfigurationException.class);
                });
    }

    @Test
    void createIfAbsentStreamWithStaticMappingCreatesAndBindsSuccessfully() {
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + url(JS_CONTAINER),
                        "spring.application.name=js-static-create-it",
                        "nats.jetstream.stream-provisioning=CREATE_IF_ABSENT",
                        "nats.jetstream.consumer-provisioning=CREATE_IF_ABSENT",
                        "nats.jetstream.streams[0].name=IT_STATIC_CREATED",
                        "nats.jetstream.streams[0].subjects[0]=it.static.>",
                        "nats.jetstream.streams[0].subjects[1]=it.staticaudit.*")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamResourceManager manager = context.getBean(JetStreamResourceManager.class);
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);

                    JetStreamBinding binding = manager.bind(new JetStreamResourceSpec(
                            "staticListener", "it.static.created", null,
                            "it-static-durable", null, null, null));

                    assertThat(binding.stream()).isEqualTo("IT_STATIC_CREATED");
                    assertThat(binding.streamCreated()).isTrue();
                    assertThat(binding.consumerCreated()).isTrue();
                    StreamInfo serverInfo = jsm.getStreamInfo("IT_STATIC_CREATED");
                    assertThat(serverInfo.getConfiguration().getSubjects())
                            .containsExactlyInAnyOrder("it.static.>", "it.staticaudit.*");
                });
    }

    @Test
    void streamResolverFindsUniqueStreamFromServerWithoutExplicitOrStaticMapping() {
        contextRunner
                .withPropertyValues(
                        "nats.servers=" + url(JS_CONTAINER),
                        "spring.application.name=js-resolve-it")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    JetStreamManagement jsm = context.getBean(JetStreamManagement.class);
                    JetStreamResourceManager manager = context.getBean(JetStreamResourceManager.class);

                    jsm.addStream(StreamConfiguration.builder()
                            .name("IT_AUTO_RESOLVE")
                            .subjects("it.autoresolve.>")
                            .build());

                    JetStreamBinding binding = manager.bind(new JetStreamResourceSpec(
                            "autoResolveListener", "it.autoresolve.paid", null,
                            "it-autoresolve-durable", null, null, null));

                    assertThat(binding.stream()).isEqualTo("IT_AUTO_RESOLVE");
                    assertThat(binding.consumerCreated()).isTrue();
                });
    }

    private static String url(GenericContainer<?> container) {
        return "nats://" + container.getHost() + ":" + container.getMappedPort(4222);
    }

    @Configuration(proxyBeanMethods = false)
    static class OrderedCustomizersConfig {

        static final List<String> CALL_ORDER = new ArrayList<>();
        static final AtomicInteger INVOKE_COUNT = new AtomicInteger();

        static void reset() {
            CALL_ORDER.clear();
            INVOKE_COUNT.set(0);
        }

        @Bean
        @Order(1)
        JetStreamConsumerCustomizer firstCustomizer() {
            return (listenerId, stream, durable, builder) -> {
                CALL_ORDER.add("first");
                INVOKE_COUNT.incrementAndGet();
                builder.description("customized-by-order-1").maxAckPending(16);
            };
        }

        @Bean
        @Order(2)
        JetStreamConsumerCustomizer secondCustomizer() {
            return (listenerId, stream, durable, builder) -> {
                CALL_ORDER.add("second");
                INVOKE_COUNT.incrementAndGet();
                builder.description("customized-by-order-2").maxAckPending(32);
            };
        }
    }
}
