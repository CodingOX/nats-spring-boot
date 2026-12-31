// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.codingox.nats.codec.JacksonNatsMessageCodec;
import io.github.codingox.nats.exception.NatsNoRespondersException;
import io.github.codingox.nats.exception.NatsRemoteException;
import io.github.codingox.nats.exception.NatsRequestTimeoutException;
import io.nats.client.Connection;
import io.nats.client.Dispatcher;
import io.nats.client.Message;
import io.nats.client.Nats;
import io.nats.client.Subscription;
import io.nats.client.impl.Headers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.core.ResolvableType;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 面向真实 NATS Server（纯 Core 模式）的 {@link DefaultNatsTemplate} 端到端集成测试。
 */
@Testcontainers
class DefaultNatsTemplateIntegrationTest {

    @Container
    static final GenericContainer<?> NATS_CONTAINER = new GenericContainer<>(
            System.getProperty("nats.test.image", "nats:2.12-alpine"))
            .withExposedPorts(4222)
            .waitingFor(Wait.forListeningPort());

    private Connection connection;
    private JacksonNatsMessageCodec codec;
    private DefaultNatsTemplate template;

    record OrderDto(String id, int amount) {
    }

    @BeforeEach
    void setUp() throws Exception {
        String url = "nats://" + NATS_CONTAINER.getHost() + ":" + NATS_CONTAINER.getMappedPort(4222);
        connection = Nats.connect(url);
        codec = new JacksonNatsMessageCodec(new ObjectMapper());
        template = new DefaultNatsTemplate(connection, codec, Duration.ofSeconds(2));
    }

    @AfterEach
    void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
    }

    @Test
    void shouldPublishDtoWithHeadersAndNullPayload() throws Exception {
        Subscription sub = connection.subscribe("it.tpl.pub.>");
        connection.flush(Duration.ofSeconds(2));

        Headers headers = new Headers().add("X-Trace-Id", "trace-it-1");
        OrderDto dto = new OrderDto("O-100", 55);
        template.publish("it.tpl.pub.dto", dto, headers);
        // 发送后立即修改调用方 Headers，验证远端收到的仍是发送时的快照
        headers.put("X-Trace-Id", "mutated");
        template.publish("it.tpl.pub.null", null);
        connection.flush(Duration.ofSeconds(2));

        Message dtoMsg = sub.nextMessage(Duration.ofSeconds(2));
        assertThat(dtoMsg).isNotNull();
        assertThat(dtoMsg.getHeaders().getFirst("X-Trace-Id")).isEqualTo("trace-it-1");
        assertThat(codec.decode(dtoMsg.getData(), ResolvableType.forClass(OrderDto.class))).isEqualTo(dto);

        Message nullMsg = sub.nextMessage(Duration.ofSeconds(2));
        assertThat(nullMsg).isNotNull();
        assertThat(nullMsg.getData()).isEmpty();
    }

    @Test
    void shouldSupportSyncAndAsyncRequestReplyWithGenericsAndEmptyMatrix() throws Exception {
        Dispatcher dispatcher = connection.createDispatcher(msg -> {
            String subject = msg.getSubject();
            if ("it.tpl.req.single".equals(subject)) {
                OrderDto req = (OrderDto) codec.decode(msg.getData(), ResolvableType.forClass(OrderDto.class));
                OrderDto resp = new OrderDto(req.id() + "-OK", req.amount() * 2);
                connection.publish(msg.getReplyTo(), codec.encode(resp));
            } else if ("it.tpl.req.list".equals(subject)) {
                List<OrderDto> resp = List.of(new OrderDto("A", 1), new OrderDto("B", 2));
                connection.publish(msg.getReplyTo(), codec.encode(resp));
            } else if ("it.tpl.req.empty".equals(subject)) {
                connection.publish(msg.getReplyTo(), new byte[0]);
            }
        });
        dispatcher.subscribe("it.tpl.req.*");
        connection.flush(Duration.ofSeconds(2));

        OrderDto syncDto = template.request("it.tpl.req.single", new OrderDto("O-1", 3), OrderDto.class);
        assertThat(syncDto).isEqualTo(new OrderDto("O-1-OK", 6));

        CompletableFuture<List<OrderDto>> asyncList = template.requestAsync(
                "it.tpl.req.list", null, new ParameterizedTypeReference<>() {
                });
        assertThat(asyncList.get(2, TimeUnit.SECONDS))
                .containsExactly(new OrderDto("A", 1), new OrderDto("B", 2));

        assertThat(template.request("it.tpl.req.empty", null, Void.class)).isNull();
        assertThat(template.request("it.tpl.req.empty", null, String.class)).isEqualTo("");
        assertThat(template.request("it.tpl.req.empty", null, byte[].class)).isEmpty();
    }

    @Test
    void shouldDecodeChineseRemoteErrorHeaderAndBody() throws Exception {
        Dispatcher dispatcher = connection.createDispatcher(msg -> {
            Headers errHeaders = new Headers()
                    .add(ResponderError.HEADER_ERROR_CODE, "INSUFFICIENT_BALANCE")
                    .add(ResponderError.HEADER_CONTENT_TYPE, ResponderError.ERROR_CONTENT_TYPE);
            byte[] errBody = "账户余额不足，请先充值（单号：O-404）".getBytes(StandardCharsets.UTF_8);
            connection.publish(msg.getReplyTo(), errHeaders, errBody);
        });
        dispatcher.subscribe("it.tpl.err.chinese");
        connection.flush(Duration.ofSeconds(2));

        assertThatThrownBy(() -> template.request("it.tpl.err.chinese", new OrderDto("O-404", 99), OrderDto.class))
                .isInstanceOf(NatsRemoteException.class)
                .satisfies(ex -> {
                    NatsRemoteException remote = (NatsRemoteException) ex;
                    assertThat(remote.getSubject()).isEqualTo("it.tpl.err.chinese");
                    assertThat(remote.getErrorCode()).isEqualTo("INSUFFICIENT_BALANCE");
                    assertThat(remote.getErrorMessage()).isEqualTo("账户余额不足，请先充值（单号：O-404）");
                    assertThat(remote.getResponseHeaders()).isNotNull();
                    assertThat(remote.getResponseHeaders().getFirst(ResponderError.HEADER_CONTENT_TYPE))
                            .isEqualTo(ResponderError.ERROR_CONTENT_TYPE);
                });
    }

    @Test
    void shouldThrowNatsNoRespondersExceptionForSyncAndAsyncWhenNobodySubscribes() {
        String orphanSubject = "it.tpl.no.responder";

        assertThatThrownBy(() -> template.request(orphanSubject, "ping", String.class,
                RequestOptions.ofTimeout(Duration.ofSeconds(2))))
                .isInstanceOf(NatsNoRespondersException.class)
                .satisfies(ex -> assertThat(((NatsNoRespondersException) ex).getSubject()).isEqualTo(orphanSubject));

        assertThatThrownBy(() -> template.requestAsync(orphanSubject, "ping", String.class,
                RequestOptions.ofTimeout(Duration.ofSeconds(2))).get(2, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(NatsNoRespondersException.class);
    }

    @Test
    void shouldThrowNatsRequestTimeoutExceptionWithoutRetryingWhenResponderStalls() throws Exception {
        AtomicInteger receivedCount = new AtomicInteger(0);
        Dispatcher dispatcher = connection.createDispatcher(msg -> receivedCount.incrementAndGet());
        dispatcher.subscribe("it.tpl.timeout.stall");
        connection.flush(Duration.ofSeconds(2));

        Duration timeout = Duration.ofMillis(200);
        long startNanos = System.nanoTime();
        assertThatThrownBy(() -> template.request("it.tpl.timeout.stall", "ping", String.class,
                RequestOptions.ofTimeout(timeout)))
                .isInstanceOf(NatsRequestTimeoutException.class)
                .satisfies(ex -> {
                    NatsRequestTimeoutException timeoutEx = (NatsRequestTimeoutException) ex;
                    assertThat(timeoutEx.getSubject()).isEqualTo("it.tpl.timeout.stall");
                    assertThat(timeoutEx.getTimeout()).isEqualTo(timeout);
                });
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        // 验证短超时生效（远小于 jnats 默认 5s requestCleanupInterval）且只发送了一次请求
        assertThat(elapsedMillis).isLessThan(1500);
        // 留出短窗口确认没有隐藏重试再次抵达服务端
        Thread.sleep(250);
        assertThat(receivedCount.get()).isEqualTo(1);
    }
}
