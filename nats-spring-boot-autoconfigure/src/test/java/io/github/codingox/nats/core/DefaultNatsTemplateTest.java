// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.codingox.nats.codec.DefaultNatsMessageCodec;
import io.github.codingox.nats.codec.JacksonNatsMessageCodec;
import io.github.codingox.nats.exception.NatsConnectionException;
import io.github.codingox.nats.exception.NatsNoRespondersException;
import io.github.codingox.nats.exception.NatsRemoteException;
import io.github.codingox.nats.exception.NatsRequestException;
import io.github.codingox.nats.exception.NatsRequestTimeoutException;
import io.github.codingox.nats.exception.NatsSerializationException;
import io.nats.client.Connection;
import io.nats.client.JetStreamStatusException;
import io.nats.client.Message;
import io.nats.client.impl.Headers;
import io.nats.client.support.NatsRequestCompletableFuture;
import io.nats.client.support.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.core.ParameterizedTypeReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link DefaultNatsTemplate} 单元测试（隔离底层连接与真实网络）。
 */
class DefaultNatsTemplateTest {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(2);

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {" ", "\t", "orders.*", "orders.>", "orders..created", "orders created", "orders.\n"})
    void publishShouldRejectInvalidOrWildcardSubject(String invalidSubject) {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        assertThatThrownBy(() -> template.publish(invalidSubject, "hello"))
                .isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(connection);
    }

    @Test
    void publishShouldSendEmptyBytesWhenPayloadIsNull() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        template.publish("orders.created", null);

        verify(connection).publish("orders.created", new byte[0]);
    }

    @Test
    void publishShouldDefensivelyCopyHeaders() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);
        Headers headers = new Headers().add("X-Trace-Id", "trace-1");

        template.publish("orders.created", "payload", headers);
        // 关键回归：jnats Headers(Headers) 为浅拷贝，add(已有key) 会原地修改共享 List 并破坏 dataLength
        headers.add("X-Trace-Id", "mutated");
        headers.add("X-Extra", "value");

        ArgumentCaptor<Headers> captor = ArgumentCaptor.forClass(Headers.class);
        verify(connection).publish(eq("orders.created"), captor.capture(), any(byte[].class));
        Headers sent = captor.getValue();
        assertThat(sent).isNotSameAs(headers);
        assertThat(sent.get("X-Trace-Id")).containsExactly("trace-1");
        assertThat(sent.containsKey("X-Extra")).isFalse();
        assertThat(sent.getSerialized()).isNotEmpty();
    }

    @Test
    void publishShouldSkipHeadersOverloadWhenHeadersIsNullOrEmpty() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        template.publish("orders.a", "a", null);
        template.publish("orders.b", "b", new Headers());

        verify(connection).publish("orders.a", "a".getBytes());
        verify(connection).publish("orders.b", "b".getBytes());
    }

    @Test
    void publishShouldWrapIllegalStateExceptionAsNatsConnectionException() {
        Connection connection = mock(Connection.class);
        doThrow(new IllegalStateException("Connection closed"))
                .when(connection).publish(eq("orders.created"), any(byte[].class));
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        assertThatThrownBy(() -> template.publish("orders.created", "payload"))
                .isInstanceOf(NatsConnectionException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void constructorShouldRejectInvalidArguments() {
        Connection connection = mock(Connection.class);
        DefaultNatsMessageCodec codec = new DefaultNatsMessageCodec();

        assertThatThrownBy(() -> new DefaultNatsTemplate(null, codec, DEFAULT_TIMEOUT))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DefaultNatsTemplate(connection, null, DEFAULT_TIMEOUT))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DefaultNatsTemplate(connection, codec, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DefaultNatsTemplate(connection, codec, Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // --- 切片 2：request / requestAsync 正常路径、泛型解码与 RequestOptions 防御性拷贝 ---

    record OrderDto(String id, int amount) {
    }

    @Test
    void requestAndRequestAsyncShouldDecodeClassAndGenericTypes() throws Exception {
        Connection connection = mock(Connection.class);
        JacksonNatsMessageCodec codec = new JacksonNatsMessageCodec(new ObjectMapper());
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, codec, DEFAULT_TIMEOUT);

        Message singleReply = messageWithData("{\"id\":\"O-1\",\"amount\":10}");
        Message listReply = messageWithData("[{\"id\":\"O-1\",\"amount\":1},{\"id\":\"O-2\",\"amount\":2}]");
        when(connection.requestWithTimeout(eq("orders.get"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(singleReply));
        when(connection.requestWithTimeout(eq("orders.list"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(listReply));

        OrderDto single = template.request("orders.get", new OrderDto("O-1", 10), OrderDto.class);
        assertThat(single).isEqualTo(new OrderDto("O-1", 10));

        List<OrderDto> list = template.request("orders.list", null, new ParameterizedTypeReference<>() {
        });
        assertThat(list).containsExactly(new OrderDto("O-1", 1), new OrderDto("O-2", 2));

        OrderDto asyncSingle = template.requestAsync("orders.get", new OrderDto("O-1", 10), OrderDto.class).get();
        assertThat(asyncSingle).isEqualTo(new OrderDto("O-1", 10));

        List<OrderDto> asyncList = template.requestAsync("orders.list", null, new ParameterizedTypeReference<List<OrderDto>>() {
        }).get();
        assertThat(asyncList).containsExactly(new OrderDto("O-1", 1), new OrderDto("O-2", 2));
    }

    @Test
    void requestShouldApplyCustomTimeoutAndDefensivelyCopyHeaders() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);
        Duration customTimeout = Duration.ofMillis(750);
        Headers headers = new Headers().add("X-Request-Id", "req-1");
        RequestOptions options = RequestOptions.builder().timeout(customTimeout).headers(headers).build();

        Message echoReply = messageWithData("ok");
        when(connection.requestWithTimeout(eq("orders.echo"), any(Headers.class), any(byte[].class), eq(customTimeout)))
                .thenReturn(CompletableFuture.completedFuture(echoReply));

        String reply = template.request("orders.echo", "ping", String.class, options);
        headers.add("X-Request-Id", "mutated");

        assertThat(reply).isEqualTo("ok");
        ArgumentCaptor<Headers> captor = ArgumentCaptor.forClass(Headers.class);
        verify(connection).requestWithTimeout(eq("orders.echo"), captor.capture(), any(byte[].class), eq(customTimeout));
        assertThat(captor.getValue()).isNotSameAs(headers);
        assertThat(captor.getValue().get("X-Request-Id")).containsExactly("req-1");
        assertThat(captor.getValue().getSerialized()).isNotEmpty();
    }

    @Test
    void requestShouldRejectWildcardSubjectAndNonPositiveTimeoutAndNullResponseType() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        assertThatThrownBy(() -> template.request("orders.*", "x", String.class))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> template.request("orders.get", "x", String.class,
                RequestOptions.ofTimeout(Duration.ZERO)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> template.request("orders.get", "x", (Class<String>) null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> template.request("orders.get", "x", (ParameterizedTypeReference<String>) null))
                .isInstanceOf(NullPointerException.class);
        verifyNoInteractions(connection);
    }

    // --- 切片 3：空响应体处理矩阵 ---

    @Test
    void requestShouldFollowEmptyResponseMatrix() {
        Connection connection = mock(Connection.class);
        JacksonNatsMessageCodec codec = new JacksonNatsMessageCodec(new ObjectMapper());
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, codec, DEFAULT_TIMEOUT);

        Message emptyReply = messageWith(new byte[0], null);
        Message nonEmptyReply = messageWithData("ignored");
        when(connection.requestWithTimeout(eq("orders.void"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(emptyReply));
        when(connection.requestWithTimeout(eq("orders.voidNonEmpty"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(nonEmptyReply));
        when(connection.requestWithTimeout(eq("orders.bytes"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(emptyReply));
        when(connection.requestWithTimeout(eq("orders.string"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(emptyReply));
        when(connection.requestWithTimeout(eq("orders.dto"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(emptyReply));

        assertThat(template.request("orders.void", "x", Void.class)).isNull();
        assertThat(template.request("orders.voidNonEmpty", "x", Void.class)).isNull();
        assertThat(template.request("orders.bytes", "x", byte[].class)).isEmpty();
        assertThat(template.request("orders.string", "x", String.class)).isEqualTo("");
        assertThatThrownBy(() -> template.request("orders.dto", "x", OrderDto.class))
                .isInstanceOf(NatsSerializationException.class);
        assertThatThrownBy(() -> template.request("orders.dto", "x", new ParameterizedTypeReference<List<OrderDto>>() {
        })).isInstanceOf(NatsSerializationException.class);
    }

    // --- 切片 4：跨语言错误回包协议（方案 C）与 4KB UTF-8 边界安全截断 ---

    @Test
    void requestShouldThrowNatsRemoteExceptionBeforeAnyNormalDeserialization() {
        Connection connection = mock(Connection.class);
        JacksonNatsMessageCodec codec = new JacksonNatsMessageCodec(new ObjectMapper());
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, codec, DEFAULT_TIMEOUT);

        Headers errorHeaders = new Headers()
                .add(ResponderError.HEADER_ERROR_CODE, "ORDER_NOT_FOUND")
                .add(ResponderError.HEADER_CONTENT_TYPE, ResponderError.ERROR_CONTENT_TYPE);
        Message errorReply = messageWith("订单不存在：O-999 🚀".getBytes(StandardCharsets.UTF_8), errorHeaders);
        when(connection.requestWithTimeout(eq("orders.err"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(errorReply));

        // 无论目标是 Void、String、byte[] 还是 DTO，携带 X-Error-Code 一律优先抛 NatsRemoteException
        NatsRemoteException lastRemote = null;
        for (Class<?> target : List.of(Void.class, String.class, byte[].class, OrderDto.class)) {
            Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(
                    () -> template.request("orders.err", "x", target));
            assertThat(thrown).isInstanceOf(NatsRemoteException.class);
            NatsRemoteException remote = (NatsRemoteException) thrown;
            assertThat(remote.getSubject()).isEqualTo("orders.err");
            assertThat(remote.getErrorCode()).isEqualTo("ORDER_NOT_FOUND");
            assertThat(remote.getErrorMessage()).isEqualTo("订单不存在：O-999 🚀");
            assertThat(remote.getResponseHeaders()).isNotNull();
            assertThat(remote.getResponseHeaders().isReadOnly()).isTrue();
            lastRemote = remote;
        }
        // 在循环外修改原始 errorHeaders 的已有 key，验证异常内只读快照为独立深拷贝
        errorHeaders.add(ResponderError.HEADER_ERROR_CODE, "MUTATED");
        assertThat(lastRemote).isNotNull();
        assertThat(lastRemote.getResponseHeaders().get(ResponderError.HEADER_ERROR_CODE))
                .containsExactly("ORDER_NOT_FOUND");
        assertThat(lastRemote.getResponseHeaders().getSerialized()).isNotEmpty();
    }

    @Test
    void requestShouldTruncateOverlongUtf8ErrorMessageOnCharacterBoundary() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        // 构造恰好在 4096 字节边界切断 3 字节中文字符的 UTF-8 错误体：1 个 ASCII 'A' + 1366 个 '中' (4099 字节)
        String longError = "A" + "中".repeat(1366);
        byte[] rawBytes = longError.getBytes(StandardCharsets.UTF_8);
        assertThat(rawBytes.length).isEqualTo(4099);

        Headers errorHeaders = new Headers().add("x-error-code", "INTERNAL_ERROR");
        Message errorReply = messageWith(rawBytes, errorHeaders);
        when(connection.requestWithTimeout(eq("orders.longErr"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(errorReply));

        assertThatThrownBy(() -> template.request("orders.longErr", "x", String.class))
                .isInstanceOf(NatsRemoteException.class)
                .satisfies(ex -> {
                    NatsRemoteException remote = (NatsRemoteException) ex;
                    assertThat(remote.getErrorCode()).isEqualTo("INTERNAL_ERROR");
                    assertThat(remote.getErrorMessage()).doesNotContain("\uFFFD");
                    // 1 + 1365 * 3 = 4096 字节，正好完整保留 1365 个 '中'
                    assertThat(remote.getErrorMessage()).isEqualTo("A" + "中".repeat(1365));
                    assertThat(remote.getErrorMessage().getBytes(StandardCharsets.UTF_8).length)
                            .isLessThanOrEqualTo(ResponderError.MAX_ERROR_MESSAGE_BYTES);
                });
    }

    @Test
    void requestShouldHandleUtf8BoundarySplitMidCharAndEmptyErrorBody() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        // 2 个 ASCII 'A' + 1365 个 '中' = 4097 字节，第 4096 字节位于最后一个 '中' 的中间
        String splitMidChar = "AA" + "中".repeat(1365);
        Headers errorHeaders = new Headers().add(ResponderError.HEADER_ERROR_CODE, "BAD_REQUEST");
        Message midSplitReply = messageWith(splitMidChar.getBytes(StandardCharsets.UTF_8), errorHeaders);
        Message emptyErrReply = messageWith(new byte[0], errorHeaders);
        when(connection.requestWithTimeout(eq("orders.splitErr"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(midSplitReply));
        when(connection.requestWithTimeout(eq("orders.emptyErr"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(emptyErrReply));

        assertThatThrownBy(() -> template.request("orders.splitErr", "x", String.class))
                .isInstanceOf(NatsRemoteException.class)
                .satisfies(ex -> {
                    String msg = ((NatsRemoteException) ex).getErrorMessage();
                    assertThat(msg).doesNotContain("\uFFFD");
                    // 回退掉不完整的最后一个 '中'，保留 2 + 1364 * 3 = 4094 字节
                    assertThat(msg).isEqualTo("AA" + "中".repeat(1364));
                });

        assertThatThrownBy(() -> template.request("orders.emptyErr", "x", String.class))
                .isInstanceOf(NatsRemoteException.class)
                .satisfies(ex -> assertThat(((NatsRemoteException) ex).getErrorMessage()).isEqualTo(""));
    }

    // --- 切片 5：超时 vs 503 No Responders 区分与零自动重试 ---

    @Test
    void requestShouldTimeOutWithoutRetryingAndCancelUnderlyingFuture() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);
        Duration shortTimeout = Duration.ofMillis(80);
        CompletableFuture<Message> hanging = new CompletableFuture<>();
        when(connection.requestWithTimeout(eq("orders.slow"), eq(null), any(byte[].class), eq(shortTimeout)))
                .thenReturn(hanging);

        assertThatThrownBy(() -> template.request("orders.slow", "ping", String.class,
                RequestOptions.ofTimeout(shortTimeout)))
                .isInstanceOf(NatsRequestTimeoutException.class)
                .satisfies(ex -> {
                    NatsRequestTimeoutException timeoutEx = (NatsRequestTimeoutException) ex;
                    assertThat(timeoutEx.getSubject()).isEqualTo("orders.slow");
                    assertThat(timeoutEx.getTimeout()).isEqualTo(shortTimeout);
                });

        // 绝不自动重试，并且主动取消底层 Future 清理 inbox 订阅
        verify(connection, times(1)).requestWithTimeout(eq("orders.slow"), eq(null), any(byte[].class), eq(shortTimeout));
        assertThat(hanging.isCancelled()).isTrue();
    }

    @Test
    void requestAsyncShouldMapNoRespondersAcrossAllThreeJnatsModes() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        // 模式 1：默认 CancelAction.CANCEL -> 普通 CancellationException
        CompletableFuture<Message> cancelled = new CompletableFuture<>();
        cancelled.cancel(false);
        when(connection.requestWithTimeout(eq("orders.noRespCancel"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(cancelled);

        // 模式 2：启用 reportNoResponders() -> Status 503 消息
        Status status503 = new Status(Status.NO_RESPONDERS_CODE, Status.NO_RESPONDERS_TEXT);
        Message statusMsg = mock(Message.class);
        when(statusMsg.hasHeaders()).thenReturn(false);
        when(statusMsg.isStatusMessage()).thenReturn(true);
        when(statusMsg.getStatus()).thenReturn(status503);
        when(connection.requestWithTimeout(eq("orders.noRespComplete"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(CompletableFuture.completedFuture(statusMsg));

        // 模式 3：启用 errorOnNoResponders() -> JetStreamStatusException(503)
        CompletableFuture<Message> thrown = CompletableFuture.failedFuture(new JetStreamStatusException(status503));
        when(connection.requestWithTimeout(eq("orders.noRespThrow"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(thrown);

        for (String subject : List.of("orders.noRespCancel", "orders.noRespComplete", "orders.noRespThrow")) {
            assertThatThrownBy(() -> template.requestAsync(subject, "ping", String.class).get(2, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(NatsNoRespondersException.class)
                    .satisfies(ex -> assertThat(((NatsNoRespondersException) ex.getCause()).getSubject())
                            .isEqualTo(subject));
        }
    }

    @Test
    void requestShouldDistinguishNatsRequestFutureTimedOutAndClosing() {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        NatsRequestCompletableFuture timedOut = new NatsRequestCompletableFuture(
                NatsRequestCompletableFuture.CancelAction.CANCEL, Duration.ofSeconds(1), false);
        timedOut.cancelTimedOut();
        NatsRequestCompletableFuture closing = new NatsRequestCompletableFuture(
                NatsRequestCompletableFuture.CancelAction.CANCEL, Duration.ofSeconds(1), false);
        closing.cancelClosing();

        when(connection.requestWithTimeout(eq("orders.jnatsTimeout"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(timedOut);
        when(connection.requestWithTimeout(eq("orders.jnatsClosing"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(closing);

        assertThatThrownBy(() -> template.request("orders.jnatsTimeout", "ping", String.class))
                .isInstanceOf(NatsRequestTimeoutException.class);
        assertThatThrownBy(() -> template.request("orders.jnatsClosing", "ping", String.class))
                .isInstanceOf(NatsConnectionException.class);
    }

    @Test
    void requestShouldRestoreInterruptFlagWhenWaitingThreadInterrupted() throws Exception {
        Connection connection = mock(Connection.class);
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);
        CompletableFuture<Message> hanging = new CompletableFuture<>();
        when(connection.requestWithTimeout(eq("orders.interrupt"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenReturn(hanging);

        AtomicBoolean interruptedFlagPreserved = new AtomicBoolean(false);
        AtomicBoolean threwRequestEx = new AtomicBoolean(false);
        Thread worker = new Thread(() -> {
            Thread.currentThread().interrupt();
            try {
                template.request("orders.interrupt", "ping", String.class);
            } catch (NatsRequestException ex) {
                threwRequestEx.set(true);
                interruptedFlagPreserved.set(Thread.currentThread().isInterrupted());
            }
        });
        worker.start();
        worker.join(2000);

        assertThat(threwRequestEx).isTrue();
        assertThat(interruptedFlagPreserved).isTrue();
        assertThat(hanging.isCancelled()).isTrue();
    }

    @Test
    void requestShouldWrapSynchronousIllegalStateExceptionAsNatsConnectionException() {
        Connection connection = mock(Connection.class);
        when(connection.requestWithTimeout(eq("orders.closed"), eq(null), any(byte[].class), eq(DEFAULT_TIMEOUT)))
                .thenThrow(new IllegalStateException("Connection closed"));
        DefaultNatsTemplate template = new DefaultNatsTemplate(connection, new DefaultNatsMessageCodec(), DEFAULT_TIMEOUT);

        // 异步调用应返回失败态 CompletableFuture，而非同步抛异常逃逸
        CompletableFuture<String> asyncFuture = template.requestAsync("orders.closed", "ping", String.class);
        assertThat(asyncFuture).isCompletedExceptionally();
        assertThatThrownBy(asyncFuture::join)
                .hasCauseInstanceOf(NatsConnectionException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class);

        // 同步调用仍直接抛出 NatsConnectionException
        assertThatThrownBy(() -> template.request("orders.closed", "ping", String.class))
                .isInstanceOf(NatsConnectionException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    private static Message messageWithData(String body) {
        return messageWith(body.getBytes(StandardCharsets.UTF_8), null);
    }

    private static Message messageWith(byte[] data, Headers headers) {
        Message message = mock(Message.class);
        when(message.getData()).thenReturn(data);
        when(message.hasHeaders()).thenReturn(headers != null && !headers.isEmpty());
        when(message.getHeaders()).thenReturn(headers);
        when(message.isStatusMessage()).thenReturn(false);
        return message;
    }
}
