// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.listener.support;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.codingox.nats.annotation.NatsHeader;
import io.github.codingox.nats.annotation.NatsSubject;
import io.github.codingox.nats.codec.JacksonNatsMessageCodec;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.exception.NatsSerializationException;
import io.github.codingox.nats.jetstream.JetStreamAcknowledgment;
import io.nats.client.Message;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsJetStreamMetaData;
import org.junit.jupiter.api.Test;
import org.springframework.util.ReflectionUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link NatsListenerMethodInvoker} 与 {@link ListenerExceptionUnwrapper} 单元测试。
 */
class NatsListenerMethodInvokerTest {

    private final NatsMessageCodec codec = new JacksonNatsMessageCodec(new ObjectMapper());

    record OrderItem(String sku, int qty) {
    }

    static class ValidHandlers {
        List<OrderItem> lastItems;
        String lastSubject;
        String lastTrace;
        String lastTenant;
        String lastOptional;
        Headers lastHeaders;
        Message lastMessage;
        boolean zeroArgCalled;

        void onGenericList(
                @NatsSubject String subject,
                @NatsHeader("X-Trace-Id") String traceId,
                @NatsHeader(name = "X-Tenant", defaultValue = "default-t") String tenant,
                @NatsHeader(name = "X-Opt", required = false) String opt,
                Headers headers,
                Message raw,
                List<OrderItem> items) {
            this.lastSubject = subject;
            this.lastTrace = traceId;
            this.lastTenant = tenant;
            this.lastOptional = opt;
            this.lastHeaders = headers;
            this.lastMessage = raw;
            this.lastItems = items;
        }

        void onZeroArg() {
            this.zeroArgCalled = true;
        }

        CompletableFuture<Void> onAsyncListener(String text) {
            return CompletableFuture.completedFuture(null);
        }

        CompletableFuture<Void> onNullFutureListener(String text) {
            return null;
        }

        CompletableFuture<Void> onFailingAsyncListener(String text) {
            IllegalStateException root = new IllegalStateException("async boom");
            return CompletableFuture.failedFuture(new CompletionException(new ExecutionException(root)));
        }

        OrderItem onSyncResponder(OrderItem input) {
            return new OrderItem(input.sku() + "-ok", input.qty() + 1);
        }

        CompletableFuture<List<OrderItem>> onAsyncResponder(List<OrderItem> items) {
            return CompletableFuture.completedFuture(items);
        }

        void onVoidResponder(String text) {
        }

        void onJetStreamManual(String text, JetStreamAcknowledgment ack, NatsJetStreamMetaData meta) {
        }

        void onJetStreamManualRawOnly(Message msg) {
        }
    }

    static class InvalidHandlers {
        String nonVoidCoreListener(String text) {
            return text;
        }

        Void boxedVoidListener(String text) {
            return null;
        }

        CompletableFuture<String> asyncStringListener(String text) {
            return CompletableFuture.completedFuture(text);
        }

        @SuppressWarnings("rawtypes")
        CompletableFuture rawFutureListener(String text) {
            return CompletableFuture.completedFuture(null);
        }

        Future<String> nonCompletableFutureResponder(String text) {
            return CompletableFuture.completedFuture(text);
        }

        void twoPayloads(OrderItem a, String b) {
        }

        void coreWithJsMeta(NatsJetStreamMetaData meta) {
        }

        void coreWithAck(JetStreamAcknowledgment ack) {
        }

        void jsAutoWithAck(JetStreamAcknowledgment ack) {
        }

        String jsManualNonVoid(JetStreamAcknowledgment ack) {
            return "bad";
        }

        void jsManualWithoutAckOrMessage(String text) {
        }

        void duplicateParamAnnotations(@NatsSubject @NatsHeader("X-A") String val) {
        }

        void nonStringSubject(@NatsSubject Integer subject) {
        }

        void nonStringHeader(@NatsHeader("X-A") Integer header) {
        }

        void blankHeaderName(@NatsHeader("") String header) {
        }
    }

    @Test
    void shouldBindAllSupportedParametersInAnyOrderAndPreserveGenerics() {
        ValidHandlers target = new ValidHandlers();
        Method method = findMethod(ValidHandlers.class, "onGenericList");
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, method, ValidHandlers.class, ListenerInvocationMode.CORE_LISTENER, codec, s -> s);

        Headers headers = new Headers().add("X-Trace-Id", "tr-99");
        Message msg = mockMessage("orders.created", headers,
                codec.encode(List.of(new OrderItem("SKU-1", 3), new OrderItem("SKU-2", 5))));

        assertThat(invoker.isAsync()).isFalse();
        Object result = invokeAndUnwrap(invoker, msg, null);
        assertThat(result).isNull();
        assertThat(target.lastSubject).isEqualTo("orders.created");
        assertThat(target.lastTrace).isEqualTo("tr-99");
        assertThat(target.lastTenant).isEqualTo("default-t");
        assertThat(target.lastOptional).isNull();
        assertThat(target.lastHeaders).isSameAs(headers);
        assertThat(target.lastMessage).isSameAs(msg);
        assertThat(target.lastItems).containsExactly(new OrderItem("SKU-1", 3), new OrderItem("SKU-2", 5));
    }

    @Test
    void shouldInjectEmptyHeadersWhenAbsentAndFailOnMissingRequiredHeader() {
        ValidHandlers target = new ValidHandlers();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, findMethod(ValidHandlers.class, "onGenericList"), ValidHandlers.class,
                ListenerInvocationMode.CORE_LISTENER, codec, s -> s);

        Message msgWithoutHeaders = mockMessage("orders.created", null, codec.encode(List.of()));
        AtomicReference<Throwable> errorRef = new AtomicReference<>();
        invoker.invoke(msgWithoutHeaders, null, (res, err) -> errorRef.set(err));
        assertThat(errorRef.get())
                .isInstanceOf(NatsSerializationException.class)
                .hasMessageContaining("X-Trace-Id");

        // 传入含 X-Trace-Id 的消息后正常；若 Header 对象为 null 的 zero-arg 也正常
        NatsListenerMethodInvoker zeroArg = new NatsListenerMethodInvoker(
                target, findMethod(ValidHandlers.class, "onZeroArg"), ValidHandlers.class,
                ListenerInvocationMode.CORE_LISTENER, codec, s -> s);
        invokeAndUnwrap(zeroArg, mockMessage("a.b", null, new byte[0]), null);
        assertThat(target.zeroArgCalled).isTrue();
    }

    @Test
    void shouldSupportPlaceholderResolutionInHeaderName() {
        ValidHandlers target = new ValidHandlers();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, findMethod(ValidHandlers.class, "onGenericList"), ValidHandlers.class,
                ListenerInvocationMode.CORE_LISTENER, codec,
                raw -> "X-Trace-Id".equals(raw) ? "X-Custom-Trace" : raw);

        Headers headers = new Headers().add("X-Custom-Trace", "mapped-123");
        Message msg = mockMessage("orders.x", headers, codec.encode(List.of()));
        invokeAndUnwrap(invoker, msg, null);
        assertThat(target.lastTrace).isEqualTo("mapped-123");
    }

    @Test
    void shouldInjectNonNullEmptyHeadersWhenMessageHasNoHeaders() {
        class HeadersOnly {
            Headers captured;
            void handle(Headers headers) {
                this.captured = headers;
            }
        }
        HeadersOnly target = new HeadersOnly();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, findMethod(HeadersOnly.class, "handle"), HeadersOnly.class,
                ListenerInvocationMode.CORE_LISTENER, codec, s -> s);

        invokeAndUnwrap(invoker, mockMessage("a.b", null, new byte[0]), null);
        assertThat(target.captured).isNotNull();
        assertThat(target.captured.isEmpty()).isTrue();
    }

    @Test
    void shouldHandleSyncAsyncReturnValuesAndUnwrapNestedExceptions() {
        ValidHandlers target = new ValidHandlers();

        // 同步 responder
        NatsListenerMethodInvoker syncResp = new NatsListenerMethodInvoker(
                target, findMethod(ValidHandlers.class, "onSyncResponder"), ValidHandlers.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        assertThat(syncResp.isAsync()).isFalse();
        Object syncOut = invokeAndUnwrap(syncResp,
                mockMessage("r.sync", null, codec.encode(new OrderItem("A", 1))), null);
        assertThat(syncOut).isEqualTo(new OrderItem("A-ok", 2));

        // 异步 CompletableFuture<List<OrderItem>> responder
        NatsListenerMethodInvoker asyncResp = new NatsListenerMethodInvoker(
                target, findMethod(ValidHandlers.class, "onAsyncResponder"), ValidHandlers.class,
                ListenerInvocationMode.CORE_RESPONDER, codec, s -> s);
        assertThat(asyncResp.isAsync()).isTrue();
        Object asyncOut = invokeAndUnwrap(asyncResp,
                mockMessage("r.async", null, codec.encode(List.of(new OrderItem("B", 2)))), null);
        assertThat(asyncOut).isEqualTo(List.of(new OrderItem("B", 2)));

        // 异步失败解包
        NatsListenerMethodInvoker failingAsync = new NatsListenerMethodInvoker(
                target, findMethod(ValidHandlers.class, "onFailingAsyncListener"), ValidHandlers.class,
                ListenerInvocationMode.CORE_LISTENER, codec, s -> s);
        AtomicReference<Throwable> capturedErr = new AtomicReference<>();
        failingAsync.invoke(mockMessage("l.fail", null, "x".getBytes(StandardCharsets.UTF_8)), null,
                (res, err) -> capturedErr.set(err));
        assertThat(capturedErr.get())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("async boom");

        // 返回 null CompletableFuture 按异常处理，绝不挂起
        NatsListenerMethodInvoker nullFuture = new NatsListenerMethodInvoker(
                target, findMethod(ValidHandlers.class, "onNullFutureListener"), ValidHandlers.class,
                ListenerInvocationMode.CORE_LISTENER, codec, s -> s);
        AtomicReference<Throwable> nullFutureErr = new AtomicReference<>();
        nullFuture.invoke(mockMessage("l.null", null, "x".getBytes(StandardCharsets.UTF_8)), null,
                (res, err) -> nullFutureErr.set(err));
        assertThat(nullFutureErr.get())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("null CompletableFuture");

        // 解包环保护
        CompletionException[] holder = new CompletionException[1];
        ExecutionException e1 = new ExecutionException("e1", null) {
            @Override
            public synchronized Throwable getCause() {
                return holder[0];
            }
        };
        CompletionException c1 = new CompletionException("c1", e1);
        holder[0] = c1;
        assertThat(ListenerExceptionUnwrapper.unwrap(c1)).isSameAs(e1);

        // 解包 InvocationTargetException
        IllegalArgumentException leaf = new IllegalArgumentException("leaf");
        assertThat(ListenerExceptionUnwrapper.unwrap(new InvocationTargetException(leaf))).isSameAs(leaf);
    }

    @Test
    void shouldFailFastOnInvalidMethodSignatures() {
        InvalidHandlers target = new InvalidHandlers();

        assertFailFast(target, "nonVoidCoreListener", ListenerInvocationMode.CORE_LISTENER);
        assertFailFast(target, "boxedVoidListener", ListenerInvocationMode.CORE_LISTENER);
        assertFailFast(target, "asyncStringListener", ListenerInvocationMode.CORE_LISTENER);
        assertFailFast(target, "rawFutureListener", ListenerInvocationMode.CORE_LISTENER);
        assertFailFast(target, "nonCompletableFutureResponder", ListenerInvocationMode.CORE_RESPONDER);
        assertFailFast(target, "twoPayloads", ListenerInvocationMode.CORE_LISTENER);
        assertFailFast(target, "coreWithJsMeta", ListenerInvocationMode.CORE_LISTENER);
        assertFailFast(target, "coreWithAck", ListenerInvocationMode.CORE_RESPONDER);
        assertFailFast(target, "jsAutoWithAck", ListenerInvocationMode.JETSTREAM_AUTO);
        assertFailFast(target, "jsManualNonVoid", ListenerInvocationMode.JETSTREAM_MANUAL);
        assertFailFast(target, "jsManualWithoutAckOrMessage", ListenerInvocationMode.JETSTREAM_MANUAL);
        assertFailFast(target, "duplicateParamAnnotations", ListenerInvocationMode.CORE_LISTENER);
        assertFailFast(target, "nonStringSubject", ListenerInvocationMode.CORE_LISTENER);
        assertFailFast(target, "nonStringHeader", ListenerInvocationMode.CORE_LISTENER);
        assertFailFast(target, "blankHeaderName", ListenerInvocationMode.CORE_LISTENER);

        // 合法的 JetStream MANUAL 模式（ack 或仅 Message）应通过校验
        ValidHandlers valid = new ValidHandlers();
        NatsListenerMethodInvoker manual = new NatsListenerMethodInvoker(
                valid, findMethod(ValidHandlers.class, "onJetStreamManual"), ValidHandlers.class,
                ListenerInvocationMode.JETSTREAM_MANUAL, codec, s -> s);
        assertThat(manual.hasJetStreamAcknowledgment()).isTrue();
        assertThat(manual.hasRawMessage()).isFalse();

        NatsListenerMethodInvoker manualRaw = new NatsListenerMethodInvoker(
                valid, findMethod(ValidHandlers.class, "onJetStreamManualRawOnly"), ValidHandlers.class,
                ListenerInvocationMode.JETSTREAM_MANUAL, codec, s -> s);
        assertThat(manualRaw.hasJetStreamAcknowledgment()).isFalse();
        assertThat(manualRaw.hasRawMessage()).isTrue();
    }

    @Test
    void shouldRouteArgumentResolutionFailureSeparatelyWhenCallbackProvided() {
        ValidHandlers target = new ValidHandlers();
        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                target, findMethod(ValidHandlers.class, "onGenericList"), ValidHandlers.class,
                ListenerInvocationMode.CORE_LISTENER, codec, s -> s);

        Message badMessage = mockMessage("orders.created", null, "not-json".getBytes(StandardCharsets.UTF_8));
        AtomicBoolean outcomeCalled = new AtomicBoolean(false);
        AtomicReference<Throwable> argFailureRef = new AtomicReference<>();

        CompletableFuture<?> future = invoker.invoke(
                badMessage,
                null,
                (res, err) -> outcomeCalled.set(true),
                argFailureRef::set);

        assertThat(future).isNull();
        assertThat(outcomeCalled).isFalse();
        assertThat(argFailureRef.get()).isInstanceOf(NatsSerializationException.class);

        // 未传回调时保持既有行为：回落到 outcomeConsumer
        AtomicReference<Throwable> outcomeErrorRef = new AtomicReference<>();
        invoker.invoke(badMessage, null, (res, err) -> outcomeErrorRef.set(err), null);
        assertThat(outcomeErrorRef.get()).isInstanceOf(NatsSerializationException.class);
    }

    private void assertFailFast(Object target, String methodName, ListenerInvocationMode mode) {
        Method method = findMethod(target.getClass(), methodName);
        assertThatThrownBy(() -> new NatsListenerMethodInvoker(
                target, method, target.getClass(), mode, codec, s -> s))
                .as("Expected NatsConfigurationException for %s in mode %s", methodName, mode)
                .isInstanceOf(NatsConfigurationException.class);
    }

    private static Object invokeAndUnwrap(
            NatsListenerMethodInvoker invoker,
            Message message,
            JetStreamAcknowledgment ack) {
        AtomicReference<Object> resultRef = new AtomicReference<>();
        AtomicReference<Throwable> errorRef = new AtomicReference<>();
        invoker.invoke(message, ack, (res, err) -> {
            resultRef.set(res);
            errorRef.set(err);
        });
        if (errorRef.get() != null) {
            throw new AssertionError("Unexpected invocation failure", errorRef.get());
        }
        return resultRef.get();
    }

    private static Method findMethod(Class<?> type, String name) {
        for (Method method : ReflectionUtils.getDeclaredMethods(type)) {
            if (method.getName().equals(name)) {
                return method;
            }
        }
        throw new IllegalArgumentException("Method not found: " + name);
    }

    private static Message mockMessage(String subject, Headers headers, byte[] data) {
        Message message = mock(Message.class);
        when(message.getSubject()).thenReturn(subject);
        when(message.getHeaders()).thenReturn(headers);
        when(message.hasHeaders()).thenReturn(headers != null && !headers.isEmpty());
        when(message.getData()).thenReturn(data);
        return message;
    }
}
