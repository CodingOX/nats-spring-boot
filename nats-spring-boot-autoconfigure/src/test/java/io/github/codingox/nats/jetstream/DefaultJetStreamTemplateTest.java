// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.JetStreamException;
import io.github.codingox.nats.exception.NatsSerializationException;
import io.nats.client.JetStream;
import io.nats.client.JetStreamApiException;
import io.nats.client.PublishOptions;
import io.nats.client.api.PublishAck;
import io.nats.client.impl.Headers;
import io.nats.client.support.NatsJetStreamConstants;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link DefaultJetStreamTemplate} 单元测试。
 */
class DefaultJetStreamTemplateTest {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(5);

    private final JetStream jetStream = mock(JetStream.class);
    private final NatsMessageCodec codec = mock(NatsMessageCodec.class);
    private final DefaultJetStreamTemplate template =
            new DefaultJetStreamTemplate(jetStream, codec, DEFAULT_TIMEOUT);

    @Test
    void constructorRejectsInvalidArguments() {
        assertThatThrownBy(() -> new DefaultJetStreamTemplate(null, codec, DEFAULT_TIMEOUT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DefaultJetStreamTemplate(jetStream, null, DEFAULT_TIMEOUT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DefaultJetStreamTemplate(jetStream, codec, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DefaultJetStreamTemplate(jetStream, codec, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DefaultJetStreamTemplate(jetStream, codec, Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void publishAppliesDefaultTimeoutWhenOptionsIsNull() throws Exception {
        byte[] data = "hello".getBytes(StandardCharsets.UTF_8);
        PublishAck expectedAck = mock(PublishAck.class);
        when(codec.encode("hello")).thenReturn(data);
        when(jetStream.publish(eq("order.created"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(expectedAck);

        PublishAck ack = template.publish("order.created", "hello");

        assertThat(ack).isSameAs(expectedAck);
        ArgumentCaptor<PublishOptions> optionsCaptor = ArgumentCaptor.forClass(PublishOptions.class);
        verify(jetStream).publish(eq("order.created"), isNull(), eq(data), optionsCaptor.capture());
        assertThat(optionsCaptor.getValue().getStreamTimeout()).isEqualTo(DEFAULT_TIMEOUT);
    }

    @Test
    void publishWithMessageIdSetsMessageIdAndDefaultTimeout() throws Exception {
        byte[] data = "payload".getBytes(StandardCharsets.UTF_8);
        PublishAck expectedAck = mock(PublishAck.class);
        when(codec.encode("payload")).thenReturn(data);
        when(jetStream.publish(eq("order.created"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(expectedAck);

        PublishAck ack = template.publish("order.created", "payload", "msg-123");

        assertThat(ack).isSameAs(expectedAck);
        ArgumentCaptor<PublishOptions> optionsCaptor = ArgumentCaptor.forClass(PublishOptions.class);
        verify(jetStream).publish(eq("order.created"), isNull(), eq(data), optionsCaptor.capture());
        assertThat(optionsCaptor.getValue().getMessageId()).isEqualTo("msg-123");
        assertThat(optionsCaptor.getValue().getStreamTimeout()).isEqualTo(DEFAULT_TIMEOUT);
    }

    @Test
    void publishPassesCallerPublishOptionsInstanceAsIs() throws Exception {
        byte[] data = "payload".getBytes(StandardCharsets.UTF_8);
        PublishAck expectedAck = mock(PublishAck.class);
        // 显式构建空 PublishOptions（携带 jnats 默认 2s streamTimeout），必须原样透传
        PublishOptions callerOptions = PublishOptions.builder().build();
        when(codec.encode("payload")).thenReturn(data);
        when(jetStream.publish(eq("order.created"), isNull(), eq(data), eq(callerOptions)))
                .thenReturn(expectedAck);

        PublishAck ack = template.publish("order.created", "payload", null, callerOptions);

        assertThat(ack).isSameAs(expectedAck);
        ArgumentCaptor<PublishOptions> optionsCaptor = ArgumentCaptor.forClass(PublishOptions.class);
        verify(jetStream).publish(eq("order.created"), isNull(), eq(data), optionsCaptor.capture());
        assertThat(optionsCaptor.getValue()).isSameAs(callerOptions);
    }

    @Test
    void publishRejectsConflictingMessageIdHeaderRegardlessOfCaseOrValue() {
        Headers exact = new Headers().put(NatsJetStreamConstants.MSG_ID_HDR, "same-id");
        Headers lower = new Headers().put("nats-msg-id", "other-id");
        PublishOptions options = PublishOptions.builder().messageId("same-id").build();

        assertThatThrownBy(() -> template.publish("order.created", "p", exact, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(NatsJetStreamConstants.MSG_ID_HDR);
        assertThatThrownBy(() -> template.publish("order.created", "p", lower, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(NatsJetStreamConstants.MSG_ID_HDR);
        assertThatThrownBy(() -> template.publishAsync("order.created", "p", exact, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(NatsJetStreamConstants.MSG_ID_HDR);
        assertThatThrownBy(() -> template.publishAsync("order.created", "p", lower, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(NatsJetStreamConstants.MSG_ID_HDR);
        verifyNoInteractions(jetStream, codec);
    }

    @Test
    void publishAndPublishAsyncRejectBlankMessageIdAndInvalidSubject() {
        assertThatThrownBy(() -> template.publish("order.created", "p", "   "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> template.publish("order.created", "p", null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> template.publishAsync("order.created", "p", ""))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> template.publish("order.*", "p"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> template.publish("order.>", "p"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> template.publishAsync("order.*", "p"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> template.publishAsync("", "p"))
                .isInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(jetStream, codec);
    }

    @Test
    void publishDeepCopiesHeadersToPreventBidirectionalPollution() throws Exception {
        byte[] data = "payload".getBytes(StandardCharsets.UTF_8);
        PublishAck expectedAck = mock(PublishAck.class);
        Headers callerHeaders = new Headers();
        callerHeaders.add("X-Trace", "t1");

        AtomicReference<Headers> capturedHeaders = new AtomicReference<>();
        when(codec.encode("payload")).thenReturn(data);
        when(jetStream.publish(eq("order.created"), any(Headers.class), eq(data), any(PublishOptions.class)))
                .thenAnswer(invocation -> {
                    Headers passed = invocation.getArgument(1);
                    capturedHeaders.set(passed);
                    // 模拟调用方在底层发送过程中篡改原始 Headers（含向已有 key add 新值）
                    callerHeaders.add("X-Trace", "caller-mutated");
                    callerHeaders.put("X-Caller", "only-caller");
                    // 模拟 jnats mergePublishOptions 原地修改传入副本
                    passed.add("X-Trace", "jnats-mutated");
                    passed.put(NatsJetStreamConstants.MSG_ID_HDR, "injected-by-jnats");
                    return expectedAck;
                });

        template.publish("order.created", "payload", callerHeaders, null);

        Headers sent = capturedHeaders.get();
        assertThat(sent).isNotSameAs(callerHeaders);
        assertThat(sent.get("X-Trace")).containsExactly("t1", "jnats-mutated");
        assertThat(sent.containsKey("X-Caller")).isFalse();
        assertThat(callerHeaders.get("X-Trace")).containsExactly("t1", "caller-mutated");
        assertThat(callerHeaders.containsKey(NatsJetStreamConstants.MSG_ID_HDR)).isFalse();
    }

    @Test
    void publishWrapsIoAndApiExceptionsIntoJetStreamException() throws Exception {
        byte[] data = "p".getBytes(StandardCharsets.UTF_8);
        when(codec.encode("p")).thenReturn(data);
        when(jetStream.publish(eq("order.io"), isNull(), eq(data), any(PublishOptions.class)))
                .thenThrow(new IOException("network down"));
        when(jetStream.publish(eq("order.api"), isNull(), eq(data), any(PublishOptions.class)))
                .thenThrow(mock(JetStreamApiException.class));

        assertThatThrownBy(() -> template.publish("order.io", "p"))
                .isInstanceOf(JetStreamException.class)
                .hasCauseInstanceOf(IOException.class);
        assertThatThrownBy(() -> template.publish("order.api", "p"))
                .isInstanceOf(JetStreamException.class)
                .hasCauseInstanceOf(JetStreamApiException.class);
    }

    @Test
    void publishAsyncPropagatesSerializationExceptionSynchronously() {
        when(codec.encode("bad")).thenThrow(new NatsSerializationException("encode failed"));

        assertThatThrownBy(() -> template.publishAsync("order.created", "bad"))
                .isInstanceOf(NatsSerializationException.class);
        verifyNoInteractions(jetStream);
    }

    @Test
    void publishAsyncSupportsOverloadsAndPassesCallerOptionsAsIs() {
        byte[] data = "p".getBytes(StandardCharsets.UTF_8);
        PublishAck ack = mock(PublishAck.class);
        PublishOptions callerOptions = PublishOptions.builder().build();
        when(codec.encode("p")).thenReturn(data);
        when(jetStream.publishAsync(eq("order.a"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(CompletableFuture.completedFuture(ack));
        when(jetStream.publishAsync(eq("order.b"), isNull(), eq(data), eq(callerOptions)))
                .thenReturn(CompletableFuture.completedFuture(ack));

        assertThat(template.publishAsync("order.a", "p").join()).isSameAs(ack);
        assertThat(template.publishAsync("order.a", "p", "id-1").join()).isSameAs(ack);
        assertThat(template.publishAsync("order.b", "p", null, callerOptions).join()).isSameAs(ack);

        ArgumentCaptor<PublishOptions> captor = ArgumentCaptor.forClass(PublishOptions.class);
        verify(jetStream, org.mockito.Mockito.times(2))
                .publishAsync(eq("order.a"), isNull(), eq(data), captor.capture());
        List<PublishOptions> captured = captor.getAllValues();
        assertThat(captured.get(0).getStreamTimeout()).isEqualTo(DEFAULT_TIMEOUT);
        assertThat(captured.get(1).getMessageId()).isEqualTo("id-1");
        assertThat(captured.get(1).getStreamTimeout()).isEqualTo(DEFAULT_TIMEOUT);

        ArgumentCaptor<PublishOptions> bCaptor = ArgumentCaptor.forClass(PublishOptions.class);
        verify(jetStream).publishAsync(eq("order.b"), isNull(), eq(data), bCaptor.capture());
        assertThat(bCaptor.getValue()).isSameAs(callerOptions);
    }

    @Test
    void publishAsyncDeepCopiesHeaders() {
        byte[] data = "p".getBytes(StandardCharsets.UTF_8);
        Headers callerHeaders = new Headers().add("X-Env", "dev");
        PublishAck ack = mock(PublishAck.class);
        when(codec.encode("p")).thenReturn(data);
        when(jetStream.publishAsync(eq("order.created"), any(Headers.class), eq(data), any(PublishOptions.class)))
                .thenAnswer(inv -> {
                    Headers sent = inv.getArgument(1);
                    callerHeaders.add("X-Env", "mutated");
                    assertThat(sent.get("X-Env")).containsExactly("dev");
                    return CompletableFuture.completedFuture(ack);
                });

        assertThat(template.publishAsync("order.created", "p", callerHeaders, null).join()).isSameAs(ack);
    }

    @Test
    void publishAsyncTimesOutWithJetStreamExceptionAndCancelsRawFuture() {
        byte[] data = "p".getBytes(StandardCharsets.UTF_8);
        CompletableFuture<PublishAck> rawFuture = new CompletableFuture<>();
        PublishOptions shortTimeout = PublishOptions.builder().streamTimeout(Duration.ofMillis(60)).build();
        when(codec.encode("p")).thenReturn(data);
        when(jetStream.publishAsync(eq("order.slow"), isNull(), eq(data), eq(shortTimeout)))
                .thenReturn(rawFuture);

        CompletableFuture<PublishAck> result = template.publishAsync("order.slow", "p", null, shortTimeout);

        assertThatThrownBy(() -> result.get(2, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(JetStreamException.class)
                .cause()
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(rawFuture.isCancelled()).isTrue();
    }

    @Test
    void publishAsyncReturnsCompletedNullWhenJetStreamReturnsNull() {
        byte[] data = "p".getBytes(StandardCharsets.UTF_8);
        when(codec.encode("p")).thenReturn(data);
        when(jetStream.publishAsync(eq("order.null"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(null);

        CompletableFuture<PublishAck> result = template.publishAsync("order.null", "p");

        assertThat(result).isCompletedWithValue(null);
    }

    @Test
    void publishAsyncWrapsAsyncFailureIntoJetStreamExceptionAndPreservesNatsException() {
        byte[] data = "p".getBytes(StandardCharsets.UTF_8);
        when(codec.encode("p")).thenReturn(data);
        when(jetStream.publishAsync(eq("order.api"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(CompletableFuture.failedFuture(mock(JetStreamApiException.class)));
        when(jetStream.publishAsync(eq("order.io"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(CompletableFuture.failedFuture(new IOException("broken pipe")));
        NatsSerializationException serEx = new NatsSerializationException("ser");
        when(jetStream.publishAsync(eq("order.ser"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(CompletableFuture.failedFuture(serEx));

        assertThatThrownBy(() -> template.publishAsync("order.api", "p").join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(JetStreamException.class)
                .cause()
                .hasCauseInstanceOf(JetStreamApiException.class);
        assertThatThrownBy(() -> template.publishAsync("order.io", "p").join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(JetStreamException.class)
                .cause()
                .hasCauseInstanceOf(IOException.class);
        assertThatThrownBy(() -> template.publishAsync("order.ser", "p").join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(NatsSerializationException.class)
                .cause()
                .isSameAs(serEx);
    }

    @Test
    void publishAsyncUnwrapsExactRuntimeExceptionWrappingIoOrApiException() {
        byte[] data = "p".getBytes(StandardCharsets.UTF_8);
        IOException ioEx = new IOException("socket reset");
        JetStreamApiException apiEx = mock(JetStreamApiException.class);
        IllegalStateException otherRuntime = new IllegalStateException("business wrapper", ioEx);
        // 提前构造避免 Mockito stubbing 期间调用 mock.toString() 触发 UnfinishedStubbingException
        CompletableFuture<PublishAck> wrappedIo = CompletableFuture.failedFuture(new RuntimeException(ioEx));
        CompletableFuture<PublishAck> wrappedApi = CompletableFuture.failedFuture(new RuntimeException(apiEx));
        CompletableFuture<PublishAck> wrappedSub = CompletableFuture.failedFuture(otherRuntime);
        when(codec.encode("p")).thenReturn(data);
        when(jetStream.publishAsync(eq("order.wrap.io"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(wrappedIo);
        when(jetStream.publishAsync(eq("order.wrap.api"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(wrappedApi);
        when(jetStream.publishAsync(eq("order.wrap.sub"), isNull(), eq(data), any(PublishOptions.class)))
                .thenReturn(wrappedSub);

        assertThatThrownBy(() -> template.publishAsync("order.wrap.io", "p").join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(JetStreamException.class)
                .cause()
                .extracting(Throwable::getCause)
                .isSameAs(ioEx);
        assertThatThrownBy(() -> template.publishAsync("order.wrap.api", "p").join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(JetStreamException.class)
                .cause()
                .extracting(Throwable::getCause)
                .isSameAs(apiEx);
        // RuntimeException 子类不应被剥离，保留原异常作为 JetStreamException.cause
        assertThatThrownBy(() -> template.publishAsync("order.wrap.sub", "p").join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(JetStreamException.class)
                .cause()
                .extracting(Throwable::getCause)
                .isSameAs(otherRuntime);
    }

    @Test
    void publishIgnoresEmptyMessageIdHeaderListWithoutFalseConflict() throws Exception {
        byte[] data = "p".getBytes(StandardCharsets.UTF_8);
        PublishAck ack = mock(PublishAck.class);
        // 模拟存在 Nats-Msg-Id key 但值为空列表 [] 的 Headers（会被 copyHeaders 丢弃，不应误报冲突）
        Headers emptyMsgId = mock(Headers.class);
        when(emptyMsgId.containsKeyIgnoreCase(NatsJetStreamConstants.MSG_ID_HDR)).thenReturn(true);
        when(emptyMsgId.getIgnoreCase(NatsJetStreamConstants.MSG_ID_HDR)).thenReturn(List.of());
        PublishOptions options = PublishOptions.builder().messageId("real-id").build();
        when(codec.encode("p")).thenReturn(data);
        when(jetStream.publish(eq("order.created"), any(Headers.class), eq(data), eq(options)))
                .thenReturn(ack);

        assertThat(template.publish("order.created", "p", emptyMsgId, options)).isSameAs(ack);
    }

    @Test
    void publishAsyncHandlesHugeDurationWithoutOverflow() {
        byte[] data = "p".getBytes(StandardCharsets.UTF_8);
        PublishAck ack = mock(PublishAck.class);
        PublishOptions hugeTimeout = PublishOptions.builder().streamTimeout(Duration.ofDays(365_000)).build();
        when(codec.encode("p")).thenReturn(data);
        when(jetStream.publishAsync(eq("order.huge"), isNull(), eq(data), eq(hugeTimeout)))
                .thenReturn(CompletableFuture.completedFuture(ack));

        assertThat(template.publishAsync("order.huge", "p", null, hugeTimeout).join()).isSameAs(ack);
    }
}
