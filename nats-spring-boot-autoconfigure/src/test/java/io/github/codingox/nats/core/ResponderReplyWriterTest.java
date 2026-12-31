// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import java.nio.charset.StandardCharsets;
import java.util.List;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.codingox.nats.codec.JacksonNatsMessageCodec;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.NatsSerializationException;
import io.nats.client.Connection;
import io.nats.client.Message;
import io.nats.client.impl.Headers;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * {@link DefaultResponderErrorHandler} 与 {@link ResponderReplyWriter} 单元测试。
 */
class ResponderReplyWriterTest {

    private final NatsMessageCodec codec = new JacksonNatsMessageCodec(new ObjectMapper());

    @Test
    void shouldMapDefaultErrorsRespectingIncludeErrorMessage() {
        Message req = mock(Message.class);

        DefaultResponderErrorHandler hidden = new DefaultResponderErrorHandler(false);
        ResponderError serErr = hidden.handleError("orders.get", req, new NatsSerializationException("bad json secret"));
        assertThat(serErr.errorCode()).isEqualTo(ResponderError.CODE_INVALID_REQUEST);
        assertThat(serErr.errorMessage()).isEqualTo("Invalid request");

        ResponderError sysErr = hidden.handleError("orders.get", req, new RuntimeException("sql stack leak"));
        assertThat(sysErr.errorCode()).isEqualTo(ResponderError.CODE_INTERNAL_ERROR);
        assertThat(sysErr.errorMessage()).isEqualTo("Internal error");

        DefaultResponderErrorHandler exposed = new DefaultResponderErrorHandler(true);
        assertThat(exposed.handleError("orders.get", req, new IllegalArgumentException("参数错误")).errorMessage())
                .isEqualTo("参数错误");
        assertThat(exposed.handleError("orders.get", req, new RuntimeException("下游超时")).errorMessage())
                .isEqualTo("下游超时");
    }

    @Test
    void shouldWriteSuccessNullOverloadedAndChineseErrorWithSafeExtraHeaders() {
        Connection conn = mock(Connection.class);
        ResponderErrorHandler handler = (subject, message, cause) -> new ResponderError(
                "BIZ_FAILED",
                "账户余额不足",
                new Headers()
                        .add("X-Trace-Id", "tr-1")
                        .add("x-error-code", "SPOOFED")
                        .add("Content-Type", "text/plain; charset=utf-8"));
        ResponderReplyWriter writer = new ResponderReplyWriter(conn, codec, handler);
        Message req = mock(Message.class);

        // 1) null 成功响应发送空字节数组且无 Headers
        writer.writeSuccess("_INBOX.1", null);
        verify(conn).publish("_INBOX.1", new byte[0]);

        // 2) 过载响应
        writer.writeOverloaded("_INBOX.2");
        ArgumentCaptor<Headers> overloadHeaders = ArgumentCaptor.forClass(Headers.class);
        ArgumentCaptor<byte[]> overloadBody = ArgumentCaptor.forClass(byte[].class);
        verify(conn).publish(eq("_INBOX.2"), overloadHeaders.capture(), overloadBody.capture());
        assertThat(overloadHeaders.getValue().getFirst(ResponderError.HEADER_ERROR_CODE))
                .isEqualTo(ResponderError.CODE_SERVICE_UNAVAILABLE);
        assertThat(overloadHeaders.getValue().getFirst(ResponderError.HEADER_CONTENT_TYPE))
                .isEqualTo(ResponderError.ERROR_CONTENT_TYPE);
        assertThat(new String(overloadBody.getValue(), StandardCharsets.UTF_8)).isEqualTo("Service overloaded");

        // 3) 中文错误回包 + extraHeaders（禁止覆盖 X-Error-Code）
        writer.writeError("orders.pay", req, "_INBOX.3", new RuntimeException("boom"));
        ArgumentCaptor<Headers> errHeaders = ArgumentCaptor.forClass(Headers.class);
        ArgumentCaptor<byte[]> errBody = ArgumentCaptor.forClass(byte[].class);
        verify(conn).publish(eq("_INBOX.3"), errHeaders.capture(), errBody.capture());
        assertThat(errHeaders.getValue().getFirst("X-Trace-Id")).isEqualTo("tr-1");
        assertThat(errHeaders.getValue().getFirst(ResponderError.HEADER_ERROR_CODE)).isEqualTo("BIZ_FAILED");
        assertThat(errHeaders.getValue().getIgnoreCase(ResponderError.HEADER_ERROR_CODE))
                .containsExactly("BIZ_FAILED");
        assertThat(new String(errBody.getValue(), StandardCharsets.UTF_8)).isEqualTo("账户余额不足");
    }

    @Test
    void shouldFallbackToPureAsciiInternalErrorWhenHandlerFailsOrReturnsNullOrIllegalExtraHeaders() {
        Message req = mock(Message.class);

        // 1) handler 抛出异常
        Connection conn1 = mock(Connection.class);
        ResponderReplyWriter throwingWriter = new ResponderReplyWriter(conn1, codec, (s, m, c) -> {
            throw new IllegalStateException("handler exploded");
        });
        throwingWriter.writeError("a.b", req, "_INBOX.1", new RuntimeException("orig"));
        assertFallbackReply(conn1, "_INBOX.1");

        // 2) handler 返回 null
        Connection conn2 = mock(Connection.class);
        ResponderReplyWriter nullWriter = new ResponderReplyWriter(conn2, codec, (s, m, c) -> null);
        nullWriter.writeError("a.b", req, "_INBOX.2", new RuntimeException("orig"));
        assertFallbackReply(conn2, "_INBOX.2");

        // 3) extraHeaders 包含中文/控制字符（非法 ASCII）
        Connection conn3 = mock(Connection.class);
        ResponderErrorHandler illegalHeaderHandler = (s, m, c) -> {
            Headers bad = new Headers();
            bad.add("X-Note", "中文非法头");
            return new ResponderError("BIZ_ERR", "业务失败", bad);
        };
        ResponderReplyWriter illegalHeaderWriter = new ResponderReplyWriter(conn3, codec, illegalHeaderHandler);
        illegalHeaderWriter.writeError("a.b", req, "_INBOX.3", new RuntimeException("orig"));
        assertFallbackReply(conn3, "_INBOX.3");

        // 4) 首次 connection.publish 抛 IllegalArgumentException 时二次兜底
        Connection conn4 = mock(Connection.class);
        doThrow(new IllegalArgumentException("invalid header value"))
                .doNothing()
                .when(conn4).publish(eq("_INBOX.4"), any(Headers.class), any(byte[].class));
        ResponderReplyWriter publishFailWriter = new ResponderReplyWriter(
                conn4, codec, (s, m, c) -> ResponderError.of("CUSTOM", "custom msg"));
        publishFailWriter.writeError("a.b", req, "_INBOX.4", new RuntimeException("orig"));
        ArgumentCaptor<Headers> headersCaptor = ArgumentCaptor.forClass(Headers.class);
        ArgumentCaptor<byte[]> bodyCaptor = ArgumentCaptor.forClass(byte[].class);
        verify(conn4, times(2)).publish(eq("_INBOX.4"), headersCaptor.capture(), bodyCaptor.capture());
        List<Headers> allHeaders = headersCaptor.getAllValues();
        assertThat(allHeaders.get(1).getFirst(ResponderError.HEADER_ERROR_CODE))
                .isEqualTo(ResponderError.CODE_INTERNAL_ERROR);
        assertThat(new String(bodyCaptor.getAllValues().get(1), StandardCharsets.UTF_8))
                .isEqualTo("Internal error");
    }

    @Test
    void shouldRestoreDefaultContentTypeWhenExtraHeadersContainsEmptyContentTypeList() throws Exception {
        Connection conn = mock(Connection.class);
        Headers extra = new Headers();
        // 通过反射注入空值列表模拟自定义 Headers 含 Content-Type: [] 边界
        java.lang.reflect.Field valuesField = Headers.class.getDeclaredField("valuesMap");
        valuesField.setAccessible(true);
        @SuppressWarnings("unchecked")
        java.util.Map<String, List<String>> map = (java.util.Map<String, List<String>>) valuesField.get(extra);
        map.put(ResponderError.HEADER_CONTENT_TYPE, List.of());

        ResponderReplyWriter writer = new ResponderReplyWriter(
                conn, codec, (s, m, c) -> new ResponderError("BIZ_ERR", "失败", extra));
        writer.writeError("orders.x", mock(Message.class), "_INBOX.ct", new RuntimeException("boom"));

        ArgumentCaptor<Headers> headersCaptor = ArgumentCaptor.forClass(Headers.class);
        verify(conn).publish(eq("_INBOX.ct"), headersCaptor.capture(), any(byte[].class));
        assertThat(headersCaptor.getValue().getFirst(ResponderError.HEADER_CONTENT_TYPE))
                .isEqualTo(ResponderError.ERROR_CONTENT_TYPE);
    }

    private static void assertFallbackReply(Connection conn, String replyTo) {
        ArgumentCaptor<Headers> headersCaptor = ArgumentCaptor.forClass(Headers.class);
        ArgumentCaptor<byte[]> bodyCaptor = ArgumentCaptor.forClass(byte[].class);
        verify(conn).publish(eq(replyTo), headersCaptor.capture(), bodyCaptor.capture());
        Headers headers = headersCaptor.getValue();
        assertThat(headers.getFirst(ResponderError.HEADER_ERROR_CODE))
                .isEqualTo(ResponderError.CODE_INTERNAL_ERROR);
        assertThat(headers.getFirst(ResponderError.HEADER_CONTENT_TYPE))
                .isEqualTo(ResponderError.ERROR_CONTENT_TYPE);
        assertThat(new String(bodyCaptor.getValue(), StandardCharsets.UTF_8))
                .isEqualTo("Internal error");
    }
}
