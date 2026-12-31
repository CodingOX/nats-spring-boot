// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.codec;

import java.nio.charset.StandardCharsets;

import io.github.codingox.nats.exception.NatsSerializationException;
import org.junit.jupiter.api.Test;
import org.springframework.core.ResolvableType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link DefaultNatsMessageCodec} 编解码契约测试。
 */
class DefaultNatsMessageCodecTest {

    private final NatsMessageCodec codec = new DefaultNatsMessageCodec();

    record SampleOrder(String orderId, int quantity) {
    }

    @Test
    void shouldEncodeNullByteArrayAndString() {
        assertThat(codec.encode(null)).isEmpty();

        byte[] raw = new byte[]{1, 2, 3, 4};
        assertThat(codec.encode(raw)).isSameAs(raw);

        byte[] utf8 = codec.encode("订单已创建");
        assertThat(utf8).isEqualTo("订单已创建".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void shouldDecodeByteArrayAndString() {
        byte[] raw = new byte[]{9, 8, 7};
        assertThat(codec.decode(raw, ResolvableType.forClass(byte[].class))).isSameAs(raw);

        byte[] utf8 = "你好 NATS".getBytes(StandardCharsets.UTF_8);
        assertThat(codec.decode(utf8, ResolvableType.forClass(String.class))).isEqualTo("你好 NATS");
    }

    @Test
    void shouldRejectUnsupportedTypesWithClearMessage() {
        SampleOrder order = new SampleOrder("ORD-1", 2);

        assertThatThrownBy(() -> codec.encode(order))
                .isInstanceOf(NatsSerializationException.class)
                .hasMessageContaining("DefaultNatsMessageCodec")
                .hasMessageContaining("SampleOrder");

        byte[] jsonBytes = "{\"orderId\":\"ORD-1\",\"quantity\":2}".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> codec.decode(jsonBytes, ResolvableType.forClass(SampleOrder.class)))
                .isInstanceOf(NatsSerializationException.class)
                .hasMessageContaining("DefaultNatsMessageCodec")
                .hasMessageContaining("SampleOrder");
    }
}
