// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.codec;

import java.nio.charset.StandardCharsets;

import io.github.codingox.nats.exception.NatsSerializationException;
import org.springframework.core.ResolvableType;
import org.springframework.lang.Nullable;

/**
 * 零第三方序列化依赖的兜底 {@link NatsMessageCodec} 实现。
 * <p>
 * 仅支持 {@code null}、{@code byte[]} 原样透传与 {@code String} UTF-8 编解码；
 * 当类路径缺失 Jackson 且未提供自定义 {@link NatsMessageCodec} Bean 时自动降级生效。
 */
public class DefaultNatsMessageCodec implements NatsMessageCodec {

    private static final byte[] EMPTY_BYTES = new byte[0];

    @Override
    public byte[] encode(@Nullable Object payload) {
        if (payload == null) {
            return EMPTY_BYTES;
        }
        if (payload instanceof byte[] bytes) {
            return bytes;
        }
        if (payload instanceof String text) {
            return text.getBytes(StandardCharsets.UTF_8);
        }
        throw new NatsSerializationException(
                "DefaultNatsMessageCodec 仅支持 byte[] 和 String 类型，无法编码 "
                        + payload.getClass().getName()
                        + "；请引入 jackson-databind 或注册自定义 NatsMessageCodec Bean。");
    }

    @Override
    @Nullable
    public Object decode(byte[] data, ResolvableType targetType) {
        if (targetType == null) {
            throw new NatsSerializationException("目标反序列化类型 targetType 不能为空");
        }
        byte[] safeData = data != null ? data : EMPTY_BYTES;
        Class<?> rawClass = targetType.resolve();
        if (rawClass == byte[].class) {
            return safeData;
        }
        if (rawClass == String.class) {
            return new String(safeData, StandardCharsets.UTF_8);
        }
        throw new NatsSerializationException(
                "DefaultNatsMessageCodec 仅支持 byte[] 和 String 类型，无法解码为 "
                        + targetType
                        + "；请引入 jackson-databind 或注册自定义 NatsMessageCodec Bean。");
    }
}
