// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.codec;

import org.springframework.core.ResolvableType;
import org.springframework.lang.Nullable;

/**
 * NATS 消息载荷编解码扩展点。
 * <p>
 * 接口刻意不依赖任何第三方序列化库类型（如 Jackson 2/3 的 TypeReference），
 * 统一通过 Spring {@link ResolvableType} 承载完整泛型信息，便于未来平滑演进至 Spring Boot 4 / Jackson 3。
 */
public interface NatsMessageCodec {

    /**
     * 将业务对象编码为字节数组。
     * <p>
     * 约定：{@code null} 编码为空数组；{@code byte[]} 原样返回；{@code String} 按 UTF-8 编码。
     */
    byte[] encode(@Nullable Object payload);

    /**
     * 将字节数组解码为目标泛型类型。
     * <p>
     * 约定：{@code byte[]} 原样返回；{@code String} 按 UTF-8 解码；
     * 编解码失败应抛出 {@link io.github.codingox.nats.exception.NatsSerializationException}。
     */
    @Nullable
    Object decode(byte[] data, ResolvableType targetType);
}
