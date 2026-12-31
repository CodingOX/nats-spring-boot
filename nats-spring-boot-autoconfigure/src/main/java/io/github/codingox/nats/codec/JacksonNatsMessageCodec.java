// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.codec;

import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.type.TypeFactory;
import io.github.codingox.nats.exception.NatsSerializationException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.ResolvableType;
import org.springframework.lang.Nullable;

/**
 * 基于 Jackson 2.x 的 {@link NatsMessageCodec} 默认实现。
 * <p>
 * 优先复用 Spring 容器中已有的 {@link ObjectMapper} Bean；若容器内不存在（例如未引入
 * {@code spring-web} 的纯非 Web 应用），则内部自建支持 SPI 自动发现模块（jsr310 / jdk8 /
 * parameter-names 等）的 {@link JsonMapper}，且绝不将其注册为容器全局 Bean。
 */
public class JacksonNatsMessageCodec implements NatsMessageCodec {

    private static final byte[] EMPTY_BYTES = new byte[0];

    private final ObjectMapper objectMapper;

    /**
     * 通过 {@link ObjectProvider#getIfUnique()} 懒解析容器 {@link ObjectMapper}：
     * 存在唯一（或带 {@code @Primary}）Bean 时直接复用；无可用或存在多实例歧义时安全回退至内部自建实例。
     */
    public JacksonNatsMessageCodec(ObjectProvider<ObjectMapper> objectMapperProvider) {
        ObjectMapper existing = objectMapperProvider != null ? objectMapperProvider.getIfUnique() : null;
        this.objectMapper = existing != null ? existing : createDefaultObjectMapper();
    }

    /**
     * 使用指定的 {@link ObjectMapper} 实例构造编解码器。
     */
    public JacksonNatsMessageCodec(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper != null ? objectMapper : createDefaultObjectMapper();
    }

    /**
     * 内部自建 {@link JsonMapper} 时对齐 Spring Boot 默认行为：
     * 禁用未知字段报错与时间戳序列化，确保与 Web 服务之间消息演进与 ISO-8601 时间格式一致。
     */
    private static ObjectMapper createDefaultObjectMapper() {
        return JsonMapper.builder()
                .findAndAddModules()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();
    }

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
        try {
            return objectMapper.writeValueAsBytes(payload);
        } catch (Exception ex) {
            throw new NatsSerializationException(
                    "使用 Jackson 编码类型 " + payload.getClass().getName() + " 失败: " + ex.getMessage(), ex);
        }
    }

    @Override
    @Nullable
    public Object decode(byte[] data, ResolvableType targetType) {
        if (targetType == null || targetType == ResolvableType.NONE) {
            throw new NatsSerializationException("目标反序列化类型 targetType 不能为空或 ResolvableType.NONE");
        }
        byte[] safeData = data != null ? data : EMPTY_BYTES;
        Class<?> rawClass = targetType.resolve();
        if (rawClass == byte[].class) {
            return safeData;
        }
        if (rawClass == String.class) {
            return new String(safeData, StandardCharsets.UTF_8);
        }
        if (safeData.length == 0) {
            throw new NatsSerializationException(
                    "消息载荷为空字节数组，无法反序列化为目标类型 " + targetType);
        }
        try {
            JavaType javaType = toJavaType(targetType, objectMapper.getTypeFactory());
            return objectMapper.readValue(safeData, javaType);
        } catch (NatsSerializationException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new NatsSerializationException(
                    "使用 Jackson 反序列化为目标类型 " + targetType + " 失败: " + ex.getMessage(), ex);
        }
    }

    /**
     * 递归将 Spring {@link ResolvableType} 转换为 Jackson {@link JavaType}，
     * 完整保留泛型父类/接口继承链中的类型变量绑定上下文，同时正确处理原始类型、数组、通配符与自引用递归泛型。
     */
    private static JavaType toJavaType(ResolvableType resolvableType, TypeFactory typeFactory) {
        return toJavaType(resolvableType, typeFactory, new HashSet<>());
    }

    private static JavaType toJavaType(
            ResolvableType resolvableType,
            TypeFactory typeFactory,
            Set<Type> visiting) {
        if (resolvableType == null || resolvableType == ResolvableType.NONE) {
            return typeFactory.constructType(Object.class);
        }
        Type currentType = resolvableType.getType();
        // 已是具体 Class（含原始类型与普通数组），直接交由 TypeFactory 构造，避免 raw 自引用类型无限递归
        if (currentType instanceof Class<?> clazz) {
            return typeFactory.constructType(clazz);
        }
        Class<?> resolved = resolvableType.resolve();
        // 当前递归路径上检测到环（如未绑定的自引用 TypeVariable: T extends Comparable<T>），回退为解析后的原始类
        if (currentType != null && !visiting.add(currentType)) {
            return typeFactory.constructType(resolved != null ? resolved : Object.class);
        }
        try {
            if (resolvableType.isArray()) {
                JavaType componentType = toJavaType(resolvableType.getComponentType(), typeFactory, visiting);
                return typeFactory.constructArrayType(componentType);
            }
            if (resolved == null) {
                return typeFactory.constructType(Object.class);
            }
            if (resolvableType.hasGenerics()) {
                ResolvableType[] generics = resolvableType.getGenerics();
                JavaType[] argTypes = new JavaType[generics.length];
                for (int i = 0; i < generics.length; i++) {
                    argTypes[i] = toJavaType(generics[i], typeFactory, visiting);
                }
                return typeFactory.constructParametricType(resolved, argTypes);
            }
            return typeFactory.constructType(resolved);
        } finally {
            if (currentType != null) {
                visiting.remove(currentType);
            }
        }
    }
}
