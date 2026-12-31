// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.codec;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.github.codingox.nats.exception.NatsSerializationException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.core.ResolvableType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link JacksonNatsMessageCodec} 编解码契约、泛型解析与 ObjectMapper 复用测试。
 */
class JacksonNatsMessageCodecTest {

    record OrderEvent(String orderId, Instant createdAt, Optional<String> remark) {
    }

    static class ImmutableValue {
        private final String itemName;
        private final int count;

        ImmutableValue(String itemName, int count) {
            this.itemName = itemName;
            this.count = count;
        }

        public String getItemName() {
            return itemName;
        }

        public int getCount() {
            return count;
        }
    }

    @Test
    void shouldPreserveNullByteArrayAndUtf8StringContract() {
        JacksonNatsMessageCodec codec = new JacksonNatsMessageCodec(emptyProvider());

        assertThat(codec.encode(null)).isEmpty();

        byte[] raw = new byte[]{10, 20, 30};
        assertThat(codec.encode(raw)).isSameAs(raw);
        assertThat(codec.decode(raw, ResolvableType.forClass(byte[].class))).isSameAs(raw);

        byte[] encodedString = codec.encode("纯文本消息");
        assertThat(encodedString).isEqualTo("纯文本消息".getBytes(StandardCharsets.UTF_8));
        assertThat(codec.decode(encodedString, ResolvableType.forClass(String.class))).isEqualTo("纯文本消息");
    }

    @Test
    void shouldEncodeAndDecodeComplexGenericsWithAutoDiscoveredModules() {
        JacksonNatsMessageCodec codec = new JacksonNatsMessageCodec(emptyProvider());

        OrderEvent event = new OrderEvent("ORD-2026", Instant.parse("2026-12-31T08:00:00Z"), Optional.of("VIP"));
        Map<String, List<OrderEvent>> payload = Map.of("batch-1", List.of(event));

        byte[] bytes = codec.encode(payload);
        String rawJson = new String(bytes, StandardCharsets.UTF_8);
        // 自建 JsonMapper 需与 Spring Boot 默认保持一致：时间按 ISO-8601 字符串输出而非数值时间戳
        assertThat(rawJson).contains("\"2026-12-31T08:00:00Z\"");

        ResolvableType mapType = ResolvableType.forType(new ParameterizedTypeReference<Map<String, List<OrderEvent>>>() {
        });

        @SuppressWarnings("unchecked")
        Map<String, List<OrderEvent>> decoded = (Map<String, List<OrderEvent>>) codec.decode(bytes, mapType);

        assertThat(decoded).containsKey("batch-1");
        assertThat(decoded.get("batch-1")).containsExactly(event);

        // 验证向后兼容：含未知额外 JSON 字段时不报错
        byte[] forwardCompatJson = """
                {"orderId":"ORD-2027","createdAt":"2026-12-31T09:00:00Z","remark":"OK","extraFutureField":"ignored"}
                """.getBytes(StandardCharsets.UTF_8);
        OrderEvent decodedCompat = (OrderEvent) codec.decode(
                forwardCompatJson, ResolvableType.forClass(OrderEvent.class));
        assertThat(decodedCompat).isNotNull();
        assertThat(decodedCompat.orderId()).isEqualTo("ORD-2027");
        assertThat(decodedCompat.createdAt()).isEqualTo(Instant.parse("2026-12-31T09:00:00Z"));

        // 验证 parameter-names 模块可反序列化非 Record 的单构造器不可变类
        byte[] valueBytes = codec.encode(new ImmutableValue("book", 3));
        ImmutableValue decodedValue = (ImmutableValue) codec.decode(
                valueBytes, ResolvableType.forClass(ImmutableValue.class));
        assertThat(decodedValue).isNotNull();
        assertThat(decodedValue.getItemName()).isEqualTo("book");
        assertThat(decodedValue.getCount()).isEqualTo(3);

        // 验证 ResolvableType.forClassWithGenerics 合成泛型类型
        byte[] listBytes = codec.encode(List.of(event));
        ResolvableType listType = ResolvableType.forClassWithGenerics(List.class, OrderEvent.class);
        @SuppressWarnings("unchecked")
        List<OrderEvent> decodedList = (List<OrderEvent>) codec.decode(listBytes, listType);
        assertThat(decodedList).containsExactly(event);
    }

    @Test
    void shouldPreferProvidedObjectMapperBeanWhenPresent() {
        ObjectMapper customMapper = new ObjectMapper()
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        JacksonNatsMessageCodec codec = new JacksonNatsMessageCodec(singleProvider(customMapper));

        byte[] encoded = codec.encode(new ImmutableValue("pen", 5));
        assertThat(new String(encoded, StandardCharsets.UTF_8)).contains("\"item_name\":\"pen\"");
    }

    @Test
    void shouldWrapCodecFailuresInNatsSerializationException() {
        JacksonNatsMessageCodec codec = new JacksonNatsMessageCodec(emptyProvider());

        // 不可序列化对象（无属性且无 getter 的空匿名对象）
        Object unserializable = new Object();
        assertThatThrownBy(() -> codec.encode(unserializable))
                .isInstanceOf(NatsSerializationException.class);

        // 非法 JSON
        assertThatThrownBy(() -> codec.decode("{broken-json".getBytes(StandardCharsets.UTF_8),
                ResolvableType.forClass(OrderEvent.class)))
                .isInstanceOf(NatsSerializationException.class);

        // 空字节数组反序列化为 DTO 必须失败
        assertThatThrownBy(() -> codec.decode(new byte[0], ResolvableType.forClass(OrderEvent.class)))
                .isInstanceOf(NatsSerializationException.class);
    }

    abstract static class BaseHandler<T> {
        void handle(T payload) {
        }

        void handleList(List<T> payloads) {
        }
    }

    static class ConcreteHandler extends BaseHandler<OrderEvent> {
    }

    static class RecursiveTypeHolder<T extends Comparable<T>> {
        void handleComparable(T value) {
        }
    }

    static class SelfReferentialNode<T extends SelfReferentialNode<T>> {
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(String label) {
            this.label = label;
        }

        void handleSelf(T node) {
        }
    }

    @Test
    void shouldHandleSelfReferentialGenericTypeVariablesWithoutStackOverflow() throws Exception {
        JacksonNatsMessageCodec codec = new JacksonNatsMessageCodec(emptyProvider());

        // 1) 未绑定自引用 TypeVariable: T extends SelfReferentialNode<T>
        Method selfMethod = SelfReferentialNode.class.getDeclaredMethod("handleSelf", SelfReferentialNode.class);
        ResolvableType selfType = ResolvableType.forMethodParameter(selfMethod, 0);
        Object decodedNode = codec.decode(
                "{\"label\":\"root\"}".getBytes(StandardCharsets.UTF_8),
                selfType);
        assertThat(decodedNode).isInstanceOf(SelfReferentialNode.class);
        assertThat(((SelfReferentialNode<?>) decodedNode).getLabel()).isEqualTo("root");

        // 2) 未绑定接口自引用 TypeVariable: T extends Comparable<T>（不栈溢出，接口不可实例化时正常包装为 NatsSerializationException）
        Method comparableMethod = RecursiveTypeHolder.class.getDeclaredMethod("handleComparable", Comparable.class);
        ResolvableType comparableType = ResolvableType.forMethodParameter(comparableMethod, 0);
        assertThatThrownBy(() -> codec.decode("{\"k\":\"v\"}".getBytes(StandardCharsets.UTF_8), comparableType))
                .isInstanceOf(NatsSerializationException.class);

        // 3) 兄弟分支复用同一参数化类型不应被误判为环：Map<String, List<String>> -> 含重复子类型的嵌套 Map
        ResolvableType siblingReuseType = ResolvableType.forType(
                new ParameterizedTypeReference<Map<String, Map<String, List<String>>>>() {
                });
        byte[] nestedBytes = codec.encode(Map.of("a", Map.of("x", List.of("1")), "b", Map.of("y", List.of("2"))));
        @SuppressWarnings("unchecked")
        Map<String, Map<String, List<String>>> decodedNested =
                (Map<String, Map<String, List<String>>>) codec.decode(nestedBytes, siblingReuseType);
        assertThat(decodedNested.get("a").get("x")).containsExactly("1");
        assertThat(decodedNested.get("b").get("y")).containsExactly("2");
    }

    @Test
    void shouldResolveInheritedGenericVariablesPrimitivesArraysWildcardsAndRejectNone() throws Exception {
        JacksonNatsMessageCodec codec = new JacksonNatsMessageCodec(emptyProvider());
        OrderEvent event = new OrderEvent("ORD-GEN-1", Instant.parse("2026-12-31T09:00:00Z"), Optional.of("GEN"));

        // 1) 泛型父类继承绑定：handle(T) 与 handleList(List<T>)
        Method handleMethod = BaseHandler.class.getDeclaredMethod("handle", Object.class);
        ResolvableType resolvedParamType = ResolvableType.forMethodParameter(handleMethod, 0, ConcreteHandler.class);
        Object decodedEvent = codec.decode(codec.encode(event), resolvedParamType);
        assertThat(decodedEvent).isInstanceOf(OrderEvent.class).isEqualTo(event);

        Method handleListMethod = BaseHandler.class.getDeclaredMethod("handleList", List.class);
        ResolvableType resolvedListType = ResolvableType.forMethodParameter(handleListMethod, 0, ConcreteHandler.class);
        @SuppressWarnings("unchecked")
        List<OrderEvent> decodedEventList = (List<OrderEvent>) codec.decode(codec.encode(List.of(event)), resolvedListType);
        assertThat(decodedEventList).containsExactly(event);

        // 2) 原始类型 int.class
        Object decodedInt = codec.decode(codec.encode(42), ResolvableType.forClass(int.class));
        assertThat(decodedInt).isEqualTo(42);

        // 3) 数组 OrderEvent[]
        OrderEvent[] decodedArray = (OrderEvent[]) codec.decode(
                codec.encode(new OrderEvent[]{event}), ResolvableType.forClass(OrderEvent[].class));
        assertThat(decodedArray).containsExactly(event);

        // 4) 通配符 List<? extends OrderEvent> 与 List<?>
        ResolvableType boundedWildcardType = ResolvableType.forType(
                new ParameterizedTypeReference<List<? extends OrderEvent>>() {
                });
        @SuppressWarnings("unchecked")
        List<? extends OrderEvent> decodedBounded = (List<? extends OrderEvent>) codec.decode(
                codec.encode(List.of(event)), boundedWildcardType);
        assertThat(decodedBounded).hasSize(1);
        assertThat(decodedBounded.getFirst()).isInstanceOf(OrderEvent.class).isEqualTo(event);

        ResolvableType unboundedWildcardType = ResolvableType.forType(
                new ParameterizedTypeReference<List<?>>() {
                });
        @SuppressWarnings("unchecked")
        List<Object> decodedUnbounded = (List<Object>) codec.decode(
                codec.encode(List.of("a", 123)), unboundedWildcardType);
        assertThat(decodedUnbounded).containsExactly("a", 123);

        // 5) ResolvableType.NONE 必须抛出 NatsSerializationException
        assertThatThrownBy(() -> codec.decode(codec.encode(event), ResolvableType.NONE))
                .isInstanceOf(NatsSerializationException.class)
                .hasMessageContaining("NONE");
    }

    private static ObjectProvider<ObjectMapper> emptyProvider() {
        return singleProvider(null);
    }

    private static ObjectProvider<ObjectMapper> singleProvider(ObjectMapper mapper) {
        return new ObjectProvider<>() {
            @Override
            public ObjectMapper getObject(Object... args) {
                return mapper;
            }

            @Override
            public ObjectMapper getIfAvailable() {
                return mapper;
            }

            @Override
            public ObjectMapper getIfUnique() {
                return mapper;
            }

            @Override
            public ObjectMapper getObject() {
                return mapper;
            }
        };
    }
}
