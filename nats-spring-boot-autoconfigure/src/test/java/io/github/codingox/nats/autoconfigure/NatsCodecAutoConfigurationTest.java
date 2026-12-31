// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.nio.charset.StandardCharsets;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.github.codingox.nats.codec.DefaultNatsMessageCodec;
import io.github.codingox.nats.codec.JacksonNatsMessageCodec;
import io.github.codingox.nats.codec.NatsMessageCodec;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.ResolvableType;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link NatsCodecAutoConfiguration} 条件装配与降级行为测试。
 */
class NatsCodecAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(NatsCodecAutoConfiguration.class));

    record SampleDto(String orderId) {
    }

    @Test
    void shouldFallbackToDefaultCodecWhenJacksonAbsent() {
        contextRunner
                .withClassLoader(new FilteredClassLoader("com.fasterxml.jackson"))
                .run(context -> {
                    assertThat(context).hasSingleBean(NatsMessageCodec.class);
                    assertThat(context.getBean(NatsMessageCodec.class))
                            .isInstanceOf(DefaultNatsMessageCodec.class);
                });
    }

    @Test
    void shouldRegisterJacksonCodecWithoutRegisteringObjectMapperBeanWhenNonePresent() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(NatsMessageCodec.class);
            assertThat(context.getBean(NatsMessageCodec.class))
                    .isInstanceOf(JacksonNatsMessageCodec.class);
            // 纯非 Web 应用场景下，Starter 绝不向容器污染全局 ObjectMapper Bean
            assertThat(context).doesNotHaveBean(ObjectMapper.class);
        });
    }

    @Test
    void shouldReuseExistingObjectMapperBeanFromContext() {
        contextRunner
                .withUserConfiguration(CustomObjectMapperConfig.class)
                .run(context -> {
                    assertThat(context).hasSingleBean(NatsMessageCodec.class);
                    NatsMessageCodec codec = context.getBean(NatsMessageCodec.class);
                    assertThat(codec).isInstanceOf(JacksonNatsMessageCodec.class);
                    String json = new String(codec.encode(new SampleDto("ORD-9")), StandardCharsets.UTF_8);
                    assertThat(json).contains("\"order_id\":\"ORD-9\"");
                });
    }

    @Test
    void shouldBackOffWhenUserProvidesCustomCodec() {
        contextRunner
                .withUserConfiguration(CustomCodecConfig.class)
                .run(context -> {
                    assertThat(context).hasSingleBean(NatsMessageCodec.class);
                    assertThat(context.getBean(NatsMessageCodec.class))
                            .isSameAs(context.getBean("customCodec"));
                });
    }

    @Test
    void shouldFallbackToInternalMapperWhenMultipleNonPrimaryObjectMappersExist() {
        contextRunner
                .withUserConfiguration(MultipleObjectMappersConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(NatsMessageCodec.class);
                    NatsMessageCodec codec = context.getBean(NatsMessageCodec.class);
                    assertThat(codec).isInstanceOf(JacksonNatsMessageCodec.class);
                    // 回退内部默认驼峰 JsonMapper，而非因 NoUniqueBeanDefinitionException 阻断启动
                    String json = new String(codec.encode(new SampleDto("ORD-MULTI")), StandardCharsets.UTF_8);
                    assertThat(json).contains("\"orderId\":\"ORD-MULTI\"");
                });
    }

    @Test
    void shouldNotAutoConfigureCodecWhenNatsDisabled() {
        contextRunner
                .withPropertyValues("nats.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(NatsMessageCodec.class));
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomObjectMapperConfig {
        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class MultipleObjectMappersConfig {
        @Bean
        ObjectMapper firstObjectMapper() {
            return new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        }

        @Bean
        ObjectMapper secondObjectMapper() {
            return new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomCodecConfig {
        @Bean
        NatsMessageCodec customCodec() {
            return new NatsMessageCodec() {
                @Override
                public byte[] encode(Object payload) {
                    return new byte[0];
                }

                @Override
                public Object decode(byte[] data, ResolvableType targetType) {
                    return null;
                }
            };
        }
    }
}
