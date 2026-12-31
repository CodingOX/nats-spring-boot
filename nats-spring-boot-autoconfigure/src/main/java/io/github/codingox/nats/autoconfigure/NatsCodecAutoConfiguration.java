// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.codingox.nats.codec.DefaultNatsMessageCodec;
import io.github.codingox.nats.codec.JacksonNatsMessageCodec;
import io.github.codingox.nats.codec.NatsMessageCodec;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * {@link NatsMessageCodec} 自动装配配置。
 * <p>
 * 装配优先级：用户自定义 {@link NatsMessageCodec} Bean &gt; {@link JacksonNatsMessageCodec}（仅在类路径存在
 * Jackson {@link ObjectMapper} 时启用） &gt; {@link DefaultNatsMessageCodec} 零依赖兜底实现。
 * <p>
 * 显式声明在 Spring Boot {@code JacksonAutoConfiguration} 之后执行，以便在 Web 应用等场景中优先复用容器
 * 已有的 {@link ObjectMapper} Bean。
 */
@AutoConfiguration(afterName = "org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration")
@ConditionalOnProperty(prefix = "nats", name = "enabled", havingValue = "true", matchIfMissing = true)
public class NatsCodecAutoConfiguration {

    /**
     * Jackson 2.x 条件隔离装配块。
     * <p>
     * 独立静态配置类确保无 Jackson 类路径下不会因方法签名解析触发 {@link NoClassDefFoundError}。
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "com.fasterxml.jackson.databind.ObjectMapper")
    static class JacksonCodecConfiguration {

        @Bean
        @ConditionalOnMissingBean(NatsMessageCodec.class)
        NatsMessageCodec jacksonNatsMessageCodec(ObjectProvider<ObjectMapper> objectMapperProvider) {
            return new JacksonNatsMessageCodec(objectMapperProvider);
        }
    }

    /**
     * 无 Jackson 或未被接管时的兜底编解码器装配。
     * <p>
     * Spring 在解析完嵌套 {@code @Configuration} 类后再评估外层 {@code @Bean}，因此仅在未注册
     * 用户自定义实现且未注册 {@link JacksonNatsMessageCodec} 时生效。
     */
    @Bean
    @ConditionalOnMissingBean(NatsMessageCodec.class)
    public NatsMessageCodec defaultNatsMessageCodec() {
        return new DefaultNatsMessageCodec();
    }
}
