// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import io.github.codingox.nats.observability.NatsHealthIndicator;
import io.nats.client.Connection;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionMessage;
import org.springframework.boot.autoconfigure.condition.ConditionOutcome;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.SpringBootCondition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * NATS Actuator 健康检查自动装配。
 * <p>
 * 外层类签名不直接引用 {@code HealthIndicator} 或 {@link NatsHealthIndicator}，
 * 确保未引入 {@code spring-boot-actuator} 的应用在类加载阶段绝不触发 {@link NoClassDefFoundError}。
 */
@AutoConfiguration(
        after = NatsAutoConfiguration.class,
        beforeName = "org.springframework.boot.actuate.autoconfigure.health.HealthContributorAutoConfiguration")
@ConditionalOnClass(name = {
        "io.nats.client.Connection",
        "org.springframework.boot.actuate.health.HealthIndicator"
})
@ConditionalOnProperty(prefix = "nats", name = "enabled", havingValue = "true", matchIfMissing = true)
public class NatsHealthIndicatorAutoConfiguration {

    @Configuration(proxyBeanMethods = false)
    @Conditional(OnNatsHealthIndicatorEnabledCondition.class)
    static class NatsHealthIndicatorConfiguration {

        @Bean
        @ConditionalOnBean(Connection.class)
        @ConditionalOnMissingBean(name = "natsHealthIndicator")
        NatsHealthIndicator natsHealthIndicator(Connection connection) {
            return new NatsHealthIndicator(connection);
        }
    }

    /**
     * 遵循 Spring Boot Actuator 语义：优先读取 {@code management.health.nats.enabled}，
     * 未显式配置时回退读取 {@code management.health.defaults.enabled}（默认 {@code true}）。
     */
    static class OnNatsHealthIndicatorEnabledCondition extends SpringBootCondition {

        private static final String SPECIFIC_KEY = "management.health.nats.enabled";
        private static final String DEFAULTS_KEY = "management.health.defaults.enabled";

        @Override
        public ConditionOutcome getMatchOutcome(ConditionContext context, AnnotatedTypeMetadata metadata) {
            Environment env = context.getEnvironment();
            ConditionMessage.Builder message = ConditionMessage.forCondition("NatsHealthIndicator");
            Boolean specific = env.getProperty(SPECIFIC_KEY, Boolean.class);
            if (specific != null) {
                return specific
                        ? ConditionOutcome.match(message.because(SPECIFIC_KEY + " is true"))
                        : ConditionOutcome.noMatch(message.because(SPECIFIC_KEY + " is false"));
            }
            Boolean defaults = env.getProperty(DEFAULTS_KEY, Boolean.class);
            if (defaults != null && !defaults) {
                return ConditionOutcome.noMatch(message.because(DEFAULTS_KEY + " is false"));
            }
            return ConditionOutcome.match(message.because("enabled by default"));
        }
    }
}
