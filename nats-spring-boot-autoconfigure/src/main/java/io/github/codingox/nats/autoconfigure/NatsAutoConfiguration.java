// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.connection.NatsConnectionFactory;
import io.github.codingox.nats.connection.NatsConnectionLifecycle;
import io.github.codingox.nats.core.DefaultNatsTemplate;
import io.github.codingox.nats.core.DefaultResponderErrorHandler;
import io.github.codingox.nats.core.NatsTemplate;
import io.github.codingox.nats.core.ResponderErrorHandler;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.listener.NatsListenerEndpointRegistry;
import io.github.codingox.nats.listener.support.DefaultNatsListenerEndpointRegistry;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.nats.client.Connection;
import java.time.Duration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ResourceLoader;

/**
 * NATS 核心自动装配入口。
 * <p>
 * 负责绑定 {@link NatsProperties}、装配配置校验器与连接工厂，并严格区分连接所有权：
 * <ul>
 *     <li>容器内不存在外部 {@link Connection} Bean 时，由 Starter 创建并托管连接生命周期
 *     （{@code destroyMethod = ""} 避免 Spring 自动推断绕过优雅 {@code drain}）；</li>
 *     <li>容器内已存在外部注入的 {@link Connection} Bean 时，Starter 绝不重复创建连接，
 *     也不在容器停机时对其执行 {@code drain} 或 {@code close}。</li>
 * </ul>
 */
@AutoConfiguration(after = NatsCodecAutoConfiguration.class)
@ConditionalOnClass(Connection.class)
@ConditionalOnProperty(prefix = "nats", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(NatsProperties.class)
public class NatsAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public NatsPropertiesValidator natsPropertiesValidator() {
        return new NatsPropertiesValidator();
    }

    @Bean
    @ConditionalOnMissingBean
    public NatsConnectionFactory natsConnectionFactory(
            NatsProperties properties,
            NatsPropertiesValidator validator,
            Environment environment,
            ResourceLoader resourceLoader,
            ObjectProvider<NatsConnectionOptionsCustomizer> customizersProvider) {
        return new NatsConnectionFactory(
                properties,
                validator,
                environment,
                resourceLoader,
                customizersProvider.orderedStream().toList());
    }

    @Bean
    @ConditionalOnMissingBean(NatsTemplate.class)
    public NatsTemplate natsTemplate(
            Connection connection,
            NatsMessageCodec codec,
            NatsProperties properties,
            ObjectProvider<NatsMetricsRecorder> metricsRecorderProvider) {
        return new DefaultNatsTemplate(
                connection,
                codec,
                properties.getCore().getRequestTimeout(),
                metricsRecorderProvider.getIfAvailable(NatsMetricsRecorder::noop));
    }

    @Bean
    @ConditionalOnMissingBean(ResponderErrorHandler.class)
    public ResponderErrorHandler responderErrorHandler(NatsProperties properties) {
        return new DefaultResponderErrorHandler(properties.getCore().isIncludeErrorMessage());
    }

    @Bean
    @ConditionalOnMissingBean(NatsListenerEndpointRegistry.class)
    public NatsListenerEndpointRegistry natsListenerEndpointRegistry(NatsProperties properties) {
        Duration stopTimeout = properties.getShutdown().getListenerStopTimeout();
        if (stopTimeout == null || stopTimeout.isZero() || stopTimeout.isNegative()) {
            throw new NatsConfigurationException(
                    "nats.shutdown.listener-stop-timeout 必须为正数时长（> 0），当前值: " + stopTimeout);
        }
        return new DefaultNatsListenerEndpointRegistry(stopTimeout);
    }

    /**
     * 声明为 {@code static}，确保 Spring 容器在注册 BeanPostProcessor 时不会过早初始化自动装配配置类。
     */
    @Bean
    @ConditionalOnMissingBean
    public static NatsCoreListenerAnnotationBeanPostProcessor natsCoreListenerAnnotationBeanPostProcessor() {
        return new NatsCoreListenerAnnotationBeanPostProcessor();
    }

    /**
     * 仅在容器缺少外部 {@link Connection} Bean 时激活，保证 Starter 只拥有并关闭自己创建的连接。
     * <p>
     * 由 {@link NatsConnectionLifecycle} 自身创建并托管连接，再由 {@code natsConnection} 暴露同一实例：
     * 即使后续依赖 {@link Connection} 的业务 Bean 在上下文启动期间失败，
     * 已注册的 {@link NatsConnectionLifecycle} 仍会在容器清理阶段执行 {@code destroy()}，避免连接泄漏。
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnMissingBean(Connection.class)
    static class StarterManagedConnectionConfiguration {

        @Bean
        NatsConnectionLifecycle natsConnectionLifecycle(
                NatsConnectionFactory connectionFactory,
                NatsProperties properties) {
            return new NatsConnectionLifecycle(
                    connectionFactory.createConnection(),
                    properties.getShutdown().getDrainTimeout(),
                    true);
        }

        @Bean(destroyMethod = "")
        Connection natsConnection(NatsConnectionLifecycle natsConnectionLifecycle) {
            return natsConnectionLifecycle.getConnection();
        }
    }
}
