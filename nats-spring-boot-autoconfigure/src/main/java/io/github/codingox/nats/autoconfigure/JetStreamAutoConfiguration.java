// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.Map;

import io.github.codingox.nats.annotation.JetStreamListener;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.JetStreamException;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.DefaultJetStreamFailureHandler;
import io.github.codingox.nats.jetstream.DefaultJetStreamTemplate;
import io.github.codingox.nats.jetstream.JetStreamConsumerCustomizer;
import io.github.codingox.nats.jetstream.JetStreamFailureHandler;
import io.github.codingox.nats.jetstream.JetStreamResourceManager;
import io.github.codingox.nats.jetstream.JetStreamStreamResolver;
import io.github.codingox.nats.jetstream.JetStreamTemplate;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.JetStreamManagement;
import io.nats.client.JetStreamOptions;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.env.Environment;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

/**
 * JetStream 自动装配入口。
 * <p>
 * 启用分支中的所有 JetStream 资源 Bean 均标记 {@link Lazy}，确保纯 Core NATS 应用
 * 启动时绝不调用 {@code connection.jetStream(...)} 或 {@code connection.jetStreamManagement(...)}；
 * 禁用分支注册启动期护栏，若检测到任何 {@link JetStreamListener} 方法则立即 Fail-Fast。
 */
@AutoConfiguration(after = NatsAutoConfiguration.class)
@ConditionalOnClass({Connection.class, JetStream.class})
@ConditionalOnProperty(prefix = "nats", name = "enabled", havingValue = "true", matchIfMissing = true)
public class JetStreamAutoConfiguration {

    /**
     * JetStream 启用分支（默认激活）。
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "nats.jetstream", name = "enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnBean(Connection.class)
    static class JetStreamEnabledConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public JetStreamOptions jetStreamOptions(NatsProperties properties) {
            NatsProperties.JetStream js = properties.getJetstream();
            boolean hasDomain = StringUtils.hasText(js.getDomain());
            boolean hasPrefix = StringUtils.hasText(js.getPrefix());
            // 防御性校验：即使跳过 NatsPropertiesValidator，也禁止 domain 与 prefix 同时配置
            if (hasDomain && hasPrefix) {
                throw new NatsConfigurationException(
                        "nats.jetstream.domain 与 nats.jetstream.prefix 互斥，不能同时配置");
            }
            JetStreamOptions.Builder builder = JetStreamOptions.builder();
            if (hasDomain) {
                builder.domain(js.getDomain().trim());
            } else if (hasPrefix) {
                builder.prefix(js.getPrefix().trim());
            }
            return builder.build();
        }

        @Bean
        @Lazy
        @ConditionalOnMissingBean
        public JetStream jetStream(Connection connection, JetStreamOptions jetStreamOptions) {
            try {
                return connection.jetStream(jetStreamOptions);
            } catch (IOException ex) {
                throw new JetStreamException("Failed to create JetStream client", ex);
            }
        }

        @Bean
        @Lazy
        @ConditionalOnMissingBean
        public JetStreamManagement jetStreamManagement(Connection connection, JetStreamOptions jetStreamOptions) {
            try {
                return connection.jetStreamManagement(jetStreamOptions);
            } catch (IOException ex) {
                throw new JetStreamException("Failed to create JetStreamManagement client", ex);
            }
        }

        @Bean
        @Lazy
        @ConditionalOnMissingBean
        public JetStreamTemplate jetStreamTemplate(JetStream jetStream,
                                                   NatsMessageCodec codec,
                                                   NatsProperties properties,
                                                   ObjectProvider<NatsMetricsRecorder> metricsRecorderProvider) {
            return new DefaultJetStreamTemplate(
                    jetStream,
                    codec,
                    properties.getJetstream().getPublishTimeout(),
                    metricsRecorderProvider.getIfAvailable(NatsMetricsRecorder::noop));
        }

        @Bean
        @Lazy
        @ConditionalOnMissingBean
        public JetStreamStreamResolver jetStreamStreamResolver(JetStreamManagement jetStreamManagement,
                                                               NatsProperties properties) {
            return new JetStreamStreamResolver(jetStreamManagement, properties.getJetstream().getStreams());
        }

        @Bean
        @Lazy
        @ConditionalOnMissingBean
        public JetStreamResourceManager jetStreamResourceManager(
                JetStreamManagement jetStreamManagement,
                NatsProperties properties,
                Environment environment,
                JetStreamStreamResolver streamResolver,
                ObjectProvider<JetStreamConsumerCustomizer> customizersProvider) {
            return new JetStreamResourceManager(
                    jetStreamManagement,
                    properties.getJetstream(),
                    environment,
                    streamResolver,
                    customizersProvider.orderedStream().toList());
        }

        @Bean
        @Lazy
        @ConditionalOnMissingBean(JetStreamFailureHandler.class)
        public JetStreamFailureHandler jetStreamFailureHandler(NatsProperties properties) {
            return new DefaultJetStreamFailureHandler(properties.getJetstream().getConsumer().getRetry());
        }

        /**
         * 声明为 {@code static}，避免注册 BeanPostProcessor 时过早初始化配置类。
         */
        @Bean
        @ConditionalOnMissingBean
        public static NatsJetStreamListenerAnnotationBeanPostProcessor natsJetStreamListenerAnnotationBeanPostProcessor() {
            return new NatsJetStreamListenerAnnotationBeanPostProcessor();
        }
    }

    /**
     * JetStream 禁用护栏分支：检测误用的 {@link JetStreamListener} 并 Fail-Fast。
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "nats.jetstream", name = "enabled", havingValue = "false")
    static class JetStreamDisabledGuardConfiguration {

        @Bean
        public SmartInitializingSingleton jetStreamDisabledListenerGuard(ListableBeanFactory beanFactory) {
            return () -> {
                for (String beanName : beanFactory.getBeanDefinitionNames()) {
                    // 不跳过 scopedTarget.*，以便识别 ScopedProxyMode.INTERFACES 实现类上的 @JetStreamListener
                    if (beanFactory instanceof ConfigurableListableBeanFactory clbf
                            && clbf.containsBeanDefinition(beanName)) {
                        BeanDefinition bd = clbf.getBeanDefinition(beanName);
                        if (bd.isAbstract()) {
                            continue;
                        }
                    }
                    // allowFactoryBeanInit=false 避免提前实例化懒加载 Bean
                    Class<?> rawType = beanFactory.getType(beanName, false);
                    if (rawType == null) {
                        continue;
                    }
                    Class<?> targetType = ClassUtils.getUserClass(rawType);
                    Map<Method, Boolean> annotatedMethods = MethodIntrospector.selectMethods(
                            targetType,
                            (MethodIntrospector.MetadataLookup<Boolean>) method ->
                                    AnnotatedElementUtils.hasAnnotation(method, JetStreamListener.class) ? Boolean.TRUE : null);
                    if (!annotatedMethods.isEmpty()) {
                        Method first = annotatedMethods.keySet().iterator().next();
                        throw new NatsConfigurationException(
                                "Detected @JetStreamListener on bean '" + beanName
                                        + "' method '" + first.getName()
                                        + "' while nats.jetstream.enabled=false. "
                                        + "Please enable JetStream or remove the listener.");
                    }
                }
            };
        }
    }
}
