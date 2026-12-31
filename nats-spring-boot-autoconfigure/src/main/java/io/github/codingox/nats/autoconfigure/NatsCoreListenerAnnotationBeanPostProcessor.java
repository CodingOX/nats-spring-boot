// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;

import io.github.codingox.nats.annotation.JetStreamListener;
import io.github.codingox.nats.annotation.NatsListener;
import io.github.codingox.nats.annotation.NatsResponder;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.core.CoreNatsListenerContainer;
import io.github.codingox.nats.core.ResponderErrorHandler;
import io.github.codingox.nats.core.ResponderReplyWriter;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.support.NatsSubjectMatcher;
import io.github.codingox.nats.listener.NatsListenerEndpointRegistry;
import io.github.codingox.nats.listener.support.DefaultNatsListenerEndpointRegistry;
import io.github.codingox.nats.listener.support.ListenerInvocationMode;
import io.github.codingox.nats.listener.support.NatsListenerMethodInvoker;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.nats.client.Connection;
import org.springframework.aop.framework.AopInfrastructureBean;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.aop.scope.ScopedProxyUtils;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanExpressionContext;
import org.springframework.beans.factory.config.BeanExpressionResolver;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.config.ConfigurableBeanFactory;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.expression.StandardBeanExpressionResolver;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * Core NATS 监听注解（{@link NatsListener} / {@link NatsResponder}）扫描与容器注册处理器。
 * <p>
 * 设计要点：
 * <ul>
 *     <li>通过 {@code static @Bean} 装配，且不在 {@link #postProcessAfterInitialization} 中提前拉起
 *     {@link Connection}、{@link NatsProperties} 或 {@link NatsListenerEndpointRegistry}，避免 Bean 过早实例化；</li>
 *     <li>同时扫描 {@link JetStreamListener} 仅用于拦截“同方法声明多个监听注解”的非法写法，
 *     单独的 {@link JetStreamListener} 留待 JetStream 容器（M5）处理；</li>
 *     <li>全部 Fail-Fast 校验均集中在 {@link #afterSingletonsInstantiated()} 抛出未包装的
 *     {@link NatsConfigurationException}，确保启动报错清晰直接。</li>
 * </ul>
 */
public class NatsCoreListenerAnnotationBeanPostProcessor
        implements BeanPostProcessor, BeanFactoryAware, SmartInitializingSingleton, Ordered {

    private final Set<Class<?>> nonAnnotatedClasses = ConcurrentHashMap.newKeySet();
    private final List<CandidateMethod> candidates = Collections.synchronizedList(new ArrayList<>());

    @Nullable
    private BeanFactory beanFactory;
    @Nullable
    private ConfigurableBeanFactory configurableBeanFactory;
    @Nullable
    private BeanExpressionResolver expressionResolver;
    @Nullable
    private BeanExpressionContext expressionContext;

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }

    @Override
    public void setBeanFactory(BeanFactory beanFactory) throws BeansException {
        this.beanFactory = beanFactory;
        if (beanFactory instanceof ConfigurableBeanFactory cbf) {
            this.configurableBeanFactory = cbf;
            this.expressionResolver = cbf.getBeanExpressionResolver();
            if (this.expressionResolver == null) {
                this.expressionResolver = new StandardBeanExpressionResolver(cbf.getBeanClassLoader());
            }
            if (cbf instanceof ConfigurableListableBeanFactory clbf) {
                this.expressionContext = new BeanExpressionContext(clbf, null);
            }
        }
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        if (ScopedProxyUtils.isScopedTarget(beanName)
                || bean instanceof AopInfrastructureBean
                || bean instanceof NatsListenerEndpointRegistry
                || bean instanceof BeanFactory) {
            return bean;
        }
        Class<?> targetClass = AopProxyUtils.ultimateTargetClass(bean);
        if (nonAnnotatedClasses.contains(targetClass)) {
            return bean;
        }

        Map<Method, MethodAnnotations> found = MethodIntrospector.selectMethods(
                targetClass,
                (MethodIntrospector.MetadataLookup<MethodAnnotations>) method -> {
                    NatsListener listener = AnnotatedElementUtils.findMergedAnnotation(method, NatsListener.class);
                    NatsResponder responder = AnnotatedElementUtils.findMergedAnnotation(method, NatsResponder.class);
                    JetStreamListener jetStream = AnnotatedElementUtils.findMergedAnnotation(method, JetStreamListener.class);
                    if (listener == null && responder == null && jetStream == null) {
                        return null;
                    }
                    return new MethodAnnotations(listener, responder, jetStream);
                });

        if (found.isEmpty()) {
            nonAnnotatedClasses.add(targetClass);
        } else {
            found.forEach((method, annotations) ->
                    candidates.add(new CandidateMethod(bean, beanName, targetClass, method, annotations)));
        }
        return bean;
    }

    @Override
    public void afterSingletonsInstantiated() {
        List<CandidateMethod> snapshot;
        synchronized (candidates) {
            if (candidates.isEmpty()) {
                return;
            }
            snapshot = new ArrayList<>(candidates);
        }

        // 优先全局检查同方法多注解冲突，确保无论是否启用其他特性都能 Fail-Fast 拦截
        List<CandidateMethod> coreCandidates = new ArrayList<>();
        for (CandidateMethod candidate : snapshot) {
            int count = candidate.annotations().annotationCount();
            if (count > 1) {
                throw new NatsConfigurationException(
                        "Method '" + candidate.targetClass().getSimpleName() + "." + candidate.method().getName()
                                + "()' on bean '" + candidate.beanName()
                                + "' declares multiple NATS listener annotations; only one of "
                                + "@NatsListener, @NatsResponder, or @JetStreamListener is allowed.");
            }
            if (candidate.annotations().listener() != null || candidate.annotations().responder() != null) {
                coreCandidates.add(candidate);
            }
        }

        if (coreCandidates.isEmpty()) {
            return;
        }
        if (beanFactory == null) {
            throw new NatsConfigurationException("BeanFactory is required to register Core NATS listeners");
        }

        NatsProperties properties = beanFactory.getBean(NatsProperties.class);
        validateCoreProperties(properties.getCore());

        Environment environment = beanFactory.getBean(Environment.class);
        Connection connection = beanFactory.getBean(Connection.class);
        NatsMessageCodec codec = beanFactory.getBean(NatsMessageCodec.class);
        ResponderErrorHandler errorHandler = beanFactory.getBean(ResponderErrorHandler.class);
        NatsListenerEndpointRegistry registryBean = beanFactory.getBean(NatsListenerEndpointRegistry.class);
        if (!(registryBean instanceof DefaultNatsListenerEndpointRegistry registry)) {
            throw new NatsConfigurationException(
                    "DefaultNatsListenerEndpointRegistry is required for Core NATS listener registration, but found "
                            + registryBean.getClass().getName());
        }

        ResponderReplyWriter replyWriter = new ResponderReplyWriter(connection, codec, errorHandler);
        NatsMetricsRecorder metricsRecorder = beanFactory.getBeanProvider(NatsMetricsRecorder.class)
                .getIfAvailable(NatsMetricsRecorder::noop);
        Duration stopTimeout = properties.getShutdown().getListenerStopTimeout();
        Duration asyncTimeout = properties.getCore().getAsyncTimeout();
        int maxPendingTasks = properties.getCore().getMaxPendingTasks();
        int defaultConcurrency = properties.getCore().getDefaultConcurrency();
        String defaultResponderGroup = resolveConfiguredDefaultResponderQueueGroup(properties);
        UnaryOperator<String> headerValueResolver = this::resolveHeaderPlaceholder;
        Map<String, Integer> generatedIdSeq = new HashMap<>();

        for (CandidateMethod candidate : coreCandidates) {
            if (candidate.annotations().listener() != null) {
                registerCoreListener(candidate, candidate.annotations().listener(), connection, codec,
                        registry, stopTimeout, asyncTimeout, maxPendingTasks, defaultConcurrency,
                        headerValueResolver, generatedIdSeq, metricsRecorder);
            } else {
                registerCoreResponder(candidate, candidate.annotations().responder(), connection, codec,
                        replyWriter, registry, stopTimeout, asyncTimeout, maxPendingTasks, defaultConcurrency,
                        defaultResponderGroup, environment, headerValueResolver, generatedIdSeq, metricsRecorder);
            }
        }
    }

    private void registerCoreListener(
            CandidateMethod candidate,
            NatsListener ann,
            Connection connection,
            NatsMessageCodec codec,
            DefaultNatsListenerEndpointRegistry registry,
            Duration stopTimeout,
            @Nullable Duration asyncTimeout,
            int maxPendingTasks,
            int defaultConcurrency,
            UnaryOperator<String> headerValueResolver,
            Map<String, Integer> generatedIdSeq,
            NatsMetricsRecorder metricsRecorder) {
        String label = formatMethodLabel(candidate);
        String subject = resolveRequiredSubject(ann.subject(), label);
        String queueGroup = resolveOptionalQueueGroup(ann.queueGroup(), label);
        int concurrency = resolveConcurrency(ann.concurrency(), defaultConcurrency, label);
        boolean autoStartup = resolveAutoStartup(ann.autoStartup(), label);
        String id = resolveListenerId(ann.id(), candidate, generatedIdSeq, label);

        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                candidate.bean(), candidate.method(), candidate.targetClass(),
                ListenerInvocationMode.CORE_LISTENER, codec, headerValueResolver);

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                id, subject, queueGroup, ListenerInvocationMode.CORE_LISTENER,
                autoStartup, concurrency, maxPendingTasks, asyncTimeout, stopTimeout,
                connection, invoker, null, registry.getSharedTimer(), metricsRecorder);
        registry.registerContainer(container);
    }

    private void registerCoreResponder(
            CandidateMethod candidate,
            NatsResponder ann,
            Connection connection,
            NatsMessageCodec codec,
            ResponderReplyWriter replyWriter,
            DefaultNatsListenerEndpointRegistry registry,
            Duration stopTimeout,
            @Nullable Duration asyncTimeout,
            int maxPendingTasks,
            int defaultConcurrency,
            @Nullable String defaultResponderGroup,
            Environment environment,
            UnaryOperator<String> headerValueResolver,
            Map<String, Integer> generatedIdSeq,
            NatsMetricsRecorder metricsRecorder) {
        String label = formatMethodLabel(candidate);
        String subject = resolveRequiredSubject(ann.subject(), label);
        String queueGroup = resolveResponderQueueGroup(ann.queueGroup(), defaultResponderGroup, environment, label);
        int concurrency = resolveConcurrency(ann.concurrency(), defaultConcurrency, label);
        boolean autoStartup = resolveAutoStartup(ann.autoStartup(), label);
        String id = resolveListenerId(ann.id(), candidate, generatedIdSeq, label);

        NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                candidate.bean(), candidate.method(), candidate.targetClass(),
                ListenerInvocationMode.CORE_RESPONDER, codec, headerValueResolver);

        CoreNatsListenerContainer container = new CoreNatsListenerContainer(
                id, subject, queueGroup, ListenerInvocationMode.CORE_RESPONDER,
                autoStartup, concurrency, maxPendingTasks, asyncTimeout, stopTimeout,
                connection, invoker, replyWriter, registry.getSharedTimer(), metricsRecorder);
        registry.registerContainer(container);
    }

    private void validateCoreProperties(NatsProperties.Core core) {
        if (core.getDefaultConcurrency() <= 0) {
            throw new NatsConfigurationException(
                    "nats.core.default-concurrency 必须大于 0，当前值: " + core.getDefaultConcurrency());
        }
        if (core.getMaxPendingTasks() <= 0) {
            throw new NatsConfigurationException(
                    "nats.core.max-pending-tasks 必须大于 0，当前值: " + core.getMaxPendingTasks());
        }
        Duration asyncTimeout = core.getAsyncTimeout();
        if (asyncTimeout != null && (asyncTimeout.isZero() || asyncTimeout.isNegative())) {
            throw new NatsConfigurationException(
                    "nats.core.async-timeout 必须为正数时长（> 0），当前值: " + asyncTimeout);
        }
    }

    @Nullable
    private String resolveConfiguredDefaultResponderQueueGroup(NatsProperties properties) {
        String configured = properties.getCore().getDefaultResponderQueueGroup();
        if (StringUtils.hasText(configured)) {
            return validateQueueGroup(configured.trim(), "nats.core.default-responder-queue-group");
        }
        return null;
    }

    private String resolveRequiredSubject(String raw, String label) {
        String resolved = resolveToString(raw, "subject", label);
        if (!StringUtils.hasText(resolved)) {
            throw new NatsConfigurationException(label + " must specify a non-blank subject");
        }
        String trimmed = resolved.trim();
        if (!NatsSubjectMatcher.isValidSubject(trimmed)) {
            throw new NatsConfigurationException(label + " declares invalid NATS subject: '" + trimmed + "'");
        }
        return trimmed;
    }

    @Nullable
    private String resolveOptionalQueueGroup(String raw, String label) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String resolved = resolveToString(raw, "queueGroup", label);
        if (!StringUtils.hasText(resolved)) {
            return null;
        }
        return validateQueueGroup(resolved.trim(), label + " queueGroup");
    }

    @Nullable
    private String resolveResponderQueueGroup(
            String raw,
            @Nullable String configuredDefaultGroup,
            Environment environment,
            String label) {
        String resolved = StringUtils.hasText(raw) ? resolveToString(raw, "queueGroup", label) : "";
        if (StringUtils.hasText(resolved)) {
            String trimmed = resolved.trim();
            if (NatsResponder.NO_QUEUE_GROUP.equals(trimmed)) {
                return null;
            }
            return validateQueueGroup(trimmed, label + " queueGroup");
        }
        if (configuredDefaultGroup != null) {
            return configuredDefaultGroup;
        }
        // 仅当 @NatsResponder 真正回退使用 spring.application.name 作为默认 queueGroup 时才执行字符合法性校验
        String appName = environment.getProperty("spring.application.name");
        if (StringUtils.hasText(appName)) {
            return validateQueueGroup(appName.trim(), "spring.application.name");
        }
        throw new NatsConfigurationException(
                label + " requires a queueGroup: configure spring.application.name, "
                        + "nats.core.default-responder-queue-group, or set queueGroup explicitly "
                        + "(use NatsResponder.NO_QUEUE_GROUP to disable).");
    }

    private static String validateQueueGroup(String queueGroup, String source) {
        for (int i = 0; i < queueGroup.length(); i++) {
            char c = queueGroup.charAt(i);
            if (c <= 0x20 || c >= 0x7F) {
                throw new NatsConfigurationException(
                        source + " contains invalid NATS queueGroup character (only visible ASCII non-whitespace allowed): '"
                                + queueGroup + "'");
            }
        }
        return queueGroup;
    }

    private int resolveConcurrency(String raw, int defaultConcurrency, String label) {
        if (!StringUtils.hasText(raw)) {
            return defaultConcurrency;
        }
        Object evaluated = resolveExpression(raw, "concurrency", label);
        int value;
        if (evaluated instanceof Number number) {
            value = toPositiveIntExact(number, label);
        } else if (evaluated instanceof String str) {
            if (!StringUtils.hasText(str)) {
                return defaultConcurrency;
            }
            try {
                value = Integer.parseInt(str.trim());
            } catch (NumberFormatException ex) {
                throw new NatsConfigurationException(
                        label + " concurrency must be a positive integer, got: '" + str + "'", ex);
            }
        } else if (evaluated == null) {
            return defaultConcurrency;
        } else {
            throw new NatsConfigurationException(
                    label + " concurrency must be a positive integer, got: " + evaluated);
        }
        if (value <= 0) {
            throw new NatsConfigurationException(
                    label + " concurrency must be >= 1, got: " + value);
        }
        return value;
    }

    private static int toPositiveIntExact(Number number, String label) {
        try {
            if (number instanceof BigInteger bigInteger) {
                if (bigInteger.signum() <= 0 || bigInteger.compareTo(BigInteger.valueOf(Integer.MAX_VALUE)) > 0) {
                    throw new NatsConfigurationException(
                            label + " concurrency must be an integer in [1, " + Integer.MAX_VALUE + "], got: " + number);
                }
                return bigInteger.intValueExact();
            }
            if (number instanceof BigDecimal bigDecimal) {
                BigDecimal stripped = bigDecimal.stripTrailingZeros();
                if (stripped.scale() > 0) {
                    throw new NatsConfigurationException(
                            label + " concurrency must be a positive integer, got: " + number);
                }
                return stripped.intValueExact();
            }
            if (number instanceof Long || number instanceof Integer
                    || number instanceof Short || number instanceof Byte) {
                long longVal = number.longValue();
                if (longVal < 1 || longVal > Integer.MAX_VALUE) {
                    throw new NatsConfigurationException(
                            label + " concurrency must be an integer in [1, " + Integer.MAX_VALUE + "], got: " + number);
                }
                return (int) longVal;
            }
            double d = number.doubleValue();
            if (!Double.isFinite(d) || Math.rint(d) != d || d < 1.0 || d > Integer.MAX_VALUE) {
                throw new NatsConfigurationException(
                        label + " concurrency must be an integer in [1, " + Integer.MAX_VALUE + "], got: " + number);
            }
            return (int) d;
        } catch (ArithmeticException ex) {
            throw new NatsConfigurationException(
                    label + " concurrency must be an integer in [1, " + Integer.MAX_VALUE + "], got: " + number, ex);
        }
    }

    private boolean resolveAutoStartup(String raw, String label) {
        if (!StringUtils.hasText(raw)) {
            return true;
        }
        Object evaluated = resolveExpression(raw, "autoStartup", label);
        if (evaluated == null) {
            return true;
        }
        if (evaluated instanceof Boolean bool) {
            return bool;
        }
        if (evaluated instanceof String str) {
            String trimmed = str.trim();
            if (trimmed.isEmpty()) {
                return true;
            }
            if ("true".equalsIgnoreCase(trimmed)) {
                return true;
            }
            if ("false".equalsIgnoreCase(trimmed)) {
                return false;
            }
        }
        throw new NatsConfigurationException(
                label + " autoStartup must resolve to 'true' or 'false', got: " + evaluated);
    }

    private String resolveListenerId(
            String raw,
            CandidateMethod candidate,
            Map<String, Integer> generatedIdSeq,
            String label) {
        // 空串（含 ${my.id:} 空默认值）允许回退自动生成 ID；纯空白字符（无论字面量或 SpEL 结果）统一 Fail-Fast
        if (!raw.isEmpty()) {
            String resolved = resolveToString(raw, "id", label);
            if (!resolved.isEmpty()) {
                if (!StringUtils.hasText(resolved)) {
                    throw new NatsConfigurationException(label + " id must not be blank");
                }
                return resolved.trim();
            }
        }
        String base = candidate.beanName() + "#" + candidate.method().getName();
        int seq = generatedIdSeq.merge(base, 1, Integer::sum);
        return seq == 1 ? base : base + "-" + seq;
    }

    private String resolveHeaderPlaceholder(String raw) {
        if (raw == null || raw.isEmpty()) {
            return raw;
        }
        return resolveToString(raw, "@NatsHeader", "@NatsHeader");
    }

    private String resolveToString(String raw, String attribute, String label) {
        Object value = resolveExpression(raw, attribute, label);
        return value != null ? String.valueOf(value) : "";
    }

    @Nullable
    private Object resolveExpression(String raw, String attribute, String label) {
        try {
            String embedded = configurableBeanFactory != null
                    ? configurableBeanFactory.resolveEmbeddedValue(raw)
                    : raw;
            if (embedded == null) {
                return null;
            }
            if (embedded.contains("#{") && expressionResolver != null && expressionContext != null) {
                return expressionResolver.evaluate(embedded, expressionContext);
            }
            return embedded;
        } catch (RuntimeException ex) {
            throw new NatsConfigurationException(
                    "Failed to resolve " + attribute + " expression '" + raw + "' for " + label
                            + ": " + ex.getMessage(), ex);
        }
    }

    private static String formatMethodLabel(CandidateMethod candidate) {
        return "NATS listener " + candidate.targetClass().getSimpleName()
                + "." + candidate.method().getName() + "() on bean '" + candidate.beanName() + "'";
    }

    private record MethodAnnotations(
            @Nullable NatsListener listener,
            @Nullable NatsResponder responder,
            @Nullable JetStreamListener jetStreamListener
    ) {
        int annotationCount() {
            int count = 0;
            if (listener != null) {
                count++;
            }
            if (responder != null) {
                count++;
            }
            if (jetStreamListener != null) {
                count++;
            }
            return count;
        }
    }

    private record CandidateMethod(
            Object bean,
            String beanName,
            Class<?> targetClass,
            Method method,
            MethodAnnotations annotations
    ) {
    }
}
