// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.UnaryOperator;

import io.github.codingox.nats.annotation.AckMode;
import io.github.codingox.nats.annotation.JetStreamListener;
import io.github.codingox.nats.annotation.NatsListener;
import io.github.codingox.nats.annotation.NatsResponder;
import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.DefaultJetStreamFailureHandler;
import io.github.codingox.nats.jetstream.JetStreamBinding;
import io.github.codingox.nats.jetstream.JetStreamFailureHandler;
import io.github.codingox.nats.jetstream.JetStreamListenerContainer;
import io.github.codingox.nats.jetstream.JetStreamResourceManager;
import io.github.codingox.nats.jetstream.JetStreamResourceSpec;
import io.github.codingox.nats.jetstream.support.EffectiveAckWindowCalculator;
import io.github.codingox.nats.jetstream.support.NatsSubjectMatcher;
import io.github.codingox.nats.jetstream.support.PullFetchSource;
import io.github.codingox.nats.listener.NatsListenerEndpointRegistry;
import io.github.codingox.nats.listener.support.DefaultNatsListenerEndpointRegistry;
import io.github.codingox.nats.listener.support.ListenerInvocationMode;
import io.github.codingox.nats.listener.support.NatsListenerMethodInvoker;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.nats.client.Connection;
import io.nats.client.JetStream;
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
import org.springframework.boot.convert.DurationStyle;
import org.springframework.context.expression.StandardBeanExpressionResolver;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * JetStream 监听注解（{@link JetStreamListener}）扫描与容器注册处理器。
 * <p>
 * 设计要点：
 * <ul>
 *     <li>通过 {@code static @Bean} 装配，且在不存在任何 {@link JetStreamListener} 方法时直接跳过全部
 *     JetStream Bean 获取，严守纯 Core NATS 应用不触发 {@code connection.jetStream(...)} 的惰性契约；</li>
 *     <li>使用 {@link ReentrantLock} 维护扫描候选集合，避免 JDK 21 虚拟线程 Pinning；</li>
 *     <li>全部签名、占位符、流控（{@code prefetch >= concurrency}）、重复 {@code (stream, durable)}
 *     及自动续期短窗口校验均在 {@link #afterSingletonsInstantiated()} 集中 Fail-Fast。</li>
 * </ul>
 */
public class NatsJetStreamListenerAnnotationBeanPostProcessor
        implements BeanPostProcessor, BeanFactoryAware, SmartInitializingSingleton, Ordered {

    private final Set<Class<?>> nonAnnotatedClasses = ConcurrentHashMap.newKeySet();
    private final ReentrantLock candidatesLock = new ReentrantLock();
    private final List<CandidateMethod> candidates = new ArrayList<>();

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
                    JetStreamListener js = AnnotatedElementUtils.findMergedAnnotation(method, JetStreamListener.class);
                    if (js == null) {
                        return null;
                    }
                    NatsListener listener = AnnotatedElementUtils.findMergedAnnotation(method, NatsListener.class);
                    NatsResponder responder = AnnotatedElementUtils.findMergedAnnotation(method, NatsResponder.class);
                    return new MethodAnnotations(js, listener, responder);
                });

        if (found.isEmpty()) {
            nonAnnotatedClasses.add(targetClass);
        } else {
            candidatesLock.lock();
            try {
                found.forEach((method, annotations) ->
                        candidates.add(new CandidateMethod(bean, beanName, targetClass, method, annotations)));
            } finally {
                candidatesLock.unlock();
            }
        }
        return bean;
    }

    @Override
    public void afterSingletonsInstantiated() {
        List<CandidateMethod> snapshot;
        candidatesLock.lock();
        try {
            if (candidates.isEmpty()) {
                // 纯 Core 应用无任何 @JetStreamListener 时直接返回，绝不触发任何 JetStream Bean 实例化
                return;
            }
            snapshot = new ArrayList<>(candidates);
        } finally {
            candidatesLock.unlock();
        }

        for (CandidateMethod candidate : snapshot) {
            if (candidate.annotations().hasConflict()) {
                throw new NatsConfigurationException(
                        "Method '" + candidate.targetClass().getSimpleName() + "." + candidate.method().getName()
                                + "()' on bean '" + candidate.beanName()
                                + "' declares multiple NATS listener annotations; only one of "
                                + "@NatsListener, @NatsResponder, or @JetStreamListener is allowed.");
            }
        }

        if (beanFactory == null) {
            throw new NatsConfigurationException("BeanFactory is required to register JetStream listeners");
        }

        NatsProperties properties = beanFactory.getBean(NatsProperties.class);
        NatsProperties.Consumer consumerProps = properties.getJetstream().getConsumer();
        validateConsumerDefaults(consumerProps);

        Connection connection = beanFactory.getBean(Connection.class);
        JetStream jetStream = beanFactory.getBean(JetStream.class);
        JetStreamResourceManager resourceManager = beanFactory.getBean(JetStreamResourceManager.class);
        NatsMessageCodec codec = beanFactory.getBean(NatsMessageCodec.class);
        JetStreamFailureHandler failureHandler = beanFactory.getBean(JetStreamFailureHandler.class);
        NatsListenerEndpointRegistry registryBean = beanFactory.getBean(NatsListenerEndpointRegistry.class);
        if (!(registryBean instanceof DefaultNatsListenerEndpointRegistry registry)) {
            throw new NatsConfigurationException(
                    "DefaultNatsListenerEndpointRegistry is required for JetStream listener registration, but found "
                            + registryBean.getClass().getName());
        }

        DefaultJetStreamFailureHandler fallbackFailureHandler =
                new DefaultJetStreamFailureHandler(consumerProps.getRetry());
        NatsMetricsRecorder metricsRecorder = beanFactory.getBeanProvider(NatsMetricsRecorder.class)
                .getIfAvailable(NatsMetricsRecorder::noop);
        Duration stopTimeout = properties.getShutdown().getListenerStopTimeout();
        boolean autoInProgressEnabled = consumerProps.getAutoInProgress().isEnabled();
        Duration autoInProgressMaxDuration = consumerProps.getAutoInProgress().getMaxDuration();
        UnaryOperator<String> headerValueResolver = this::resolveHeaderPlaceholder;

        Map<String, Integer> generatedIdSeq = new HashMap<>();
        Set<StreamDurableKey> seenBindings = new HashSet<>();

        for (CandidateMethod candidate : snapshot) {
            JetStreamListener ann = candidate.annotations().jetStreamListener();
            String label = formatMethodLabel(candidate);

            String subject = resolveRequiredSubject(ann.subject(), label);
            String stream = resolveOptionalTrimmed(ann.stream(), "stream", label);
            String durable = resolveOptionalTrimmed(ann.durable(), "durable", label);
            AckMode ackMode = ann.ackMode();
            StartPolicy startPolicy = ann.startPolicy();
            int concurrency = resolveConcurrency(ann.concurrency(), consumerProps.getConcurrency(), label);
            int prefetch = resolvePrefetch(ann.prefetch(), consumerProps.getPrefetch(), concurrency, label);
            Duration ackWait = resolveOptionalAckWait(ann.ackWait(), label);
            Integer maxDeliver = resolveOptionalMaxDeliver(ann.maxDeliver(), label);
            boolean autoStartup = resolveAutoStartup(ann.autoStartup(), label);
            String id = resolveListenerId(ann.id(), candidate, generatedIdSeq, label);

            ListenerInvocationMode invocationMode = ackMode == AckMode.MANUAL
                    ? ListenerInvocationMode.JETSTREAM_MANUAL
                    : ListenerInvocationMode.JETSTREAM_AUTO;
            NatsListenerMethodInvoker invoker = new NatsListenerMethodInvoker(
                    candidate.bean(), candidate.method(), candidate.targetClass(),
                    invocationMode, codec, headerValueResolver);

            JetStreamResourceSpec spec = new JetStreamResourceSpec(
                    id, subject, stream, durable, ackWait, maxDeliver, startPolicy);
            JetStreamBinding binding = resourceManager.bind(spec);

            StreamDurableKey key = new StreamDurableKey(binding.stream(), binding.durable());
            if (!seenBindings.add(key)) {
                throw new NatsConfigurationException(
                        "Duplicate JetStream binding detected for stream='" + binding.stream()
                                + "', durable='" + binding.durable()
                                + "' (listener '" + id + "')");
            }

            if (ackMode == AckMode.AUTO && autoInProgressEnabled) {
                EffectiveAckWindowCalculator.validateForAutoInProgress(
                        id,
                        binding.stream(),
                        binding.durable(),
                        binding.consumerInfo().getConsumerConfiguration());
            }
            JetStreamListenerContainer.validateConsumerFetchExpires(
                    id,
                    binding.stream(),
                    binding.durable(),
                    binding.consumerInfo().getConsumerConfiguration());

            // 每个容器持有独立的 PullFetchSource，避免跨监听器共享缓存抖动、相互 invalidate() 与锁争用
            PullFetchSource pullFetchSource = new PullFetchSource.JnatsPullFetchSource(jetStream);
            JetStreamListenerContainer container = new JetStreamListenerContainer(
                    id,
                    spec,
                    binding,
                    ackMode,
                    autoStartup,
                    concurrency,
                    prefetch,
                    autoInProgressEnabled,
                    autoInProgressMaxDuration,
                    stopTimeout,
                    connection,
                    resourceManager,
                    pullFetchSource,
                    invoker,
                    failureHandler,
                    fallbackFailureHandler,
                    registry.getSharedTimer(),
                    metricsRecorder);
            registry.registerContainer(container);
        }
    }

    private void validateConsumerDefaults(NatsProperties.Consumer consumer) {
        if (consumer.getConcurrency() < 1) {
            throw new NatsConfigurationException(
                    "nats.jetstream.consumer.concurrency 必须 >= 1，当前值: " + consumer.getConcurrency());
        }
        if (consumer.getAutoInProgress().isEnabled()) {
            Duration maxDuration = consumer.getAutoInProgress().getMaxDuration();
            if (maxDuration == null || maxDuration.isZero() || maxDuration.isNegative()) {
                throw new NatsConfigurationException(
                        "nats.jetstream.consumer.auto-in-progress.max-duration 必须为正数时长，当前值: " + maxDuration);
            }
        }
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
    private String resolveOptionalTrimmed(String raw, String attribute, String label) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String resolved = resolveToString(raw, attribute, label);
        return StringUtils.hasText(resolved) ? resolved.trim() : null;
    }

    private int resolveConcurrency(String raw, int defaultConcurrency, String label) {
        if (!StringUtils.hasText(raw)) {
            return defaultConcurrency;
        }
        Object evaluated = resolveExpression(raw, "concurrency", label);
        if (evaluated == null) {
            return defaultConcurrency;
        }
        int value = parseIntExact(evaluated, "concurrency", label);
        if (value < 1) {
            throw new NatsConfigurationException(label + " concurrency must be >= 1, got: " + value);
        }
        return value;
    }

    private int resolvePrefetch(String raw, int globalPrefetch, int concurrency, String label) {
        Integer explicit = null;
        if (StringUtils.hasText(raw)) {
            Object evaluated = resolveExpression(raw, "prefetch", label);
            if (evaluated != null) {
                if (evaluated instanceof String str && !StringUtils.hasText(str)) {
                    explicit = null;
                } else {
                    explicit = parseIntExact(evaluated, "prefetch", label);
                }
            }
        }

        if (explicit != null) {
            if (explicit <= 0) {
                return concurrency;
            }
            if (explicit < concurrency) {
                throw new NatsConfigurationException(
                        label + " prefetch (" + explicit + ") must be >= concurrency (" + concurrency + ")");
            }
            return explicit;
        }

        if (globalPrefetch > 0) {
            if (globalPrefetch < concurrency) {
                throw new NatsConfigurationException(
                        label + " effective global prefetch (" + globalPrefetch
                                + ") must be >= concurrency (" + concurrency + ")");
            }
            return globalPrefetch;
        }
        return concurrency;
    }

    @Nullable
    private Duration resolveOptionalAckWait(String raw, String label) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String resolved = resolveToString(raw, "ackWait", label);
        if (!StringUtils.hasText(resolved)) {
            return null;
        }
        Duration parsed;
        try {
            parsed = DurationStyle.detectAndParse(resolved.trim());
        } catch (IllegalArgumentException ex) {
            throw new NatsConfigurationException(
                    label + " ackWait is not a valid duration: '" + resolved + "'", ex);
        }
        if (parsed.isZero() || parsed.isNegative()) {
            throw new NatsConfigurationException(label + " ackWait must be a positive duration, got: " + parsed);
        }
        return parsed;
    }

    @Nullable
    private Integer resolveOptionalMaxDeliver(String raw, String label) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        Object evaluated = resolveExpression(raw, "maxDeliver", label);
        if (evaluated == null || (evaluated instanceof String str && !StringUtils.hasText(str))) {
            return null;
        }
        int value = parseIntExact(evaluated, "maxDeliver", label);
        if (value != -1 && value < 1) {
            throw new NatsConfigurationException(
                    label + " maxDeliver must be >= 1 or -1, got: " + value);
        }
        return value;
    }

    private int parseIntExact(Object evaluated, String attribute, String label) {
        try {
            if (evaluated instanceof BigInteger bigInteger) {
                return bigInteger.intValueExact();
            }
            if (evaluated instanceof BigDecimal bigDecimal) {
                BigDecimal stripped = bigDecimal.stripTrailingZeros();
                if (stripped.scale() > 0) {
                    throw new NatsConfigurationException(
                            label + " " + attribute + " must be an exact integer, got: " + evaluated);
                }
                return stripped.intValueExact();
            }
            if (evaluated instanceof Long || evaluated instanceof Integer
                    || evaluated instanceof Short || evaluated instanceof Byte) {
                long longVal = ((Number) evaluated).longValue();
                if (longVal < Integer.MIN_VALUE || longVal > Integer.MAX_VALUE) {
                    throw new NatsConfigurationException(
                            label + " " + attribute + " is out of int range: " + evaluated);
                }
                return (int) longVal;
            }
            if (evaluated instanceof Number number) {
                double d = number.doubleValue();
                if (!Double.isFinite(d) || Math.rint(d) != d || d < Integer.MIN_VALUE || d > Integer.MAX_VALUE) {
                    throw new NatsConfigurationException(
                            label + " " + attribute + " must be an exact integer, got: " + evaluated);
                }
                return (int) d;
            }
            if (evaluated instanceof String str) {
                return Integer.parseInt(str.trim());
            }
        } catch (ArithmeticException | NumberFormatException ex) {
            throw new NatsConfigurationException(
                    label + " " + attribute + " must be an exact integer, got: '" + evaluated + "'", ex);
        }
        throw new NatsConfigurationException(
                label + " " + attribute + " must be an exact integer, got: " + evaluated);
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
        // 空串（含 ${my.id:} 空默认值）允许回退自动生成 ID；纯空白字符统一 Fail-Fast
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
        return "JetStream listener " + candidate.targetClass().getSimpleName()
                + "." + candidate.method().getName() + "() on bean '" + candidate.beanName() + "'";
    }

    private record StreamDurableKey(String stream, String durable) {
    }

    private record MethodAnnotations(
            JetStreamListener jetStreamListener,
            @Nullable NatsListener listener,
            @Nullable NatsResponder responder
    ) {
        boolean hasConflict() {
            return listener != null || responder != null;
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
