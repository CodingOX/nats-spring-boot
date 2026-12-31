// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.listener.support;

import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Future;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import io.github.codingox.nats.annotation.NatsHeader;
import io.github.codingox.nats.annotation.NatsSubject;
import io.github.codingox.nats.codec.NatsMessageCodec;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.exception.NatsSerializationException;
import io.github.codingox.nats.jetstream.JetStreamAcknowledgment;
import io.nats.client.Message;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsJetStreamMetaData;
import org.springframework.aop.support.AopUtils;
import org.springframework.core.ResolvableType;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.lang.Nullable;
import org.springframework.util.ReflectionUtils;
import org.springframework.util.StringUtils;

/**
 * 通用 NATS 监听方法调用与异步生命周期适配器（供 Core NATS 与后续 JetStream 复用）。
 * <p>
 * 构造期一次性完成全部 Fail-Fast 签名校验并预编译参数解析器，避免运行期重复反射扫描注解；
 * 调用期统一适配同步返回与 {@link CompletableFuture} 异步结果，并在异步异常完成时自动解包
 * {@code CompletionException} / {@code ExecutionException} / {@code InvocationTargetException}。
 */
public class NatsListenerMethodInvoker {

    private static final byte[] EMPTY_BYTES = new byte[0];

    private final Object bean;
    private final Method invocableMethod;
    private final ListenerInvocationMode mode;
    private final NatsMessageCodec codec;
    private final ArgumentResolver[] argumentResolvers;
    private final boolean async;
    private final boolean hasJetStreamAcknowledgment;
    private final boolean hasRawMessage;
    private final String description;

    /**
     * 校验并预编译目标监听方法。
     *
     * @param bean             Spring 容器暴露的 Bean 实例（可能是代理对象）
     * @param targetMethod     目标实现类上的原始注解方法
     * @param targetClass      目标实现类（保留泛型父类/接口类型绑定）
     * @param mode             调用模式（决定允许的参数与返回类型矩阵）
     * @param codec            载荷编解码器
     * @param valueResolver    占位符解析函数（用于解析 {@code @NatsHeader} 中的 {@code name} 与 {@code defaultValue}）
     */
    public NatsListenerMethodInvoker(
            Object bean,
            Method targetMethod,
            Class<?> targetClass,
            ListenerInvocationMode mode,
            NatsMessageCodec codec,
            @Nullable UnaryOperator<String> valueResolver) {
        this.bean = Objects.requireNonNull(bean, "bean must not be null");
        Objects.requireNonNull(targetMethod, "targetMethod must not be null");
        Objects.requireNonNull(targetClass, "targetClass must not be null");
        this.mode = Objects.requireNonNull(mode, "mode must not be null");
        this.codec = Objects.requireNonNull(codec, "codec must not be null");
        UnaryOperator<String> resolver = valueResolver != null ? valueResolver : UnaryOperator.identity();

        this.description = targetClass.getSimpleName() + "." + targetMethod.getName() + "()";
        this.invocableMethod = resolveInvocableMethod(bean, targetMethod);
        ReflectionUtils.makeAccessible(this.invocableMethod);

        this.async = validateAndClassifyReturnType(targetMethod, targetClass);

        Parameter[] parameters = targetMethod.getParameters();
        this.argumentResolvers = new ArgumentResolver[parameters.length];
        boolean foundPayload = false;
        boolean foundAck = false;
        boolean foundRawMessage = false;

        for (int i = 0; i < parameters.length; i++) {
            Parameter parameter = parameters[i];
            Class<?> paramType = parameter.getType();
            NatsSubject subjectAnn = AnnotatedElementUtils.findMergedAnnotation(parameter, NatsSubject.class);
            NatsHeader headerAnn = AnnotatedElementUtils.findMergedAnnotation(parameter, NatsHeader.class);

            if (subjectAnn != null && headerAnn != null) {
                throw new NatsConfigurationException(
                        "Listener method " + description + " parameter #" + i
                                + " cannot declare both @NatsSubject and @NatsHeader");
            }

            if (subjectAnn != null) {
                if (paramType != String.class) {
                    throw new NatsConfigurationException(
                            "Listener method " + description + " @NatsSubject parameter #" + i
                                    + " must be String, but was " + paramType.getName());
                }
                this.argumentResolvers[i] = (msg, ack) -> msg.getSubject();
            } else if (headerAnn != null) {
                if (paramType != String.class) {
                    throw new NatsConfigurationException(
                            "Listener method " + description + " @NatsHeader parameter #" + i
                                    + " must be String, but was " + paramType.getName());
                }
                String resolvedName = resolver.apply(headerAnn.name());
                if (!StringUtils.hasText(resolvedName)) {
                    throw new NatsConfigurationException(
                            "Listener method " + description + " @NatsHeader parameter #" + i
                                    + " must specify a non-blank header name");
                }
                String headerName = resolvedName.trim();
                boolean required = headerAnn.required();
                String defaultValue = headerAnn.defaultValue();
                String resolvedDefault = StringUtils.hasLength(defaultValue) ? resolver.apply(defaultValue) : "";
                this.argumentResolvers[i] = buildHeaderResolver(headerName, required, resolvedDefault);
            } else if (paramType == Message.class) {
                foundRawMessage = true;
                this.argumentResolvers[i] = (msg, ack) -> msg;
            } else if (paramType == Headers.class) {
                // 无 Header 时统一注入空 Headers 实例（非 null），减少业务空指针判断
                this.argumentResolvers[i] = (msg, ack) ->
                        msg.getHeaders() != null ? msg.getHeaders() : new Headers();
            } else if (paramType == NatsJetStreamMetaData.class) {
                if (!isJetStreamMode()) {
                    throw new NatsConfigurationException(
                            "Listener method " + description + " cannot declare NatsJetStreamMetaData in "
                                    + mode + " mode");
                }
                this.argumentResolvers[i] = (msg, ack) -> msg.metaData();
            } else if (paramType == JetStreamAcknowledgment.class) {
                if (mode != ListenerInvocationMode.JETSTREAM_MANUAL) {
                    throw new NatsConfigurationException(
                            "Listener method " + description + " cannot declare JetStreamAcknowledgment in "
                                    + mode + " mode (only allowed in JETSTREAM_MANUAL)");
                }
                foundAck = true;
                this.argumentResolvers[i] = (msg, ack) -> {
                    if (ack == null) {
                        throw new IllegalStateException(
                                "JetStreamAcknowledgment is required for MANUAL listener " + description);
                    }
                    return ack;
                };
            } else {
                if (foundPayload) {
                    throw new NatsConfigurationException(
                            "Listener method " + description
                                    + " declares more than one payload parameter; only one payload parameter is allowed");
                }
                foundPayload = true;
                ResolvableType targetType = ResolvableType.forMethodParameter(targetMethod, i, targetClass);
                this.argumentResolvers[i] = buildPayloadResolver(targetType);
            }
        }

        if (mode == ListenerInvocationMode.JETSTREAM_MANUAL && !foundAck && !foundRawMessage) {
            throw new NatsConfigurationException(
                    "JetStream MANUAL listener method " + description
                            + " must declare either JetStreamAcknowledgment or raw Message parameter");
        }

        this.hasJetStreamAcknowledgment = foundAck;
        this.hasRawMessage = foundRawMessage;
    }

    public boolean isAsync() {
        return async;
    }

    public boolean hasJetStreamAcknowledgment() {
        return hasJetStreamAcknowledgment;
    }

    public boolean hasRawMessage() {
        return hasRawMessage;
    }

    public ListenerInvocationMode getMode() {
        return mode;
    }

    public String getDescription() {
        return description;
    }

    /**
     * 调用目标监听方法并在同步完成或异步 {@link CompletableFuture} 完成时回调 {@code outcomeConsumer}。
     * <p>
     * 若方法为异步模式且成功返回了非空 {@link CompletableFuture}，返回该 Future 句柄以便调用方在超时或停机时取消；
     * 若为同步模式、参数解码失败、方法同步抛错或返回 {@code null} Future，则直接回调 {@code outcomeConsumer} 并返回 {@code null}。
     */
    @Nullable
    public CompletableFuture<?> invoke(
            Message message,
            @Nullable JetStreamAcknowledgment ack,
            BiConsumer<Object, Throwable> outcomeConsumer) {
        return invoke(message, ack, outcomeConsumer, null);
    }

    /**
     * 调用目标监听方法，并允许将进入业务方法之前的参数解析/反序列化失败单独回调给
     * {@code argumentResolutionFailureConsumer}（用于 JetStream MANUAL 模式自动 {@code term()} 与业务异常区分）。
     */
    @Nullable
    public CompletableFuture<?> invoke(
            Message message,
            @Nullable JetStreamAcknowledgment ack,
            BiConsumer<Object, Throwable> outcomeConsumer,
            @Nullable Consumer<Throwable> argumentResolutionFailureConsumer) {
        Objects.requireNonNull(message, "message must not be null");
        Objects.requireNonNull(outcomeConsumer, "outcomeConsumer must not be null");

        Object[] args;
        try {
            args = resolveArguments(message, ack);
        } catch (Throwable ex) {
            Throwable unwrapped = ListenerExceptionUnwrapper.unwrap(ex);
            if (argumentResolutionFailureConsumer != null) {
                argumentResolutionFailureConsumer.accept(unwrapped);
            } else {
                outcomeConsumer.accept(null, unwrapped);
            }
            return null;
        }

        Object returnValue;
        try {
            returnValue = invocableMethod.invoke(bean, args);
        } catch (Throwable ex) {
            outcomeConsumer.accept(null, ListenerExceptionUnwrapper.unwrap(ex));
            return null;
        }

        if (!async) {
            outcomeConsumer.accept(returnValue, null);
            return null;
        }

        if (!(returnValue instanceof CompletableFuture<?> future)) {
            if (returnValue == null) {
                outcomeConsumer.accept(null, new IllegalStateException(
                        "Async listener method " + description + " returned null CompletableFuture"));
            } else {
                outcomeConsumer.accept(null, new IllegalStateException(
                        "Async listener method " + description + " must return CompletableFuture, got "
                                + returnValue.getClass().getName()));
            }
            return null;
        }

        future.whenComplete((result, error) -> {
            if (error != null) {
                outcomeConsumer.accept(null, ListenerExceptionUnwrapper.unwrap(error));
            } else {
                outcomeConsumer.accept(result, null);
            }
        });
        return future;
    }

    private Object[] resolveArguments(Message message, @Nullable JetStreamAcknowledgment ack) {
        if (argumentResolvers.length == 0) {
            return new Object[0];
        }
        Object[] args = new Object[argumentResolvers.length];
        for (int i = 0; i < argumentResolvers.length; i++) {
            args[i] = argumentResolvers[i].resolve(message, ack);
        }
        return args;
    }

    private ArgumentResolver buildHeaderResolver(String headerName, boolean required, String defaultValue) {
        boolean hasDefault = StringUtils.hasLength(defaultValue);
        return (msg, ack) -> {
            Headers headers = msg.getHeaders();
            String value = headers != null ? headers.getFirst(headerName) : null;
            if (value != null) {
                return value;
            }
            if (hasDefault) {
                return defaultValue;
            }
            if (!required) {
                return null;
            }
            throw new NatsSerializationException(
                    "Missing required NATS header '" + headerName + "' for listener " + description);
        };
    }

    private ArgumentResolver buildPayloadResolver(ResolvableType targetType) {
        return (msg, ack) -> {
            byte[] data = msg.getData() != null ? msg.getData() : EMPTY_BYTES;
            try {
                return codec.decode(data, targetType);
            } catch (NatsSerializationException ex) {
                throw ex;
            } catch (RuntimeException ex) {
                throw new NatsSerializationException(
                        "Failed to decode NATS payload into " + targetType + " for listener " + description
                                + ": " + ex.getMessage(), ex);
            }
        };
    }

    private boolean validateAndClassifyReturnType(Method method, Class<?> targetClass) {
        Class<?> rawReturn = method.getReturnType();
        if (mode == ListenerInvocationMode.JETSTREAM_MANUAL) {
            if (rawReturn != void.class) {
                throw new NatsConfigurationException(
                        "JetStream MANUAL listener method " + description
                                + " must return void, but returns " + rawReturn.getName());
            }
            return false;
        }

        if (mode == ListenerInvocationMode.CORE_LISTENER || mode == ListenerInvocationMode.JETSTREAM_AUTO) {
            if (rawReturn == void.class) {
                return false;
            }
            if (rawReturn == CompletableFuture.class) {
                ResolvableType returnType = ResolvableType.forMethodReturnType(method, targetClass);
                ResolvableType typeArg = returnType.getGeneric(0);
                Class<?> resolvedArg = typeArg.resolve();
                // 严格要求 CompletableFuture<Void>，拒绝裸类型与其他泛型返回
                if (resolvedArg == Void.class) {
                    return true;
                }
                throw new NatsConfigurationException(
                        "Listener method " + description + " in " + mode
                                + " mode must return void or CompletableFuture<Void>, but returns " + returnType);
            }
            throw new NatsConfigurationException(
                    "Listener method " + description + " in " + mode
                            + " mode must return void or CompletableFuture<Void>, but returns " + rawReturn.getName());
        }

        // CORE_RESPONDER：允许 void、任意对象 T 或 CompletableFuture<T>；拒绝其他 Future/CompletionStage
        if (rawReturn == CompletableFuture.class) {
            return true;
        }
        if (CompletionStage.class.isAssignableFrom(rawReturn) || Future.class.isAssignableFrom(rawReturn)) {
            throw new NatsConfigurationException(
                    "Responder method " + description
                            + " supports CompletableFuture<T> for async replies, not " + rawReturn.getName());
        }
        return false;
    }

    private Method resolveInvocableMethod(Object targetBean, Method targetMethod) {
        try {
            return AopUtils.selectInvocableMethod(targetMethod, targetBean.getClass());
        } catch (IllegalStateException ex) {
            throw new NatsConfigurationException(
                    "Cannot invoke listener method " + description + " on bean proxy of type "
                            + targetBean.getClass().getName() + ": " + ex.getMessage(), ex);
        }
    }

    private boolean isJetStreamMode() {
        return mode == ListenerInvocationMode.JETSTREAM_AUTO || mode == ListenerInvocationMode.JETSTREAM_MANUAL;
    }

    @FunctionalInterface
    private interface ArgumentResolver {
        @Nullable
        Object resolve(Message message, @Nullable JetStreamAcknowledgment ack);
    }
}
