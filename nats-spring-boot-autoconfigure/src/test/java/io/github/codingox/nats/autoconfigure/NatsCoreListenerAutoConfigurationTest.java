// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.codingox.nats.annotation.JetStreamListener;
import io.github.codingox.nats.annotation.NatsHeader;
import io.github.codingox.nats.annotation.NatsListener;
import io.github.codingox.nats.annotation.NatsResponder;
import io.github.codingox.nats.core.DefaultResponderErrorHandler;
import io.github.codingox.nats.core.ResponderError;
import io.github.codingox.nats.core.ResponderErrorHandler;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.listener.NatsListenerEndpointRegistry;
import io.nats.client.Connection;
import io.nats.client.Dispatcher;
import io.nats.client.MessageHandler;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Core NATS 监听注解扫描、SpEL/占位符解析、Fail-Fast 与自动装配单元测试。
 */
class NatsCoreListenerAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    NatsCodecAutoConfiguration.class,
                    NatsAutoConfiguration.class));

    private Connection mockConnection() {
        Connection conn = mock(Connection.class);
        Dispatcher dispatcher = mock(Dispatcher.class);
        when(conn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(conn.createDispatcher(any(MessageHandler.class))).thenReturn(dispatcher);
        return conn;
    }

    @Test
    void shouldResolvePlaceholdersSpelAndResponderQueueGroupFallbacks() {
        Connection conn = mockConnection();
        Dispatcher dispatcher = conn.createDispatcher(msg -> {
        });
        when(conn.createDispatcher(any(MessageHandler.class))).thenReturn(dispatcher);

        contextRunner
                .withPropertyValues(
                        "spring.application.name=order-svc",
                        "demo.subject=orders.placed",
                        "demo.group=workers",
                        "demo.concurrency=3",
                        "demo.auto-start=false")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("beans", ValidListenerBean.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(NatsListenerEndpointRegistry.class);
                    assertThat(context).hasSingleBean(ResponderErrorHandler.class);
                    assertThat(context.getBean(ResponderErrorHandler.class))
                            .isInstanceOf(DefaultResponderErrorHandler.class);

                    NatsListenerEndpointRegistry registry = context.getBean(NatsListenerEndpointRegistry.class);
                    assertThat(registry.getListenerIds()).containsExactlyInAnyOrder(
                            "spel-listener", "default-group-resp", "no-group-resp");
                    assertThat(registry.isRunning("spel-listener")).isFalse();
                    assertThat(registry.isRunning("default-group-resp")).isTrue();
                    assertThat(registry.isRunning("no-group-resp")).isTrue();

                    verify(dispatcher).subscribe("rpc.default", "order-svc");
                    verify(dispatcher).subscribe("rpc.none");

                    registry.start("spel-listener");
                    assertThat(registry.isRunning("spel-listener")).isTrue();
                    verify(dispatcher).subscribe("orders.placed", "workers");
                });
    }

    @Test
    void shouldFailFastWhenMultipleAnnotationsDeclaredOnSameMethod() {
        Connection conn = mockConnection();

        contextRunner
                .withPropertyValues("spring.application.name=test-svc")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("badMultiCore", MultiCoreAnnotationBean.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("multiple NATS listener annotations");
                });

        contextRunner
                .withPropertyValues("spring.application.name=test-svc")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("badCoreAndJs", CoreAndJetStreamAnnotationBean.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("multiple NATS listener annotations");
                });

        contextRunner
                .withPropertyValues("spring.application.name=test-svc")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("badRespAndJs", ResponderAndJetStreamAnnotationBean.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("multiple NATS listener annotations");
                });
    }

    @Test
    void shouldFailFastOnDuplicateExplicitIdsAndMissingResponderQueueGroup() {
        Connection conn = mockConnection();

        contextRunner
                .withPropertyValues("spring.application.name=test-svc")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("dupBean", DuplicateIdBean.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("same-id");
                });

        contextRunner
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("noGroupResp", ResponderWithoutAppNameBean.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("queueGroup");
                });
    }

    @Test
    void shouldFailFastOnInvalidSubjectQueueGroupConcurrencyOrAutoStartup() {
        Connection conn = mockConnection();

        assertStartupConfigError(conn, InvalidSubjectBean.class, "subject");
        assertStartupConfigError(conn, InvalidQueueGroupBean.class, "queueGroup");
        assertStartupConfigError(conn, InvalidConcurrencyBean.class, "concurrency");
        assertStartupConfigError(conn, OverflowConcurrencyBean.class, "concurrency");
        assertStartupConfigError(conn, OverflowWrappedConcurrencyBean.class, "concurrency");
        assertStartupConfigError(conn, InvalidAutoStartupBean.class, "autoStartup");
        assertStartupConfigError(conn, BlankLiteralIdBean.class, "id");
        assertStartupConfigError(conn, BlankSpelIdBean.class, "id");
    }

    @Test
    void shouldFallbackEmptyPlaceholderIdAndResolveHeaderPlaceholder() {
        Connection conn = mockConnection();
        java.util.concurrent.atomic.AtomicReference<MessageHandler> handlerRef =
                new java.util.concurrent.atomic.AtomicReference<>();
        Dispatcher dispatcher = mock(Dispatcher.class);
        when(conn.createDispatcher(any(MessageHandler.class))).thenAnswer(inv -> {
            handlerRef.set(inv.getArgument(0));
            return dispatcher;
        });
        HeaderPlaceholderBean bean = new HeaderPlaceholderBean();

        contextRunner
                .withPropertyValues(
                        "spring.application.name=hdr-svc",
                        "demo.header-name=X-Custom-Tenant")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("hdrBean", HeaderPlaceholderBean.class, () -> bean)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    NatsListenerEndpointRegistry registry = context.getBean(NatsListenerEndpointRegistry.class);
                    assertThat(registry.getListenerIds()).containsExactly("hdrBean#onMsg");
                    io.nats.client.Message msg = mock(io.nats.client.Message.class);
                    when(msg.getSubject()).thenReturn("hdr.test");
                    when(msg.getData()).thenReturn(new byte[0]);
                    when(msg.getHeaders()).thenReturn(new io.nats.client.impl.Headers().add("X-Custom-Tenant", "acme"));
                    handlerRef.get().onMessage(msg);
                    assertThat(bean.done.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                    assertThat(bean.captured).isEqualTo("acme");
                });
    }

    @Test
    void shouldAllowCustomResponderErrorHandlerAndSupportCglibProxyBeans() {
        Connection conn = mockConnection();
        AtomicBoolean customHandlerRegistered = new AtomicBoolean(false);
        ResponderErrorHandler customHandler = (s, m, c) -> {
            customHandlerRegistered.set(true);
            return ResponderError.of("CUSTOM", "custom");
        };

        contextRunner
                .withPropertyValues("spring.application.name=proxy-svc")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("customErrorHandler", ResponderErrorHandler.class, () -> customHandler)
                .withUserConfiguration(CglibProxyConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(ResponderErrorHandler.class)).isSameAs(customHandler);
                    assertThat(context.getBean(NatsListenerEndpointRegistry.class).getListenerIds())
                            .containsExactly("proxied-listener");
                    // 纯 Core 应用绝不触发 JetStream API
                    verify(conn, never()).jetStream();
                    verify(conn, never()).jetStream(any());
                });
    }

    @Test
    void shouldValidateApplicationNameOnlyWhenResponderFallsBackToIt() {
        Connection conn = mockConnection();

        // 1) 含空格的 spring.application.name 且仅声明 @NatsListener → 正常启动
        contextRunner
                .withPropertyValues("spring.application.name=Order Service")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("listenerOnly", ListenerOnlyBean.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(NatsListenerEndpointRegistry.class).getListenerIds())
                            .containsExactly("listener-only");
                });

        // 2) 非 ASCII spring.application.name 且 @NatsResponder 均显式指定 queueGroup / NO_QUEUE_GROUP → 正常启动
        contextRunner
                .withPropertyValues("spring.application.name=订单服务")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("explicitGroupResp", ExplicitQueueGroupRespondersBean.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(NatsListenerEndpointRegistry.class).getListenerIds())
                            .containsExactlyInAnyOrder("explicit-group-resp", "disabled-group-resp");
                });

        // 3) 非 ASCII spring.application.name 且 @NatsResponder 需回退默认值 → Fail-Fast 报错含 spring.application.name
        contextRunner
                .withPropertyValues("spring.application.name=订单服务")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("fallbackResp", ResponderWithoutAppNameBean.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("spring.application.name");
                });
    }

    private void assertStartupConfigError(Connection conn, Class<?> beanClass, String expectedHint) {
        contextRunner
                .withPropertyValues("spring.application.name=test-svc")
                .withBean("externalConnection", Connection.class, () -> conn, bd -> bd.setDestroyMethodName(""))
                .withBean("badBean", beanClass)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining(expectedHint);
                });
    }

    static class ValidListenerBean {
        @NatsListener(
                id = "spel-listener",
                subject = "${demo.subject}",
                queueGroup = "${demo.group}",
                concurrency = "#{${demo.concurrency} + 1}",
                autoStartup = "${demo.auto-start}")
        void onOrder(String body) {
        }

        @NatsResponder(id = "default-group-resp", subject = "rpc.default")
        String replyDefault(String body) {
            return body;
        }

        @NatsResponder(
                id = "no-group-resp",
                subject = "rpc.none",
                queueGroup = NatsResponder.NO_QUEUE_GROUP)
        CompletableFuture<String> replyNone(String body) {
            return CompletableFuture.completedFuture(body);
        }
    }

    static class MultiCoreAnnotationBean {
        @NatsListener(subject = "a.b")
        @NatsResponder(subject = "a.c")
        void bad(String body) {
        }
    }

    static class CoreAndJetStreamAnnotationBean {
        @NatsListener(subject = "a.b")
        @JetStreamListener(subject = "a.b")
        void bad(String body) {
        }
    }

    static class ResponderAndJetStreamAnnotationBean {
        @NatsResponder(subject = "a.b")
        @JetStreamListener(subject = "a.b")
        void bad(String body) {
        }
    }

    static class DuplicateIdBean {
        @NatsListener(id = "same-id", subject = "dup.one")
        void one(String body) {
        }

        @NatsListener(id = "same-id", subject = "dup.two")
        void two(String body) {
        }
    }

    static class ResponderWithoutAppNameBean {
        @NatsResponder(subject = "rpc.missing.group")
        String reply(String body) {
            return body;
        }
    }

    static class ListenerOnlyBean {
        @NatsListener(id = "listener-only", subject = "events.only")
        void onEvent(String body) {
        }
    }

    static class ExplicitQueueGroupRespondersBean {
        @NatsResponder(id = "explicit-group-resp", subject = "rpc.explicit", queueGroup = "order-workers")
        String replyExplicit(String body) {
            return body;
        }

        @NatsResponder(id = "disabled-group-resp", subject = "rpc.disabled", queueGroup = NatsResponder.NO_QUEUE_GROUP)
        String replyDisabled(String body) {
            return body;
        }
    }

    static class InvalidSubjectBean {
        @NatsListener(subject = "bad.>.subject")
        void bad(String body) {
        }
    }

    static class InvalidQueueGroupBean {
        @NatsListener(subject = "ok.subject", queueGroup = "bad group")
        void bad(String body) {
        }
    }

    static class InvalidConcurrencyBean {
        @NatsListener(subject = "ok.subject", concurrency = "0")
        void bad(String body) {
        }
    }

    static class OverflowConcurrencyBean {
        @NatsListener(subject = "ok.subject", concurrency = "#{3000000000L}")
        void bad(String body) {
        }
    }

    static class OverflowWrappedConcurrencyBean {
        @NatsListener(subject = "ok.subject", concurrency = "#{4294967297L}")
        void bad(String body) {
        }
    }

    static class BlankLiteralIdBean {
        @NatsListener(id = "   ", subject = "ok.subject")
        void bad(String body) {
        }
    }

    static class BlankSpelIdBean {
        @NatsListener(id = "#{'   '}", subject = "ok.subject")
        void bad(String body) {
        }
    }

    static class HeaderPlaceholderBean {
        final java.util.concurrent.CountDownLatch done = new java.util.concurrent.CountDownLatch(1);
        volatile String captured;

        @NatsListener(id = "${missing.listener.id:}", subject = "hdr.test")
        void onMsg(@NatsHeader("${demo.header-name:X-Default}") String tenant) {
            this.captured = tenant;
            done.countDown();
        }
    }

    static class InvalidAutoStartupBean {
        @NatsListener(subject = "ok.subject", autoStartup = "maybe")
        void bad(String body) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CglibProxyConfig {
        @Bean
        ProxiedListener proxiedListener() {
            // 使用 Spring 原生 ProxyFactory 构造 CGLIB 代理，避免在零 AspectJ 测试类路径引入额外依赖
            ProxyFactory factory = new ProxyFactory(new ProxiedListener());
            factory.setProxyTargetClass(true);
            factory.addAdvice((MethodInterceptor) invocation -> invocation.proceed());
            return (ProxiedListener) factory.getProxy();
        }
    }

    static class ProxiedListener {
        @NatsListener(id = "proxied-listener", subject = "proxy.events")
        void onEvent(String body) {
        }
    }
}
