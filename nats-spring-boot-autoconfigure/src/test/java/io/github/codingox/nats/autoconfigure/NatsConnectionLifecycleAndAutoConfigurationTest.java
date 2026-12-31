// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.codingox.nats.connection.NatsConnectionFactory;
import io.github.codingox.nats.connection.NatsConnectionLifecycle;
import io.github.codingox.nats.core.DefaultNatsTemplate;
import io.github.codingox.nats.core.NatsTemplate;
import io.github.codingox.nats.exception.NatsConnectionException;
import io.github.codingox.nats.exception.NatsRequestTimeoutException;
import io.nats.client.Connection;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.annotation.ImportCandidates;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ResourceLoader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link NatsConnectionLifecycle} 与 {@link NatsAutoConfiguration} 连接所有权、停机排水与自动装配测试。
 */
class NatsConnectionLifecycleAndAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    NatsCodecAutoConfiguration.class,
                    NatsAutoConfiguration.class));

    @Test
    void shouldDrainOwnedConnectionOnStopAndFallbackToCloseOnDrainFailure() throws Exception {
        // 1) 正常 drain
        Connection healthyConn = mock(Connection.class);
        when(healthyConn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(healthyConn.drain(Duration.ofSeconds(4)))
                .thenReturn(CompletableFuture.completedFuture(Boolean.TRUE));

        NatsConnectionLifecycle healthyLifecycle = new NatsConnectionLifecycle(
                healthyConn, Duration.ofSeconds(4), true);
        assertThat(healthyLifecycle.getPhase()).isEqualTo(NatsConnectionLifecycle.PHASE);
        healthyLifecycle.start();
        assertThat(healthyLifecycle.isRunning()).isTrue();
        healthyLifecycle.stop();
        assertThat(healthyLifecycle.isRunning()).isFalse();
        // 二次 stop / destroy 必须幂等，不重复 drain
        healthyLifecycle.stop();
        healthyLifecycle.destroy();
        // 已永久关闭的托管连接不允许重启生命周期
        assertThatThrownBy(healthyLifecycle::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("已关闭");
        assertThat(healthyLifecycle.isRunning()).isFalse();

        verify(healthyConn, times(1)).drain(Duration.ofSeconds(4));
        verify(healthyConn, never()).close();

        // 1b) drain 返回 false 时不抛异常且兜底 close()
        Connection falseDrainConn = mock(Connection.class);
        when(falseDrainConn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(falseDrainConn.drain(Duration.ofSeconds(2)))
                .thenReturn(CompletableFuture.completedFuture(Boolean.FALSE));

        NatsConnectionLifecycle falseDrainLifecycle = new NatsConnectionLifecycle(
                falseDrainConn, Duration.ofSeconds(2), true);
        falseDrainLifecycle.start();
        falseDrainLifecycle.stop();
        verify(falseDrainConn, times(1)).drain(Duration.ofSeconds(2));
        verify(falseDrainConn, times(1)).close();

        // 2) drain 抛出 TimeoutException 时安全兜底 close()
        Connection timeoutConn = mock(Connection.class);
        when(timeoutConn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(timeoutConn.drain(Duration.ofSeconds(2)))
                .thenThrow(new TimeoutException("drain timeout"));

        NatsConnectionLifecycle timeoutLifecycle = new NatsConnectionLifecycle(
                timeoutConn, Duration.ofSeconds(2), true);
        timeoutLifecycle.start();
        timeoutLifecycle.stop();

        InOrder order = inOrder(timeoutConn);
        order.verify(timeoutConn).drain(Duration.ofSeconds(2));
        order.verify(timeoutConn).close();

        // 3) 非 owned 外部连接绝不 drain 也绝不 close
        Connection externalConn = mock(Connection.class);
        NatsConnectionLifecycle externalLifecycle = new NatsConnectionLifecycle(
                externalConn, Duration.ofSeconds(2), false);
        externalLifecycle.start();
        externalLifecycle.stop();
        externalLifecycle.destroy();

        verify(externalConn, never()).drain(any());
        verify(externalConn, never()).close();
    }

    @Test
    void shouldKeepThreadUninterruptedDuringFallbackCloseAndRestoreInterruptFlagAfterStop() throws Exception {
        // 1) connection.drain(...) 直接抛出 InterruptedException
        Connection drainInterruptedConn = mock(Connection.class);
        when(drainInterruptedConn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(drainInterruptedConn.drain(Duration.ofSeconds(2)))
                .thenThrow(new InterruptedException("drain interrupted"));

        AtomicBoolean interruptedDuringClose1 = new AtomicBoolean(true);
        doAnswer(invocation -> {
            interruptedDuringClose1.set(Thread.currentThread().isInterrupted());
            return null;
        }).when(drainInterruptedConn).close();

        try {
            NatsConnectionLifecycle lifecycle1 = new NatsConnectionLifecycle(
                    drainInterruptedConn, Duration.ofSeconds(2), true);
            lifecycle1.start();
            lifecycle1.stop();

            verify(drainInterruptedConn, times(1)).close();
            assertThat(interruptedDuringClose1).isFalse();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }

        // 2) drainFuture.get(...) 抛出 InterruptedException
        Connection futureInterruptedConn = mock(Connection.class);
        when(futureInterruptedConn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        @SuppressWarnings("unchecked")
        CompletableFuture<Boolean> interruptedFuture = mock(CompletableFuture.class);
        when(interruptedFuture.get(anyLong(), any()))
                .thenThrow(new InterruptedException("future.get interrupted"));
        when(futureInterruptedConn.drain(Duration.ofSeconds(2))).thenReturn(interruptedFuture);

        AtomicBoolean interruptedDuringClose2 = new AtomicBoolean(true);
        doAnswer(invocation -> {
            interruptedDuringClose2.set(Thread.currentThread().isInterrupted());
            return null;
        }).when(futureInterruptedConn).close();

        try {
            NatsConnectionLifecycle lifecycle2 = new NatsConnectionLifecycle(
                    futureInterruptedConn, Duration.ofSeconds(2), true);
            lifecycle2.start();
            lifecycle2.stop();

            verify(futureInterruptedConn, times(1)).close();
            assertThat(interruptedDuringClose2).isFalse();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void shouldNotCreateOrTouchConnectionWhenNatsDisabled() {
        contextRunner
                .withPropertyValues(
                        "nats.enabled=false",
                        "nats.servers=nats://127.0.0.1:1")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(NatsConnectionFactory.class);
                    assertThat(context).doesNotHaveBean(Connection.class);
                    assertThat(context).doesNotHaveBean(NatsConnectionLifecycle.class);
                    assertThat(context).doesNotHaveBean(NatsTemplate.class);
                    assertThat(context).doesNotHaveBean(io.github.codingox.nats.listener.NatsListenerEndpointRegistry.class);
                    assertThat(context).doesNotHaveBean(io.github.codingox.nats.core.ResponderErrorHandler.class);
                });
    }

    @Test
    void shouldAutoConfigureDefaultNatsTemplateWithConfiguredTimeoutAndAllowOverride() {
        Connection externalConnection = mock(Connection.class);
        when(externalConnection.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(externalConnection.requestWithTimeout(any(), any(), any(), any()))
                .thenReturn(new CompletableFuture<>());

        // 1) 默认装配 DefaultNatsTemplate 并绑定 nats.core.request-timeout
        contextRunner
                .withPropertyValues("nats.core.request-timeout=120ms")
                .withBean("externalConnection", Connection.class, () -> externalConnection, bd -> bd.setDestroyMethodName(""))
                .run(context -> {
                    assertThat(context).hasSingleBean(NatsTemplate.class);
                    NatsTemplate template = context.getBean(NatsTemplate.class);
                    assertThat(template).isInstanceOf(DefaultNatsTemplate.class);
                    assertThatThrownBy(() -> template.request("orders.timeout", "ping", String.class))
                            .isInstanceOf(NatsRequestTimeoutException.class)
                            .satisfies(ex -> assertThat(((NatsRequestTimeoutException) ex).getTimeout())
                                    .isEqualTo(Duration.ofMillis(120)));
                });

        // 2) 自定义 NatsTemplate Bean 时生效 @ConditionalOnMissingBean，不被 Starter 覆盖
        NatsTemplate customTemplate = mock(NatsTemplate.class);
        contextRunner
                .withBean("externalConnection", Connection.class, () -> externalConnection, bd -> bd.setDestroyMethodName(""))
                .withBean("customNatsTemplate", NatsTemplate.class, () -> customTemplate)
                .run(context -> {
                    assertThat(context).hasSingleBean(NatsTemplate.class);
                    assertThat(context.getBean(NatsTemplate.class)).isSameAs(customTemplate);
                });
    }

    @Test
    void shouldRespectExternalConnectionBeanAndNeverDrainOrCloseOnContextShutdown() throws Exception {
        Connection externalConnection = mock(Connection.class);
        when(externalConnection.getStatus()).thenReturn(Connection.Status.CONNECTED);

        contextRunner
                .withBean("externalConnection", Connection.class, () -> externalConnection, bd -> bd.setDestroyMethodName(""))
                .run(context -> {
                    assertThat(context).hasSingleBean(Connection.class);
                    assertThat(context.getBean(Connection.class)).isSameAs(externalConnection);
                    assertThat(context).doesNotHaveBean(NatsConnectionLifecycle.class);
                });

        // contextRunner.run(...) 结束时已关闭容器，外部连接绝不能被 Starter drain 或 close
        verify(externalConnection, never()).drain(any());
        verify(externalConnection, never()).close();
    }

    @Test
    void shouldCreateManagedConnectionApplyOrderedCustomizersAndDrainOnShutdown() throws Exception {
        Connection managedConnection = mock(Connection.class);
        when(managedConnection.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(managedConnection.drain(Duration.ofSeconds(6)))
                .thenReturn(CompletableFuture.completedFuture(Boolean.TRUE));

        List<String> appliedCustomizers = new ArrayList<>();
        AtomicBoolean optionsBuilt = new AtomicBoolean(false);

        contextRunner
                .withPropertyValues(
                        "nats.shutdown.drain-timeout=6s",
                        "spring.application.name=demo-app")
                .withUserConfiguration(OrderedCustomizersConfiguration.class, MockConnectorFactoryConfiguration.class)
                .withBean("mockManagedConn", MockConnHolder.class,
                        () -> new MockConnHolder(managedConnection, appliedCustomizers, optionsBuilt))
                .run(context -> {
                    assertThat(context).hasSingleBean(Connection.class);
                    assertThat(context.getBean(Connection.class)).isSameAs(managedConnection);
                    assertThat(context).hasSingleBean(NatsConnectionLifecycle.class);
                    assertThat(optionsBuilt).isTrue();
                    assertThat(appliedCustomizers).containsExactly("first", "second");
                });

        // 容器关闭后应按 nats.shutdown.drain-timeout=6s 执行 drain()
        verify(managedConnection, times(1)).drain(Duration.ofSeconds(6));
    }

    @Test
    void shouldFailStartupWithNatsConnectionExceptionWhenInitialConnectFails() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        NatsCodecAutoConfiguration.class,
                        NatsAutoConfiguration.class))
                .withUserConfiguration(FailingConnectorFactoryConfiguration.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .cause()
                            .hasCauseInstanceOf(NatsConnectionException.class)
                            .hasRootCauseInstanceOf(java.io.IOException.class);
                });
    }

    @Test
    void shouldDrainOwnedConnectionWhenDownstreamBeanFailsDuringContextStartup() throws Exception {
        Connection managedConnection = mock(Connection.class);
        when(managedConnection.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(managedConnection.drain(Duration.ofSeconds(3)))
                .thenReturn(CompletableFuture.completedFuture(Boolean.TRUE));

        List<String> appliedCustomizers = new ArrayList<>();
        AtomicBoolean optionsBuilt = new AtomicBoolean(false);

        contextRunner
                .withPropertyValues(
                        "nats.shutdown.drain-timeout=3s",
                        "spring.application.name=demo-app")
                .withUserConfiguration(
                        MockConnectorFactoryConfiguration.class,
                        FailingDownstreamBeanConfiguration.class)
                .withBean("mockManagedConn", MockConnHolder.class,
                        () -> new MockConnHolder(managedConnection, appliedCustomizers, optionsBuilt))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasRootCauseInstanceOf(IllegalStateException.class)
                            .hasStackTraceContaining("downstream bean failed");
                });

        // 即使下游依赖 Connection 的 Bean 初始化失败导致启动中止，已建立的托管连接也必须被优雅关闭，绝不泄漏
        verify(managedConnection, times(1)).drain(Duration.ofSeconds(3));
    }

    @Test
    void shouldRegisterAutoConfigurationsInSpringImportsFile() {
        ImportCandidates candidates = ImportCandidates.load(
                AutoConfiguration.class, getClass().getClassLoader());
        assertThat(candidates.getCandidates()).contains(
                NatsCodecAutoConfiguration.class.getName(),
                NatsAutoConfiguration.class.getName());
    }

    record MockConnHolder(Connection connection, List<String> orderRecord, AtomicBoolean optionsBuilt) {
    }

    @Configuration(proxyBeanMethods = false)
    static class OrderedCustomizersConfiguration {

        @Bean
        @Order(20)
        NatsConnectionOptionsCustomizer secondCustomizer(MockConnHolder holder) {
            return builder -> holder.orderRecord().add("second");
        }

        @Bean
        @Order(10)
        NatsConnectionOptionsCustomizer firstCustomizer(MockConnHolder holder) {
            return builder -> holder.orderRecord().add("first");
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class MockConnectorFactoryConfiguration {

        @Bean
        NatsConnectionFactory natsConnectionFactory(
                NatsProperties properties,
                NatsPropertiesValidator validator,
                Environment environment,
                ResourceLoader resourceLoader,
                ObjectProvider<NatsConnectionOptionsCustomizer> customizersProvider,
                MockConnHolder holder) {
            return new NatsConnectionFactory(
                    properties,
                    validator,
                    environment,
                    resourceLoader,
                    customizersProvider.orderedStream().toList(),
                    options -> {
                        holder.optionsBuilt().set(true);
                        assertThat(options.getConnectionName()).isEqualTo("demo-app");
                        return holder.connection();
                    });
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class FailingDownstreamBeanConfiguration {

        @Bean
        Object failingConsumer(Connection connection) {
            assertThat(connection).isNotNull();
            throw new IllegalStateException("downstream bean failed");
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class FailingConnectorFactoryConfiguration {

        @Bean
        NatsConnectionFactory natsConnectionFactory(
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
                    customizersProvider.orderedStream().toList(),
                    options -> {
                        throw new java.io.IOException("cannot connect to nats");
                    });
        }
    }
}
