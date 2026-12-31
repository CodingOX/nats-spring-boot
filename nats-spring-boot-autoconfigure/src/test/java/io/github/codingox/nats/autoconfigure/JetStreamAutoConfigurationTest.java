// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.codingox.nats.annotation.JetStreamListener;
import io.github.codingox.nats.exception.JetStreamException;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.JetStreamResourceManager;
import io.github.codingox.nats.jetstream.JetStreamStreamResolver;
import io.github.codingox.nats.jetstream.JetStreamTemplate;
import io.nats.client.Connection;
import io.nats.client.JetStream;
import io.nats.client.JetStreamManagement;
import io.nats.client.JetStreamOptions;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.annotation.Scope;
import org.springframework.context.annotation.ScopedProxyMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link JetStreamAutoConfiguration} 单元测试。
 */
class JetStreamAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    NatsCodecAutoConfiguration.class,
                    NatsAutoConfiguration.class,
                    JetStreamAutoConfiguration.class));

    @Test
    void autoConfigurationImportsContainsJetStreamAutoConfiguration() throws IOException {
        try (InputStream is = getClass().getClassLoader().getResourceAsStream(
                "META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports")) {
            assertThat(is).isNotNull();
            String content = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(content).contains("io.github.codingox.nats.autoconfigure.JetStreamAutoConfiguration");
        }
    }

    @Test
    void coreOnlyApplicationNeverTriggersJetStreamApisOnStartup() {
        Connection mockConnection = mock(Connection.class);
        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(JetStreamOptions.class);
                    assertThat(context.containsBeanDefinition("jetStream")).isTrue();
                    assertThat(context.containsBeanDefinition("jetStreamManagement")).isTrue();
                    assertThat(context.containsBeanDefinition("jetStreamTemplate")).isTrue();
                    assertThat(context.containsBeanDefinition("jetStreamStreamResolver")).isTrue();
                    assertThat(context.containsBeanDefinition("jetStreamResourceManager")).isTrue();
                    assertThat(context.containsBeanDefinition("jetStreamFailureHandler")).isTrue();
                    assertThat(context.containsBeanDefinition("natsJetStreamListenerAnnotationBeanPostProcessor")).isTrue();
                    verify(mockConnection, never()).jetStream(any(JetStreamOptions.class));
                    verify(mockConnection, never()).jetStreamManagement(any(JetStreamOptions.class));
                });
    }

    @Test
    void configuresDomainAndPrefixAndRejectsBoth() {
        Connection mockConnection = mock(Connection.class);

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withPropertyValues("nats.jetstream.domain=hub")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(JetStreamOptions.class).getPrefix()).isEqualTo("$JS.hub.API.");
                });

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withPropertyValues("nats.jetstream.prefix=CUSTOM.API")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(JetStreamOptions.class).getPrefix()).isEqualTo("CUSTOM.API.");
                });

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withPropertyValues(
                        "nats.jetstream.domain=hub",
                        "nats.jetstream.prefix=CUSTOM.API")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasRootCauseInstanceOf(NatsConfigurationException.class);
                });
    }

    @Test
    void wrapsJetStreamCreationIoException() throws IOException {
        Connection mockConnection = mock(Connection.class);
        when(mockConnection.jetStream(any(JetStreamOptions.class))).thenThrow(new IOException("no js"));
        when(mockConnection.jetStreamManagement(any(JetStreamOptions.class))).thenThrow(new IOException("no jsm"));

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .run(context -> {
                    assertThatThrownBy(() -> context.getBean(JetStream.class))
                            .satisfies(ex -> {
                                assertThat(ex.getCause()).hasCauseInstanceOf(JetStreamException.class);
                                assertThat(ex).hasRootCauseInstanceOf(IOException.class);
                            });
                    assertThatThrownBy(() -> context.getBean(JetStreamManagement.class))
                            .satisfies(ex -> {
                                assertThat(ex.getCause()).hasCauseInstanceOf(JetStreamException.class);
                                assertThat(ex).hasRootCauseInstanceOf(IOException.class);
                            });
                });
    }

    @Test
    void disabledJetStreamWithoutListenerStartsWithoutJetStreamBeans() {
        Connection mockConnection = mock(Connection.class);
        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withPropertyValues("nats.jetstream.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(JetStreamOptions.class);
                    assertThat(context).doesNotHaveBean(JetStream.class);
                    assertThat(context).doesNotHaveBean(JetStreamManagement.class);
                    assertThat(context).doesNotHaveBean(JetStreamTemplate.class);
                    assertThat(context).doesNotHaveBean(JetStreamStreamResolver.class);
                    assertThat(context).doesNotHaveBean(JetStreamResourceManager.class);
                });
    }

    @Test
    void disabledJetStreamWithListenerFailsFast() {
        Connection mockConnection = mock(Connection.class);
        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withUserConfiguration(ListenerConfig.class)
                .withPropertyValues("nats.jetstream.enabled=false")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("sampleListener")
                            .hasMessageContaining("onOrderCreated")
                            .hasMessageContaining("nats.jetstream.enabled=false");
                });
    }

    @Test
    void enabledJetStreamWiresAllBeansLazily() throws IOException {
        Connection mockConnection = mock(Connection.class);
        JetStream mockJs = mock(JetStream.class);
        JetStreamManagement mockJsm = mock(JetStreamManagement.class);
        when(mockConnection.jetStream(any(JetStreamOptions.class))).thenReturn(mockJs);
        when(mockConnection.jetStreamManagement(any(JetStreamOptions.class))).thenReturn(mockJsm);

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withPropertyValues(
                        "nats.jetstream.publish-timeout=3s",
                        "spring.application.name=demo-app")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(NatsProperties.class).getJetstream().getPublishTimeout())
                            .isEqualTo(Duration.ofSeconds(3));
                    assertThat(context.getBean(JetStreamTemplate.class)).isNotNull();
                    assertThat(context.getBean(JetStreamStreamResolver.class)).isNotNull();
                    assertThat(context.getBean(JetStreamResourceManager.class)).isNotNull();
                });
    }

    @Test
    void disabledJetStreamGuardDoesNotInitLazyUnrelatedBeanAndCatchesLazyListener() {
        Connection mockConnection = mock(Connection.class);
        AtomicBoolean lazyInit = new AtomicBoolean(false);

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withBean("lazyInitFlag", AtomicBoolean.class, () -> lazyInit)
                .withUserConfiguration(LazyUnrelatedConfig.class)
                .withPropertyValues("nats.jetstream.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(lazyInit).isFalse();
                });

        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withUserConfiguration(LazyListenerConfig.class)
                .withPropertyValues("nats.jetstream.enabled=false")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("lazyListener")
                            .hasMessageContaining("onLazyOrder");
                });
    }

    @Test
    void disabledJetStreamGuardCatchesScopedInterfaceProxyListener() {
        Connection mockConnection = mock(Connection.class);
        contextRunner
                .withBean(Connection.class, () -> mockConnection)
                .withUserConfiguration(ScopedProxyListenerConfig.class)
                .withPropertyValues("nats.jetstream.enabled=false")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(NatsConfigurationException.class)
                            .hasMessageContaining("proxiedListener")
                            .hasMessageContaining("onProxiedOrder");
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class ListenerConfig {

        @Bean
        SampleListener sampleListener() {
            return new SampleListener();
        }
    }

    static class SampleListener {

        @JetStreamListener(subject = "order.created")
        public void onOrderCreated(String payload) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class LazyUnrelatedConfig {

        @Bean
        @Lazy
        String lazyUnrelated(AtomicBoolean lazyInitFlag) {
            lazyInitFlag.set(true);
            return "should-not-init";
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class LazyListenerConfig {

        @Bean
        @Lazy
        LazySampleListener lazyListener() {
            return new LazySampleListener();
        }
    }

    static class LazySampleListener {

        @JetStreamListener(subject = "order.lazy")
        public void onLazyOrder(String payload) {
        }
    }

    interface ScopedListenerApi {
        void onProxiedOrder(String payload);
    }

    @Configuration(proxyBeanMethods = false)
    static class ScopedProxyListenerConfig {

        @Bean
        @Scope(proxyMode = ScopedProxyMode.INTERFACES)
        ScopedListenerApi proxiedListener() {
            return new ScopedListenerImpl();
        }
    }

    static class ScopedListenerImpl implements ScopedListenerApi {

        @Override
        @JetStreamListener(subject = "order.proxied")
        public void onProxiedOrder(String payload) {
        }
    }
}
