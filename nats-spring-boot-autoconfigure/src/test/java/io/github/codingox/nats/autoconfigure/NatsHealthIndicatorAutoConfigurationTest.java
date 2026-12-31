// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import io.github.codingox.nats.observability.NatsHealthIndicator;
import io.nats.client.Connection;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link NatsHealthIndicatorAutoConfiguration} 条件装配与可选依赖隔离测试。
 */
class NatsHealthIndicatorAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(NatsHealthIndicatorAutoConfiguration.class));

    @Test
    void shouldRegisterHealthIndicatorWhenActuatorAndConnectionPresent() {
        contextRunner
                .withUserConfiguration(MockConnectionConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasBean("natsHealthIndicator");
                    assertThat(context.getBean("natsHealthIndicator")).isInstanceOf(NatsHealthIndicator.class);
                });
    }

    @Test
    void shouldSkipGracefullyWhenActuatorAbsent() {
        contextRunner
                .withClassLoader(new FilteredClassLoader("org.springframework.boot.actuate"))
                .withUserConfiguration(MockConnectionConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean("natsHealthIndicator");
                });
    }

    @Test
    void shouldNotRegisterWhenNoConnectionBeanPresent() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean("natsHealthIndicator");
        });
    }

    @Test
    void shouldRespectManagementHealthNatsEnabledFalse() {
        contextRunner
                .withUserConfiguration(MockConnectionConfig.class)
                .withPropertyValues("management.health.nats.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean("natsHealthIndicator"));
    }

    @Test
    void shouldRespectManagementHealthDefaultsEnabledFalse() {
        contextRunner
                .withUserConfiguration(MockConnectionConfig.class)
                .withPropertyValues("management.health.defaults.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean("natsHealthIndicator"));
    }

    @Test
    void shouldAllowManagementHealthNatsEnabledTrueToOverrideDefaultsFalse() {
        contextRunner
                .withUserConfiguration(MockConnectionConfig.class)
                .withPropertyValues(
                        "management.health.defaults.enabled=false",
                        "management.health.nats.enabled=true")
                .run(context -> assertThat(context).hasBean("natsHealthIndicator"));
    }

    @Test
    void shouldNotRegisterWhenNatsDisabled() {
        contextRunner
                .withUserConfiguration(MockConnectionConfig.class)
                .withPropertyValues("nats.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean("natsHealthIndicator"));
    }

    @Test
    void shouldBackOffWhenCustomNatsHealthIndicatorPresent() {
        contextRunner
                .withUserConfiguration(MockConnectionConfig.class, CustomHealthIndicatorConfig.class)
                .run(context -> {
                    assertThat(context).hasBean("natsHealthIndicator");
                    HealthIndicator bean = context.getBean("natsHealthIndicator", HealthIndicator.class);
                    assertThat(bean).isNotInstanceOf(NatsHealthIndicator.class);
                    assertThat(bean.health().getDetails()).containsEntry("custom", true);
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class MockConnectionConfig {
        @Bean
        Connection connection() {
            Connection connection = mock(Connection.class);
            when(connection.getStatus()).thenReturn(Connection.Status.CONNECTED);
            return connection;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomHealthIndicatorConfig {
        @Bean
        HealthIndicator natsHealthIndicator() {
            return () -> Health.up().withDetail("custom", true).build();
        }
    }
}
