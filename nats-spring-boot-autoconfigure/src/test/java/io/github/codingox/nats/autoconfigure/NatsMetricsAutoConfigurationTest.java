// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import io.github.codingox.nats.observability.MicrometerNatsMetricsRecorder;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link NatsMetricsAutoConfiguration} 条件装配与可选依赖隔离测试。
 */
class NatsMetricsAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(NatsMetricsAutoConfiguration.class));

    @Test
    void shouldRegisterMicrometerRecorderWhenMeterRegistryPresent() {
        contextRunner
                .withUserConfiguration(MeterRegistryConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(NatsMetricsRecorder.class);
                    assertThat(context.getBean(NatsMetricsRecorder.class))
                            .isInstanceOf(MicrometerNatsMetricsRecorder.class);
                });
    }

    @Test
    void shouldSkipGracefullyWhenMicrometerAbsent() {
        contextRunner
                .withClassLoader(new FilteredClassLoader("io.micrometer"))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(NatsMetricsRecorder.class);
                });
    }

    @Test
    void shouldNotRegisterWhenNoMeterRegistryBeanPresent() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(NatsMetricsRecorder.class);
        });
    }

    @Test
    void shouldNotRegisterWhenMetricsDisabled() {
        contextRunner
                .withUserConfiguration(MeterRegistryConfig.class)
                .withPropertyValues("nats.metrics.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(NatsMetricsRecorder.class));
    }

    @Test
    void shouldNotRegisterWhenNatsDisabled() {
        contextRunner
                .withUserConfiguration(MeterRegistryConfig.class)
                .withPropertyValues("nats.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(NatsMetricsRecorder.class));
    }

    @Test
    void shouldBackOffWhenUserProvidesCustomRecorder() {
        contextRunner
                .withUserConfiguration(MeterRegistryConfig.class, CustomRecorderConfig.class)
                .run(context -> {
                    assertThat(context).hasSingleBean(NatsMetricsRecorder.class);
                    assertThat(context.getBean(NatsMetricsRecorder.class))
                            .isSameAs(context.getBean("customRecorder"));
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class MeterRegistryConfig {
        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomRecorderConfig {
        @Bean
        NatsMetricsRecorder customRecorder() {
            return NatsMetricsRecorder.noop();
        }
    }
}
