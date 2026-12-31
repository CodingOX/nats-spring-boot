// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import io.github.codingox.nats.observability.MicrometerNatsMetricsRecorder;
import io.github.codingox.nats.observability.NatsMetricsRecorder;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * NATS Micrometer 指标录制器自动装配。
 * <p>
 * 外层类签名不直接引用 {@code MeterRegistry}，确保未引入 {@code micrometer-core}
 * 的应用在类加载阶段绝不触发 {@link NoClassDefFoundError}。
 */
@AutoConfiguration(
        before = {NatsAutoConfiguration.class, JetStreamAutoConfiguration.class},
        afterName = {
                "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration",
                "org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration",
                "org.springframework.boot.actuate.autoconfigure.metrics.export.simple.SimpleMetricsExportAutoConfiguration"
        })
@ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry")
@ConditionalOnProperty(prefix = "nats", name = "enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnProperty(prefix = "nats.metrics", name = "enabled", havingValue = "true", matchIfMissing = true)
public class NatsMetricsAutoConfiguration {

    @Configuration(proxyBeanMethods = false)
    static class MicrometerConfiguration {

        @Bean
        @ConditionalOnBean(MeterRegistry.class)
        @ConditionalOnMissingBean(NatsMetricsRecorder.class)
        NatsMetricsRecorder natsMetricsRecorder(MeterRegistry meterRegistry) {
            return new MicrometerNatsMetricsRecorder(meterRegistry);
        }
    }
}
