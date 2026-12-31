// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import java.time.Duration;

import io.github.codingox.nats.exception.NatsConfigurationException;
import io.nats.client.api.ConsumerConfiguration;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link EffectiveAckWindowCalculator} 单元测试：覆盖 {@code BackOff} 窗口优先级与短窗口安全校验。
 */
class EffectiveAckWindowCalculatorTest {

    @Test
    void computesEffectiveWindowWithBackOffPrecedenceAndDefaultAckWait() {
        ConsumerConfiguration cfg = ConsumerConfiguration.builder()
                .ackWait(Duration.ofSeconds(10))
                .backoff(Duration.ofMillis(900), Duration.ofSeconds(3), Duration.ofSeconds(15))
                .build();

        assertThat(EffectiveAckWindowCalculator.effectiveWindow(cfg, 1))
                .isEqualTo(Duration.ofMillis(900));
        assertThat(EffectiveAckWindowCalculator.effectiveWindow(cfg, 2))
                .isEqualTo(Duration.ofSeconds(3));
        assertThat(EffectiveAckWindowCalculator.effectiveWindow(cfg, 3))
                .isEqualTo(Duration.ofSeconds(15));
        // 超出 BackOff 槽位后回退到服务端 ackWait
        assertThat(EffectiveAckWindowCalculator.effectiveWindow(cfg, 4))
                .isEqualTo(Duration.ofSeconds(10));
        assertThat(EffectiveAckWindowCalculator.effectiveWindow(cfg, 0))
                .isEqualTo(Duration.ofSeconds(10));

        // 未设置 ackWait 时回退默认 30s
        ConsumerConfiguration empty = ConsumerConfiguration.builder().build();
        assertThat(EffectiveAckWindowCalculator.effectiveWindow(empty, 1))
                .isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void computesFirstAndSubsequentRenewalIntervals() {
        ConsumerConfiguration cfg = ConsumerConfiguration.builder()
                .ackWait(Duration.ofSeconds(3))
                .backoff(Duration.ofMillis(900), Duration.ofSeconds(12))
                .build();

        // 首次投递命中 900ms BackOff：首期与后续均为 900/3 = 300ms
        assertThat(EffectiveAckWindowCalculator.firstRenewalInterval(cfg, 1))
                .isEqualTo(Duration.ofMillis(300));
        assertThat(EffectiveAckWindowCalculator.subsequentRenewalInterval(cfg, 1))
                .isEqualTo(Duration.ofMillis(300));

        // 第 2 次投递命中 12s BackOff，但后续 inProgress() 按服务端 ackWait=3s 重置窗口，故取 min(12s, 3s) / 3 = 1s
        assertThat(EffectiveAckWindowCalculator.firstRenewalInterval(cfg, 2))
                .isEqualTo(Duration.ofSeconds(4));
        assertThat(EffectiveAckWindowCalculator.subsequentRenewalInterval(cfg, 2))
                .isEqualTo(Duration.ofSeconds(1));

        // 极小窗口保护下限 1ms
        ConsumerConfiguration tiny = ConsumerConfiguration.builder()
                .ackWait(Duration.ofMillis(2))
                .build();
        assertThat(EffectiveAckWindowCalculator.firstRenewalInterval(tiny, 1))
                .isEqualTo(Duration.ofMillis(1));
    }

    @Test
    void computesMinEffectiveWindowAcrossAckWaitAndBackOff() {
        ConsumerConfiguration cfg = ConsumerConfiguration.builder()
                .ackWait(Duration.ofSeconds(5))
                .backoff(Duration.ofMillis(450), Duration.ofSeconds(20))
                .build();

        assertThat(EffectiveAckWindowCalculator.minEffectiveWindow(cfg))
                .isEqualTo(Duration.ofMillis(450));
    }

    @Test
    void rejectsSub300msWindowAndAllowsShortWarningOrSafeWindow() {
        ConsumerConfiguration tooShortAckWait = ConsumerConfiguration.builder()
                .ackWait(Duration.ofMillis(299))
                .build();
        assertThatThrownBy(() -> EffectiveAckWindowCalculator.validateForAutoInProgress(
                "l1", "ORDERS", "d1", tooShortAckWait))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("auto-in-progress")
                .hasMessageContaining("ackWait");

        ConsumerConfiguration tooShortBackOff = ConsumerConfiguration.builder()
                .ackWait(Duration.ofSeconds(10))
                .backoff(Duration.ofMillis(200), Duration.ofSeconds(5))
                .build();
        assertThatThrownBy(() -> EffectiveAckWindowCalculator.validateForAutoInProgress(
                "l2", "ORDERS", "d2", tooShortBackOff))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("auto-in-progress")
                .hasMessageContaining("backOff");

        ConsumerConfiguration warnWindow = ConsumerConfiguration.builder()
                .ackWait(Duration.ofMillis(300))
                .build();
        assertThatCode(() -> EffectiveAckWindowCalculator.validateForAutoInProgress(
                "l3", "ORDERS", "d3", warnWindow))
                .doesNotThrowAnyException();

        ConsumerConfiguration safeWindow = ConsumerConfiguration.builder()
                .ackWait(Duration.ofSeconds(2))
                .build();
        assertThatCode(() -> EffectiveAckWindowCalculator.validateForAutoInProgress(
                "l4", "ORDERS", "d4", safeWindow))
                .doesNotThrowAnyException();
    }
}
