// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import java.time.Duration;
import java.util.List;

import io.github.codingox.nats.exception.NatsConfigurationException;
import io.nats.client.api.ConsumerConfiguration;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.lang.Nullable;

/**
 * JetStream 有效 ACK 确认窗口计算与自动续期（{@code inProgress()}）安全阈值校验工具。
 * <p>
 * 遵循 §8.3 契约：
 * <ul>
 *     <li>若 Consumer 配置了 {@code BackOff} 且 {@code 1 <= deliveredCount <= backOff.size()}，
 *     优先以对应槽位时长作为当次投递的有效确认窗口，否则回退服务端 {@code ackWait}（缺省 30s）；</li>
 *     <li>首次续期间隔取 {@code effectiveWindow / 3}（下限 1ms）；后续续期因 {@code inProgress()}
 *     在部分 NATS 版本按 {@code ackWait} 重置窗口，保守取 {@code min(effectiveWindow, ackWait) / 3}；</li>
 *     <li>最小有效窗口 {@code < 300ms} 直接启动失败，{@code [300ms, 1s)} 允许启动但打印 {@code WARN}。</li>
 * </ul>
 */
public final class EffectiveAckWindowCalculator {

    private static final Log log = LogFactory.getLog(EffectiveAckWindowCalculator.class);

    public static final Duration MIN_SAFE_ACK_WINDOW = Duration.ofMillis(300);
    public static final Duration WARN_ACK_WINDOW_THRESHOLD = Duration.ofSeconds(1);
    public static final Duration DEFAULT_ACK_WAIT = Duration.ofSeconds(30);

    private static final Duration MIN_RENEWAL_INTERVAL = Duration.ofMillis(1);

    private EffectiveAckWindowCalculator() {
    }

    /**
     * 计算指定投递次数（1-based）的有效确认窗口。
     */
    public static Duration effectiveWindow(ConsumerConfiguration cfg, long deliveredCount) {
        Duration serverAckWait = resolveServerAckWait(cfg);
        List<Duration> backOff = cfg.getBackoff();
        if (backOff != null && !backOff.isEmpty() && deliveredCount >= 1 && deliveredCount <= backOff.size()) {
            Duration step = backOff.get((int) (deliveredCount - 1));
            if (isPositive(step)) {
                return step;
            }
        }
        return serverAckWait;
    }

    /**
     * 计算首次 {@code inProgress()} 续期延迟：{@code max(1ms, effectiveWindow / 3)}。
     */
    public static Duration firstRenewalInterval(ConsumerConfiguration cfg, long deliveredCount) {
        return divideByThreeClamped(effectiveWindow(cfg, deliveredCount));
    }

    /**
     * 计算后续 {@code inProgress()} 续期间隔：{@code max(1ms, min(effectiveWindow, serverAckWait) / 3)}。
     */
    public static Duration subsequentRenewalInterval(ConsumerConfiguration cfg, long deliveredCount) {
        Duration effective = effectiveWindow(cfg, deliveredCount);
        Duration serverAckWait = resolveServerAckWait(cfg);
        Duration conservative = effective.compareTo(serverAckWait) <= 0 ? effective : serverAckWait;
        return divideByThreeClamped(conservative);
    }

    /**
     * 计算 Consumer 配置中可能出现的最小有效确认窗口（{@code min(ackWait, min(positive backOff))}）。
     */
    public static Duration minEffectiveWindow(ConsumerConfiguration cfg) {
        Duration min = resolveServerAckWait(cfg);
        List<Duration> backOff = cfg.getBackoff();
        if (backOff != null) {
            for (Duration step : backOff) {
                if (isPositive(step) && step.compareTo(min) < 0) {
                    min = step;
                }
            }
        }
        return min;
    }

    /**
     * 在启用 {@code auto-in-progress} 时校验服务端 Consumer 的最小有效确认窗口是否可安全调度。
     */
    public static void validateForAutoInProgress(
            String listenerId,
            String stream,
            String durable,
            ConsumerConfiguration cfg) {
        Duration minWindow = minEffectiveWindow(cfg);
        if (minWindow.compareTo(MIN_SAFE_ACK_WINDOW) < 0) {
            throw new NatsConfigurationException(
                    "JetStream listener '" + listenerId + "' (stream='" + stream + "', durable='" + durable
                            + "') has effective ackWait/backOff minimum window " + minWindow
                            + ", which is below the safe auto-in-progress threshold " + MIN_SAFE_ACK_WINDOW
                            + ". Disable nats.jetstream.consumer.auto-in-progress or increase ackWait/backOff.");
        }
        if (minWindow.compareTo(WARN_ACK_WINDOW_THRESHOLD) < 0) {
            log.warn("JetStream listener '" + listenerId + "' (stream='" + stream + "', durable='" + durable
                    + "') has short effective ackWait/backOff window " + minWindow
                    + "; auto-in-progress renewal may face network/scheduling jitter.");
        }
    }

    private static Duration resolveServerAckWait(ConsumerConfiguration cfg) {
        Duration ackWait = cfg.getAckWait();
        return isPositive(ackWait) ? ackWait : DEFAULT_ACK_WAIT;
    }

    private static Duration divideByThreeClamped(Duration window) {
        Duration third = window.dividedBy(3);
        return third.compareTo(MIN_RENEWAL_INTERVAL) < 0 ? MIN_RENEWAL_INTERVAL : third;
    }

    private static boolean isPositive(@Nullable Duration duration) {
        return duration != null && !duration.isZero() && !duration.isNegative();
    }
}
