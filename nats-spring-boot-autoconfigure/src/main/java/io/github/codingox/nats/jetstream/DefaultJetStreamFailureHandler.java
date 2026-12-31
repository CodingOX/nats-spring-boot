// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.time.Duration;
import java.util.Objects;

import io.github.codingox.nats.autoconfigure.NatsProperties;
import io.github.codingox.nats.exception.NatsNonRetryableException;
import io.github.codingox.nats.exception.NatsSerializationException;

/**
 * 默认 JetStream {@code AUTO} 模式失败处理器。
 * <p>
 * 处置优先级（严格对齐 §7.3）：
 * <ol>
 *     <li>{@link NatsSerializationException} 或 {@link NatsNonRetryableException} → {@link FailureAction#term()}</li>
 *     <li>已耗尽服务端 {@code effectiveMaxDeliver}（仅正数上限参与耗尽判定）→ {@link FailureAction#nak()}</li>
 *     <li>其余可重试异常 → 按溢出安全的指数退避执行 {@link FailureAction#nakWithDelay(Duration)}</li>
 * </ol>
 */
public class DefaultJetStreamFailureHandler implements JetStreamFailureHandler {

    private final Duration initialDelay;
    private final double multiplier;
    private final Duration maxDelay;

    public DefaultJetStreamFailureHandler(NatsProperties.Retry retry) {
        this(
                Objects.requireNonNull(retry, "retry must not be null").getInitialDelay(),
                retry.getMultiplier(),
                retry.getMaxDelay());
    }

    public DefaultJetStreamFailureHandler(Duration initialDelay, double multiplier, Duration maxDelay) {
        if (initialDelay == null || initialDelay.isZero() || initialDelay.isNegative()) {
            throw new IllegalArgumentException("initialDelay must be a positive duration, got: " + initialDelay);
        }
        if (maxDelay == null || maxDelay.isZero() || maxDelay.isNegative()) {
            throw new IllegalArgumentException("maxDelay must be a positive duration, got: " + maxDelay);
        }
        if (maxDelay.compareTo(initialDelay) < 0) {
            throw new IllegalArgumentException(
                    "maxDelay (" + maxDelay + ") must be >= initialDelay (" + initialDelay + ")");
        }
        if (!Double.isFinite(multiplier) || multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be finite and >= 1.0, got: " + multiplier);
        }
        this.initialDelay = initialDelay;
        this.multiplier = multiplier;
        this.maxDelay = maxDelay;
    }

    @Override
    public FailureAction handleFailure(JetStreamFailureContext context) {
        Objects.requireNonNull(context, "context must not be null");
        Throwable cause = context.cause();
        if (cause instanceof NatsSerializationException || cause instanceof NatsNonRetryableException) {
            return FailureAction.term();
        }
        if (context.isExhausted()) {
            return FailureAction.nak();
        }
        return FailureAction.nakWithDelay(computeBackoffDelay(context.deliveredCount()));
    }

    /**
     * 自定义 {@link JetStreamFailureHandler} 抛出异常或返回 {@code null} 时的兜底策略：
     * 耗尽则返回普通 {@code NAK}，否则返回有上限的退避 {@code NAK_WITH_DELAY}。
     */
    public FailureAction fallbackAction(JetStreamFailureContext context) {
        Objects.requireNonNull(context, "context must not be null");
        if (context.isExhausted()) {
            return FailureAction.nak();
        }
        return FailureAction.nakWithDelay(computeBackoffDelay(context.deliveredCount()));
    }

    /**
     * 计算第 {@code deliveredCount} 次（1-based）投递失败后的退避延迟，迭代封顶防止无限重投场景溢出。
     */
    public Duration computeBackoffDelay(long deliveredCount) {
        long exponent = Math.max(0L, deliveredCount - 1L);
        if (exponent == 0L || multiplier == 1.0) {
            return initialDelay;
        }
        double currentNanos = toNanosDouble(initialDelay);
        double maxNanos = toNanosDouble(maxDelay);
        for (long i = 0; i < exponent; i++) {
            // 提前封顶并退出，避免 deliveredCount=10000 等无限重投场景循环退化或浮点溢出
            if (currentNanos >= maxNanos) {
                return maxDelay;
            }
            double next = currentNanos * multiplier;
            if (!Double.isFinite(next) || next >= maxNanos) {
                return maxDelay;
            }
            currentNanos = next;
        }
        long roundedNanos = Math.max(1L, Math.round(currentNanos));
        Duration candidate = Duration.ofNanos(roundedNanos);
        return candidate.compareTo(maxDelay) > 0 ? maxDelay : candidate;
    }

    private static double toNanosDouble(Duration duration) {
        return duration.getSeconds() * 1_000_000_000.0 + duration.getNano();
    }
}
