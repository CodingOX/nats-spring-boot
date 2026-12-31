// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.time.Duration;
import java.util.Objects;

import org.springframework.lang.Nullable;

/**
 * JetStream AUTO 模式下本地异常处置动作。
 */
public record FailureAction(
        Type type,
        @Nullable Duration delay
) {

    public enum Type {
        /** 立即普通 NAK（常用于已达 MaxDeliver 触发服务端 MAX_DELIVERIES Advisory） */
        NAK,
        /** 延迟退避重投（调用 nakWithDelay） */
        NAK_WITH_DELAY,
        /** 终止投递（调用 term，触发服务端 MSG_TERMINATED Advisory） */
        TERM
    }

    public FailureAction {
        Objects.requireNonNull(type, "type must not be null");
        if (type == Type.NAK_WITH_DELAY && (delay == null || delay.isNegative() || delay.isZero())) {
            throw new IllegalArgumentException("NAK_WITH_DELAY requires a positive delay");
        }
    }

    public static FailureAction nak() {
        return new FailureAction(Type.NAK, null);
    }

    public static FailureAction nakWithDelay(Duration delay) {
        return new FailureAction(Type.NAK_WITH_DELAY, delay);
    }

    public static FailureAction term() {
        return new FailureAction(Type.TERM, null);
    }
}
