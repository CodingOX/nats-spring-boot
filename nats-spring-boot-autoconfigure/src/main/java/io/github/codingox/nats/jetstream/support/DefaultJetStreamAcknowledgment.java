// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

import io.github.codingox.nats.jetstream.JetStreamAcknowledgment;
import io.nats.client.Message;

/**
 * {@link JetStreamAcknowledgment} 默认实现，强制单次终态语义并支持停机超时撤销。
 * <p>
 * 状态转移：{@code ACTIVE -> TERMINAL}（任一终态动作成功）或 {@code ACTIVE -> REVOKED}（优雅停机超时撤销）。
 * 使用 {@link ReentrantLock} 保证确认与撤销互斥，避免 JDK 21 虚拟线程 Pinning。
 */
public final class DefaultJetStreamAcknowledgment implements JetStreamAcknowledgment {

    private enum State {
        ACTIVE,
        TERMINAL,
        REVOKED
    }

    private final Message message;
    private final BooleanSupplier externalRevoked;
    private final ReentrantLock lock = new ReentrantLock();
    private volatile State state = State.ACTIVE;

    public DefaultJetStreamAcknowledgment(Message message) {
        this(message, () -> false);
    }

    /**
     * 构造支持外部撤销状态（如会话优雅停机宽限期过期）联动的确认句柄。
     */
    public DefaultJetStreamAcknowledgment(Message message, BooleanSupplier externalRevoked) {
        this.message = Objects.requireNonNull(message, "message must not be null");
        this.externalRevoked = Objects.requireNonNull(externalRevoked, "externalRevoked must not be null");
    }

    @Override
    public void ack() {
        executeTerminal(message::ack);
    }

    @Override
    public void nak() {
        executeTerminal(message::nak);
    }

    @Override
    public void nakWithDelay(Duration delay) {
        // 参数合法性校验放在加锁与状态判断之前，避免非法入参误触或破坏状态
        if (delay == null || delay.isZero() || delay.isNegative()) {
            throw new IllegalArgumentException("delay must be a positive duration, got: " + delay);
        }
        executeTerminal(() -> message.nakWithDelay(delay));
    }

    @Override
    public void term() {
        executeTerminal(message::term);
    }

    @Override
    public void inProgress() {
        lock.lock();
        try {
            ensureActiveLocked();
            message.inProgress();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean isAcknowledged() {
        return state == State.TERMINAL;
    }

    /**
     * 优雅停机超时等场景下撤销手动确认资格；仅从 {@code ACTIVE} 转入 {@code REVOKED} 时返回 {@code true}。
     */
    public boolean revoke() {
        lock.lock();
        try {
            if (state != State.ACTIVE) {
                return false;
            }
            state = State.REVOKED;
            return true;
        } finally {
            lock.unlock();
        }
    }

    private void executeTerminal(Runnable action) {
        lock.lock();
        try {
            ensureActiveLocked();
            action.run();
            state = State.TERMINAL;
        } finally {
            lock.unlock();
        }
    }

    private void ensureActiveLocked() {
        if (state == State.ACTIVE && externalRevoked.getAsBoolean()) {
            state = State.REVOKED;
        }
        if (state == State.TERMINAL) {
            throw new IllegalStateException("Message has already been acknowledged or terminated");
        }
        if (state == State.REVOKED) {
            throw new IllegalStateException("Message acknowledgment eligibility has been revoked");
        }
    }
}
