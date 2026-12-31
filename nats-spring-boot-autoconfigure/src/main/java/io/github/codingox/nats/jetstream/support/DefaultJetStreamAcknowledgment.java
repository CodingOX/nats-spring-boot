// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import io.github.codingox.nats.jetstream.JetStreamAcknowledgment;
import io.nats.client.Message;
import org.springframework.lang.Nullable;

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
    @Nullable
    private final Consumer<String> ackOutcomeCallback;
    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicBoolean revokedRequested = new AtomicBoolean(false);
    private volatile State state = State.ACTIVE;

    public DefaultJetStreamAcknowledgment(Message message) {
        this(message, () -> false, null);
    }

    /**
     * 构造支持外部撤销状态（如会话优雅停机宽限期过期）联动的确认句柄。
     */
    public DefaultJetStreamAcknowledgment(Message message, BooleanSupplier externalRevoked) {
        this(message, externalRevoked, null);
    }

    /**
     * 构造支持外部撤销状态及终态动作观测回调的确认句柄。
     */
    public DefaultJetStreamAcknowledgment(Message message,
                                          BooleanSupplier externalRevoked,
                                          @Nullable Consumer<String> ackOutcomeCallback) {
        this.message = Objects.requireNonNull(message, "message must not be null");
        this.externalRevoked = Objects.requireNonNull(externalRevoked, "externalRevoked must not be null");
        this.ackOutcomeCallback = ackOutcomeCallback;
    }

    @Override
    public void ack() {
        executeTerminal("ack", message::ack);
    }

    @Override
    public void nak() {
        executeTerminal("nak", message::nak);
    }

    @Override
    public void nakWithDelay(Duration delay) {
        // 参数合法性校验放在加锁与状态判断之前，避免非法入参误触或破坏状态
        if (delay == null || delay.isZero() || delay.isNegative()) {
            throw new IllegalArgumentException("delay must be a positive duration, got: " + delay);
        }
        executeTerminal("nak_delay", () -> message.nakWithDelay(delay));
    }

    @Override
    public void term() {
        executeTerminal("term", message::term);
    }

    @Override
    public void inProgress() {
        lock.lock();
        try {
            ensureActiveLocked();
            message.inProgress();
        } finally {
            // 嵌套 try/finally 确保即使 externalRevoked 抛异常也绝不跳过 lock.unlock()
            try {
                syncRevokedStateLocked();
            } finally {
                lock.unlock();
            }
        }
    }

    @Override
    public boolean isAcknowledged() {
        return state == State.TERMINAL;
    }

    /**
     * 优雅停机超时等场景下非阻塞撤销手动确认资格；绝不等待持锁中的网络 I/O（如 {@code inProgress()}）。
     * 仅首次从有效态发起撤销时返回 {@code true}。
     */
    public boolean revoke() {
        if (lock.tryLock()) {
            try {
                if (state != State.ACTIVE) {
                    return false;
                }
                state = State.REVOKED;
                return revokedRequested.compareAndSet(false, true);
            } finally {
                lock.unlock();
            }
        }
        // 锁被网络 I/O 占用时无阻塞置位，确保后续确认/续期立即感知撤销且不卡死停机
        if (state == State.TERMINAL) {
            return false;
        }
        return revokedRequested.compareAndSet(false, true);
    }

    private void executeTerminal(String actionName, Runnable action) {
        boolean transitioned = false;
        lock.lock();
        try {
            ensureActiveLocked();
            action.run();
            state = State.TERMINAL;
            transitioned = true;
        } finally {
            try {
                syncRevokedStateLocked();
            } finally {
                lock.unlock();
            }
        }
        // 在锁外执行观测回调并隔离异常，确保不影响终态语义也不持有确认锁
        if (transitioned && ackOutcomeCallback != null) {
            try {
                ackOutcomeCallback.accept(actionName);
            } catch (RuntimeException ignored) {
                // 观测回调异常绝不破坏已完成的 ACK/NAK/TERM 终态
            }
        }
    }

    private void syncRevokedStateLocked() {
        if (state == State.ACTIVE && (revokedRequested.get() || externalRevoked.getAsBoolean())) {
            state = State.REVOKED;
        }
    }

    private void ensureActiveLocked() {
        syncRevokedStateLocked();
        if (state == State.TERMINAL) {
            throw new IllegalStateException("Message has already been acknowledged or terminated");
        }
        if (state == State.REVOKED) {
            throw new IllegalStateException("Message acknowledgment eligibility has been revoked");
        }
    }
}
