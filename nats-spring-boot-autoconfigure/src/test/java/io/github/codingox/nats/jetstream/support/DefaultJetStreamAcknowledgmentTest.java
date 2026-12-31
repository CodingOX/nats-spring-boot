// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import java.time.Duration;

import io.nats.client.Message;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * {@link DefaultJetStreamAcknowledgment} 单元测试：验证单次终态、续期守卫与撤销语义。
 */
class DefaultJetStreamAcknowledgmentTest {

    @Test
    void supportsInProgressWhileActiveThenSingleTerminalAck() {
        Message message = mock(Message.class);
        DefaultJetStreamAcknowledgment ack = new DefaultJetStreamAcknowledgment(message);

        assertThat(ack.isAcknowledged()).isFalse();
        ack.inProgress();
        ack.inProgress();
        ack.ack();
        assertThat(ack.isAcknowledged()).isTrue();

        verify(message, times(2)).inProgress();
        verify(message, times(1)).ack();

        // 进入终态后禁止再次确认或续期
        assertThatThrownBy(ack::ack).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ack::nak).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> ack.nakWithDelay(Duration.ofSeconds(1))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ack::term).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ack::inProgress).isInstanceOf(IllegalStateException.class);

        // 终态后 revoke 返回 false 且不改变已确认状态
        assertThat(ack.revoke()).isFalse();
        assertThat(ack.isAcknowledged()).isTrue();
    }

    @Test
    void validatesNakWithDelayBeforeMutatingState() {
        Message message = mock(Message.class);
        DefaultJetStreamAcknowledgment ack = new DefaultJetStreamAcknowledgment(message);

        assertThatThrownBy(() -> ack.nakWithDelay(null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ack.nakWithDelay(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ack.nakWithDelay(Duration.ofMillis(-1))).isInstanceOf(IllegalArgumentException.class);

        assertThat(ack.isAcknowledged()).isFalse();
        verify(message, never()).nakWithDelay(org.mockito.ArgumentMatchers.any());

        // 校验失败后仍保持 ACTIVE，可正常延迟重投
        ack.nakWithDelay(Duration.ofSeconds(2));
        assertThat(ack.isAcknowledged()).isTrue();
        verify(message).nakWithDelay(Duration.ofSeconds(2));
    }

    @Test
    void enforcesSingleTerminalForNakAndTerm() {
        Message nakMsg = mock(Message.class);
        DefaultJetStreamAcknowledgment nakAck = new DefaultJetStreamAcknowledgment(nakMsg);
        nakAck.nak();
        assertThat(nakAck.isAcknowledged()).isTrue();
        verify(nakMsg).nak();
        assertThatThrownBy(nakAck::term).isInstanceOf(IllegalStateException.class);

        Message termMsg = mock(Message.class);
        DefaultJetStreamAcknowledgment termAck = new DefaultJetStreamAcknowledgment(termMsg);
        termAck.term();
        assertThat(termAck.isAcknowledged()).isTrue();
        verify(termMsg).term();
        assertThatThrownBy(termAck::ack).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void revokeBlocksSubsequentConfirmationsAndIsIdempotent() {
        Message message = mock(Message.class);
        DefaultJetStreamAcknowledgment ack = new DefaultJetStreamAcknowledgment(message);

        assertThat(ack.revoke()).isTrue();
        assertThat(ack.revoke()).isFalse();
        assertThat(ack.isAcknowledged()).isFalse();

        assertThatThrownBy(ack::ack)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("revoked");
        assertThatThrownBy(ack::nak).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> ack.nakWithDelay(Duration.ofSeconds(1))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ack::term).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ack::inProgress).isInstanceOf(IllegalStateException.class);

        verify(message, never()).ack();
        verify(message, never()).nak();
        verify(message, never()).term();
        verify(message, never()).inProgress();
    }

    @Test
    void externalRevocationFlagBlocksSubsequentOperations() {
        Message message = mock(Message.class);
        java.util.concurrent.atomic.AtomicBoolean externallyRevoked =
                new java.util.concurrent.atomic.AtomicBoolean(false);
        DefaultJetStreamAcknowledgment ack =
                new DefaultJetStreamAcknowledgment(message, externallyRevoked::get);

        ack.inProgress();
        externallyRevoked.set(true);

        assertThatThrownBy(ack::ack)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("revoked");
        assertThatThrownBy(ack::nak).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> ack.nakWithDelay(Duration.ofSeconds(1))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ack::term).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(ack::inProgress).isInstanceOf(IllegalStateException.class);

        verify(message, times(1)).inProgress();
        verify(message, never()).ack();
        verify(message, never()).nak();
        verify(message, never()).term();
        assertThat(ack.isAcknowledged()).isFalse();
        assertThat(ack.revoke()).isFalse();
    }

    @Test
    void revokeDoesNotBlockWhileInProgressHoldsLockAndBlocksSubsequentAck() throws Exception {
        Message message = mock(Message.class);
        java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
        org.mockito.Mockito.doAnswer(inv -> {
            entered.countDown();
            release.await(3, java.util.concurrent.TimeUnit.SECONDS);
            return null;
        }).when(message).inProgress();

        DefaultJetStreamAcknowledgment ack = new DefaultJetStreamAcknowledgment(message);
        Thread worker = Thread.ofVirtual().start(ack::inProgress);
        assertThat(entered.await(2, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

        long start = System.currentTimeMillis();
        assertThat(ack.revoke()).isTrue();
        assertThat(System.currentTimeMillis() - start).isLessThan(300);
        assertThat(ack.revoke()).isFalse();

        release.countDown();
        worker.join(2000);

        assertThatThrownBy(ack::ack)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("revoked");
        verify(message, never()).ack();
    }
}
