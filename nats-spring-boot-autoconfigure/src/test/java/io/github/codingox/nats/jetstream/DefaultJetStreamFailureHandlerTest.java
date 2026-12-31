// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.time.Duration;

import io.github.codingox.nats.autoconfigure.NatsProperties;
import io.github.codingox.nats.exception.NatsNonRetryableException;
import io.github.codingox.nats.exception.NatsSerializationException;
import io.nats.client.Message;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * {@link DefaultJetStreamFailureHandler} 单元测试。
 */
class DefaultJetStreamFailureHandlerTest {

    @Test
    void validatesConstructorParameters() {
        assertThatThrownBy(() -> new DefaultJetStreamFailureHandler(
                Duration.ZERO, 2.0, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DefaultJetStreamFailureHandler(
                Duration.ofSeconds(1), Double.NaN, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DefaultJetStreamFailureHandler(
                Duration.ofSeconds(1), Double.POSITIVE_INFINITY, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DefaultJetStreamFailureHandler(
                Duration.ofSeconds(1), 0.5, Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DefaultJetStreamFailureHandler(
                Duration.ofSeconds(10), 2.0, Duration.ofSeconds(5)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void terminatesSerializationAndNonRetryableExceptionsEvenWhenExhausted() {
        DefaultJetStreamFailureHandler handler = new DefaultJetStreamFailureHandler(
                Duration.ofSeconds(1), 2.0, Duration.ofSeconds(30));

        assertThat(handler.handleFailure(context(1, 3, new NatsSerializationException("bad json"))))
                .isEqualTo(FailureAction.term());
        assertThat(handler.handleFailure(context(3, 3, new NatsNonRetryableException("poison"))))
                .isEqualTo(FailureAction.term());
    }

    @Test
    void naksWhenExhaustedAndAppliesExponentialBackoffOtherwise() {
        NatsProperties.Retry retry = new NatsProperties.Retry();
        retry.setInitialDelay(Duration.ofSeconds(1));
        retry.setMultiplier(2.0);
        retry.setMaxDelay(Duration.ofSeconds(5));
        DefaultJetStreamFailureHandler handler = new DefaultJetStreamFailureHandler(retry);

        assertThat(handler.handleFailure(context(1, 4, new RuntimeException("transient"))))
                .isEqualTo(FailureAction.nakWithDelay(Duration.ofSeconds(1)));
        assertThat(handler.handleFailure(context(2, 4, new RuntimeException("transient"))))
                .isEqualTo(FailureAction.nakWithDelay(Duration.ofSeconds(2)));
        assertThat(handler.handleFailure(context(3, 4, new RuntimeException("transient"))))
                .isEqualTo(FailureAction.nakWithDelay(Duration.ofSeconds(4)));
        assertThat(handler.handleFailure(context(4, 4, new RuntimeException("transient"))))
                .isEqualTo(FailureAction.nak());
    }

    @Test
    void handlesInfiniteRedeliveryWithoutOverflow() {
        DefaultJetStreamFailureHandler handler = new DefaultJetStreamFailureHandler(
                Duration.ofSeconds(1), 2.0, Duration.ofSeconds(30));

        FailureAction action = handler.handleFailure(context(10_000, -1, new RuntimeException("boom")));
        assertThat(action.type()).isEqualTo(FailureAction.Type.NAK_WITH_DELAY);
        assertThat(action.delay()).isEqualTo(Duration.ofSeconds(30));

        assertThat(handler.computeBackoffDelay(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(handler.computeBackoffDelay(0)).isEqualTo(Duration.ofSeconds(1));
        assertThat(handler.computeBackoffDelay(100_000)).isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void fallbackActionUsesBackoffOrNakEvenForNonRetryableCauses() {
        DefaultJetStreamFailureHandler handler = new DefaultJetStreamFailureHandler(
                Duration.ofMillis(500), 3.0, Duration.ofSeconds(5));

        assertThat(handler.fallbackAction(context(1, 3, new NatsNonRetryableException("x"))))
                .isEqualTo(FailureAction.nakWithDelay(Duration.ofMillis(500)));
        assertThat(handler.fallbackAction(context(2, 3, new RuntimeException("x"))))
                .isEqualTo(FailureAction.nakWithDelay(Duration.ofMillis(1500)));
        assertThat(handler.fallbackAction(context(3, 3, new RuntimeException("x"))))
                .isEqualTo(FailureAction.nak());
    }

    private static JetStreamFailureContext context(long deliveredCount, long maxDeliver, Throwable cause) {
        return new JetStreamFailureContext(
                "listener-1", "ORDERS", "d1", "order.created",
                10L, deliveredCount, maxDeliver, mock(Message.class), cause);
    }
}
