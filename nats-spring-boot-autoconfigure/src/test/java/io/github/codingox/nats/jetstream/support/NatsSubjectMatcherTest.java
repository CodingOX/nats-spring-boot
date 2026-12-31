package io.github.codingox.nats.jetstream.support;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class NatsSubjectMatcherTest {

    @Test
    void shouldCoverExactAndWildcardSubjects() {
        assertThat(NatsSubjectMatcher.covers("order.created", "order.created")).isTrue();
        assertThat(NatsSubjectMatcher.covers("order.*", "order.created")).isTrue();
        assertThat(NatsSubjectMatcher.covers("order.*", "order.*")).isTrue();
        assertThat(NatsSubjectMatcher.covers("order.>", "order.created")).isTrue();
        assertThat(NatsSubjectMatcher.covers("order.>", "order.v1.created")).isTrue();
        assertThat(NatsSubjectMatcher.covers("order.>", "order.*")).isTrue();
        assertThat(NatsSubjectMatcher.covers("order.>", "order.v1.>")).isTrue();
        assertThat(NatsSubjectMatcher.covers(">", "any.deep.subject")).isTrue();
    }

    @Test
    void shouldRejectNonCoveredOrInvalidSubjects() {
        assertThat(NatsSubjectMatcher.covers("order.*", "order.v1.created")).isFalse();
        assertThat(NatsSubjectMatcher.covers("order.*", "order.>")).isFalse();
        assertThat(NatsSubjectMatcher.covers("order.created", "order.*")).isFalse();
        assertThat(NatsSubjectMatcher.covers("order.>", "order")).isFalse();
        assertThat(NatsSubjectMatcher.covers("order.>.created", "order.a.created")).isFalse();
        assertThat(NatsSubjectMatcher.covers("order.a*b", "order.axb")).isFalse();
        assertThat(NatsSubjectMatcher.covers("order..created", "order..created")).isFalse();
    }
}
