// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
        // 内嵌空白与控制字符必须拒绝
        assertThat(NatsSubjectMatcher.covers("order.>", "order.bad name")).isFalse();
        assertThat(NatsSubjectMatcher.covers("order.*", "order.\t")).isFalse();
        assertThat(NatsSubjectMatcher.covers("order.>", "order.bad\r\nname")).isFalse();
    }

    @Test
    void shouldValidateSubjectsAndDistinguishPublishWildcards() {
        assertThat(NatsSubjectMatcher.isValidSubject("order.created")).isTrue();
        assertThat(NatsSubjectMatcher.isValidSubject("order.*.v1.>")).isTrue();
        assertThat(NatsSubjectMatcher.isValidPublishSubject("order.created")).isTrue();

        // 发布 Subject 禁止通配符
        assertThat(NatsSubjectMatcher.isValidPublishSubject("order.*")).isFalse();
        assertThat(NatsSubjectMatcher.isValidPublishSubject("order.>")).isFalse();

        // 空白、首尾点、空 token、非 ASCII 及控制字符均非法
        assertThat(NatsSubjectMatcher.isValidSubject(null)).isFalse();
        assertThat(NatsSubjectMatcher.isValidSubject("")).isFalse();
        assertThat(NatsSubjectMatcher.isValidSubject(" ")).isFalse();
        assertThat(NatsSubjectMatcher.isValidSubject(".order")).isFalse();
        assertThat(NatsSubjectMatcher.isValidSubject("order.")).isFalse();
        assertThat(NatsSubjectMatcher.isValidSubject("order.bad name")).isFalse();
        assertThat(NatsSubjectMatcher.isValidSubject("order.\tcreated")).isFalse();
        assertThat(NatsSubjectMatcher.isValidSubject("order.created\n")).isFalse();
        assertThat(NatsSubjectMatcher.isValidSubject("order.订单")).isFalse();

        assertThat(NatsSubjectMatcher.validateSubject("order.created", false)).isEqualTo("order.created");
        assertThatThrownBy(() -> NatsSubjectMatcher.validateSubject("order.*", false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NatsSubjectMatcher.validateSubject("order.bad name", true))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
