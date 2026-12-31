// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 验证 JetStreamFailureContext 严格兼容 NATS 原生 MaxDeliver = -1（无限重投）语义。
 */
class JetStreamFailureContextTest {

    @Test
    void shouldHandleUnlimitedAndBoundedMaxDeliverCorrectly() {
        // MaxDeliver = -1 表示无限重投，绝不能判定为 exhausted
        var unlimited = new JetStreamFailureContext(
                "l1", "ORDERS", "d1", "order.created", 1L, 1L, -1L, null, new RuntimeException("boom"));
        assertThat(unlimited.isExhausted()).isFalse();

        // MaxDeliver = 1 表示仅投递一次，首次失败即耗尽
        var single = new JetStreamFailureContext(
                "l1", "ORDERS", "d1", "order.created", 1L, 1L, 1L, null, new RuntimeException("boom"));
        assertThat(single.isExhausted()).isTrue();

        // MaxDeliver = 5：第 4 次未耗尽，第 5 次耗尽
        var fourth = new JetStreamFailureContext(
                "l1", "ORDERS", "d1", "order.created", 1L, 4L, 5L, null, new RuntimeException("boom"));
        var fifth = new JetStreamFailureContext(
                "l1", "ORDERS", "d1", "order.created", 1L, 5L, 5L, null, new RuntimeException("boom"));
        assertThat(fourth.isExhausted()).isFalse();
        assertThat(fifth.isExhausted()).isTrue();
    }
}
