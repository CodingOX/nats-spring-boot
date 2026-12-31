// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link ResponderError} 协议契约测试（验证 ASCII 错误码校验与 UTF-8 错误描述支持）。
 */
class ResponderErrorTest {

    @Test
    void shouldAcceptAsciiErrorCodeAndUtf8ErrorMessage() {
        ResponderError error = ResponderError.of("ORDER_NOT_FOUND", "订单不存在：ID=12345");
        assertThat(error.errorCode()).isEqualTo("ORDER_NOT_FOUND");
        assertThat(error.errorMessage()).isEqualTo("订单不存在：ID=12345");
        assertThat(error.extraHeaders()).isNull();
    }

    @Test
    void shouldRejectBlankOrNonAsciiErrorCode() {
        assertThatThrownBy(() -> ResponderError.of(" ", "msg"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ResponderError.of("订单错误", "msg"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ResponderError.of("ORDER ERROR", "msg"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ResponderError.of("ORDER\r\nINJECT", "msg"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ResponderError.of("ORDER\tERR", "msg"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
