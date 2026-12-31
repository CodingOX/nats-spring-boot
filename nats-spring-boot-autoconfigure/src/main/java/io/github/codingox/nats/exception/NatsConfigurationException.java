// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.exception;

/**
 * 启动期配置非法、方法签名不符合契约、Stream/Durable 解析冲突或严格漂移校验失败时抛出。
 */
public class NatsConfigurationException extends NatsException {

    public NatsConfigurationException(String message) {
        super(message);
    }

    public NatsConfigurationException(String message, Throwable cause) {
        super(message, cause);
    }
}
