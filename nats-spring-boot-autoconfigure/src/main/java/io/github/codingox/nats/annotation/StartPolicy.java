// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.annotation;

/**
 * 新建 JetStream Consumer 时的首次消费起点策略。
 * <p>
 * 仅在服务端尚不存在对应 Durable Consumer、需要新建时生效；对已存在的 Consumer 永不重置消费进度。
 */
public enum StartPolicy {

    /**
     * 哨兵值：表示注解未显式声明，采用全局默认配置（nats.jetstream.consumer.start-policy）。
     */
    DEFAULT,

    /**
     * 从 Stream 中当前仍保留的最早匹配消息开始消费。
     */
    ALL,

    /**
     * 仅消费 Consumer 创建之后到达的新消息。
     */
    NEW
}
