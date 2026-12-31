// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

/**
 * JetStream AUTO 模式本地消费失败处理扩展点。
 * <p>
 * 单例 Bean（通过 {@code @ConditionalOnMissingBean} 替换默认实现）。
 * 注意：仅处理当前 JVM 实例捕获到的异常；若最后一次投递发生进程崩溃，需依赖服务端 Advisory。
 * 若本扩展点自身抛出异常，Starter 将记录 ERROR 日志并回退默认退避/最终失败策略。
 */
@FunctionalInterface
public interface JetStreamFailureHandler {

    FailureAction handleFailure(JetStreamFailureContext context);
}
