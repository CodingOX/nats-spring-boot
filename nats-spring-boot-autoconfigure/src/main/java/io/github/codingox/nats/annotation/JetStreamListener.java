// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import org.springframework.core.annotation.AliasFor;

/**
 * 声明 JetStream 持久化 Pull Consumer 监听器（至少一次投递）。
 * <p>
 * 未显式填写的可选运行参数（空字符串或 {@link StartPolicy#DEFAULT}）仅用于新建 Consumer 时的默认配置，
 * 不会对服务端已存在的 Consumer 触发配置漂移告警。
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface JetStreamListener {

    @AliasFor("subject")
    String value() default "";

    /**
     * 监听过滤的 Subject，支持 {@code *} / {@code >} 通配符与 Spring {@code ${...}} 占位符。
     */
    @AliasFor("value")
    String subject() default "";

    /**
     * 目标 Stream 名称。为空时按「全局静态映射 → 服务端自动反查」优先级解析。
     */
    String stream() default "";

    /**
     * 持久消费者名称（Durable）。为空时按确定性算法推导；订单、支付等核心业务建议显式声明。
     */
    String durable() default "";

    /**
     * 确认模式：默认 {@link AckMode#AUTO}。
     */
    AckMode ackMode() default AckMode.AUTO;

    /**
     * 首次创建 Consumer 时的消费起点；对已存在的 Consumer 永不重置进度。
     */
    StartPolicy startPolicy() default StartPolicy.DEFAULT;

    /**
     * 单实例内并发上限；为空时取全局默认配置；支持 {@code ${...}} 占位符。
     */
    String concurrency() default "";

    /**
     * 本实例本地持有未完成消息总量上限（执行中 + 已拉取待执行 + 在途 Pull 额度）。
     * 为空时默认等于 concurrency；显式声明时必须 >= concurrency。
     */
    String prefetch() default "";

    /**
     * 显式声明 ACK 等待时间（如 {@code "30s"}）。为空时使用全局默认，不对已有 Consumer 触发漂移告警。
     */
    String ackWait() default "";

    /**
     * 显式声明最大总投递次数（含首次）。为空时使用全局默认，不对已有 Consumer 触发漂移告警。
     */
    String maxDeliver() default "";

    /**
     * 监听器逻辑标识，仅用于日志、指标与 Customizer 识别，不影响 Durable 名称。
     */
    String id() default "";

    /**
     * 是否随 Spring 容器自动启动，默认 true；支持 {@code ${...}} 占位符。
     */
    String autoStartup() default "";
}
