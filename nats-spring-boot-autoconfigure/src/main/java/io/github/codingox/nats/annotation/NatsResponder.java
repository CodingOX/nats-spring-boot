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
 * 声明 Core NATS Request-Reply 响应端。
 * <p>
 * 默认自动加入 Queue Group（优先使用 {@code nats.core.default-responder-queue-group}，
 * 默认绑定 {@code spring.application.name}），避免同服务多实例部署时单个请求被重复执行。
 * 如确需关闭 Queue Group，可显式设置 {@code queueGroup = NatsResponder.NO_QUEUE_GROUP}。
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface NatsResponder {

    /**
     * 显式关闭默认 Queue Group 的哨兵常量。
     */
    String NO_QUEUE_GROUP = "__NONE__";

    @AliasFor("subject")
    String value() default "";

    /**
     * 响应的 Subject，支持 {@code *} / {@code >} 通配符与 Spring {@code ${...}} 占位符。
     */
    @AliasFor("value")
    String subject() default "";

    /**
     * 队列组名称。为空时使用全局默认 Responder 队列组。
     */
    String queueGroup() default "";

    /**
     * 单实例内并发处理上限。为空时采用全局默认配置；支持 {@code ${...}} 占位符。
     */
    String concurrency() default "";

    /**
     * 响应端逻辑标识，仅用于日志、指标与管理。
     */
    String id() default "";

    /**
     * 是否随 Spring 容器自动启动，默认 true；支持 {@code ${...}} 占位符。
     */
    String autoStartup() default "";
}
