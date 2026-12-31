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
 * 声明 Core NATS 订阅监听器（至多一次投递，适用于在线通知与事件广播）。
 * <p>
 * 方法返回值仅允许 {@code void} 或 {@code CompletableFuture<Void>}，
 * 若需要请求响应回包请使用 {@link NatsResponder}。
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface NatsListener {

    @AliasFor("subject")
    String value() default "";

    /**
     * 订阅的 Subject，支持 {@code *} / {@code >} 通配符与 Spring {@code ${...}} 占位符。
     */
    @AliasFor("value")
    String subject() default "";

    /**
     * 队列组名称。为空表示普通订阅（同服务所有在线实例都会收到）；
     * 非空表示加入该 Queue Group（同组内仅一个实例处理每条消息）。
     */
    String queueGroup() default "";

    /**
     * 单实例内并发处理上限。为空时采用全局默认配置；支持 {@code ${...}} 占位符。
     */
    String concurrency() default "";

    /**
     * 监听器逻辑标识，仅用于日志、指标与生命周期管理，不影响 NATS 协议语义。
     */
    String id() default "";

    /**
     * 是否随 Spring 容器自动启动，默认 true；支持 {@code ${...}} 占位符。
     */
    String autoStartup() default "";
}
