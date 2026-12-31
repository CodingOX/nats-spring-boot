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
 * 标注在监听器方法参数上，用于提取 NATS 消息中的指定 Header 值。
 */
@Target(ElementType.PARAMETER)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface NatsHeader {

    @AliasFor("name")
    String value() default "";

    /**
     * 目标 Header 名称。
     */
    @AliasFor("value")
    String name() default "";

    /**
     * 该 Header 是否必须存在；为 true 且缺失（且未设置 defaultValue）时抛出反序列化异常。
     */
    boolean required() default true;

    /**
     * 当 Header 缺失时的回退默认值（空字符串表示无默认值）。
     */
    String defaultValue() default "";
}
