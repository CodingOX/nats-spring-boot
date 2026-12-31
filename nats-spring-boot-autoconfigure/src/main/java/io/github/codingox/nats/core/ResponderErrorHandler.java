// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.core;

import io.nats.client.Message;

/**
 * {@link io.github.codingox.nats.annotation.NatsResponder} 异常到跨语言错误回包的映射扩展点。
 * <p>
 * 单例 Bean（通过 {@code @ConditionalOnMissingBean} 替换默认实现）。
 * 若本扩展点自身抛出异常，或返回的 {@code extraHeaders} 含非法字符导致回包构造失败，
 * Starter 将记录 ERROR 日志并兜底返回 {@code X-Error-Code: INTERNAL_ERROR} 与 UTF-8 Body {@code "Internal error"}。
 */
@FunctionalInterface
public interface ResponderErrorHandler {

    /**
     * 将响应端处理异常转换为安全的跨语言错误契约。
     *
     * @param subject 触发请求的实际 Subject
     * @param message 原始请求消息
     * @param cause   已解包 {@code CompletionException}/{@code ExecutionException} 后的业务或编解码异常
     * @return 写入回包（{@code X-Error-Code} Header + UTF-8 Body）的错误契约
     */
    ResponderError handleError(String subject, Message message, Throwable cause);
}
