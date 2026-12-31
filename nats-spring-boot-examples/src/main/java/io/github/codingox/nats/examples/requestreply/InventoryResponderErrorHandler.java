// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.examples.requestreply;

import io.github.codingox.nats.core.DefaultResponderErrorHandler;
import io.github.codingox.nats.core.ResponderError;
import io.github.codingox.nats.core.ResponderErrorHandler;
import io.nats.client.Message;
import org.springframework.stereotype.Component;

/**
 * 自定义响应端异常处理器：将 {@link InsufficientStockException} 映射为
 * {@code X-Error-Code: INSUFFICIENT_STOCK} + UTF-8 中文描述 Body。
 */
@Component
public class InventoryResponderErrorHandler implements ResponderErrorHandler {

    private final DefaultResponderErrorHandler delegate = new DefaultResponderErrorHandler(false);

    @Override
    public ResponderError handleError(String subject, Message message, Throwable cause) {
        if (cause instanceof InsufficientStockException ex) {
            return ResponderError.of("INSUFFICIENT_STOCK", ex.getMessage());
        }
        return delegate.handleError(subject, message, cause);
    }
}
