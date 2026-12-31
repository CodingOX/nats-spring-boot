// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.listener.support;

import java.lang.reflect.InvocationTargetException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * 监听方法反射与异步异常统一解包工具（带防环保护）。
 * <p>
 * 仅剥离 {@link InvocationTargetException}、{@link CompletionException} 与 {@link ExecutionException}
 * 包装层，保留原始业务异常或编解码异常供上层错误处理扩展点精确识别。
 */
public final class ListenerExceptionUnwrapper {

    private ListenerExceptionUnwrapper() {
    }

    /**
     * 解包反射及异步包装异常，遇到自引用/循环 {@code cause} 链时安全停止。
     */
    public static Throwable unwrap(Throwable error) {
        if (error == null) {
            return new IllegalStateException("Listener invocation failed with null exception");
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = error;
        while (current != null && visited.add(current)) {
            Throwable next = null;
            if (current instanceof InvocationTargetException ite) {
                next = ite.getTargetException();
            } else if (current instanceof CompletionException || current instanceof ExecutionException) {
                next = current.getCause();
            } else {
                break;
            }
            if (next == null || visited.contains(next)) {
                break;
            }
            current = next;
        }
        return current;
    }
}
