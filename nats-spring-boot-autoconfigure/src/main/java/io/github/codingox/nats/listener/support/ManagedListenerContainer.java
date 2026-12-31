// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.listener.support;

import java.time.Duration;

/**
 * 供 {@link DefaultNatsListenerEndpointRegistry} 统一托管的内部监听容器契约。
 * <p>
 * 隔离 Core NATS（M3）与 JetStream（M5）具体容器实现，共享统一的生命周期与优雅停机协调机制。
 */
public interface ManagedListenerContainer {

    /**
     * 返回监听器全局唯一逻辑标识。
     */
    String getId();

    /**
     * 是否随 Spring 容器自动启动。
     */
    boolean isAutoStartup();

    /**
     * 返回当前容器是否处于运行状态。
     */
    boolean isRunning();

    /**
     * 返回当前容器是否正处于优雅停机排水状态。
     */
    default boolean isStopping() {
        return false;
    }

    /**
     * 启动监听容器（实现须保证幂等）。
     */
    void start();

    /**
     * 在给定宽限期内优雅停止监听容器（实现须保证幂等）。
     */
    void stop(Duration timeout);
}
