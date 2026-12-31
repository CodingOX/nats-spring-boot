// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.listener;

import java.util.Set;

/**
 * NATS 监听容器公开生命周期管理入口。
 * <p>
 * 仅暴露按 {@code id} 查询、启停与状态检查的极简 API，不泄露底层容器实现细节，
 * 供 {@code autoStartup="false"} 场景及运维/测试按需控制监听容器。
 */
public interface NatsListenerEndpointRegistry {

    /**
     * 返回所有已注册监听器的逻辑标识快照（不可变集合）。
     */
    Set<String> getListenerIds();

    /**
     * 判断指定 {@code id} 的监听器是否已注册。
     */
    boolean containsListener(String id);

    /**
     * 判断指定 {@code id} 的监听器当前是否正在运行。
     *
     * @throws IllegalArgumentException 指定 {@code id} 不存在时抛出
     */
    boolean isRunning(String id);

    /**
     * 启动指定 {@code id} 的监听器（幂等）。
     *
     * @throws IllegalArgumentException 指定 {@code id} 不存在时抛出
     */
    void start(String id);

    /**
     * 停止指定 {@code id} 的监听器（幂等）。
     *
     * @throws IllegalArgumentException 指定 {@code id} 不存在时抛出
     */
    void stop(String id);

    /**
     * 是否存在任意正在运行的监听器。
     */
    boolean isRunning();

    /**
     * 启动全部已注册监听器（包含 {@code autoStartup=false} 的监听器）。
     */
    void startAll();

    /**
     * 停止全部正在运行的监听器。
     */
    void stopAll();
}
