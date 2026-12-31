// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.observability;

/**
 * NATS 核心与 JetStream 链路指标录制门面（零外部依赖）。
 * <p>
 * 契约约束：所有方法签名严禁接收 {@code subject} 参数，从 API 层面杜绝动态 Subject
 * 导致监控系统出现高基数标签爆炸。未接入 Micrometer 时自动回退 {@link #noop()} 空实现。
 */
public interface NatsMetricsRecorder {

    /**
     * 返回全局共享的空实现单例。
     */
    static NatsMetricsRecorder noop() {
        return NoopNatsMetricsRecorder.INSTANCE;
    }

    /**
     * 记录 Core NATS 发布指标。
     *
     * @param outcome       结果分类（如 {@code success} / {@code error}）
     * @param durationNanos 发布耗时（纳秒）
     */
    void recordCorePublish(String outcome, long durationNanos);

    /**
     * 记录 Core NATS Request-Reply 请求指标。
     *
     * @param outcome       结果分类（如 {@code success} / {@code timeout} / {@code no_responders} /
     *                      {@code remote_error} / {@code cancelled} / {@code error}）
     * @param durationNanos 往返耗时（纳秒）
     */
    void recordCoreRequest(String outcome, long durationNanos);

    /**
     * 记录 Core NATS 监听/响应消费指标。
     *
     * @param listenerId    低基数监听器 ID
     * @param mode          消费模式（{@code listener} / {@code responder}）
     * @param outcome       结果分类（{@code success} / {@code error} / {@code timeout} / {@code aborted}）
     * @param durationNanos 业务处理耗时（纳秒）
     */
    void recordCoreConsume(String listenerId, String mode, String outcome, long durationNanos);

    /**
     * 记录 Core NATS 等待队列满过载丢弃/拒绝计数。
     *
     * @param listenerId 低基数监听器 ID
     * @param mode       消费模式（{@code listener} / {@code responder}）
     */
    void recordCoreOverload(String listenerId, String mode);

    /**
     * 记录 JetStream 同步/异步发布指标。
     *
     * @param outcome       结果分类（{@code success} / {@code timeout} / {@code error}）
     * @param durationNanos 发布确认耗时（纳秒）
     */
    void recordJetStreamPublish(String outcome, long durationNanos);

    /**
     * 记录 JetStream Pull 消费指标。
     *
     * @param listenerId    低基数监听器 ID
     * @param stream        Stream 名称
     * @param durable       Durable Consumer 名称
     * @param ackMode       确认模式（{@code auto} / {@code manual}）
     * @param outcome       结果分类（{@code success} / {@code error} / {@code revoked}）
     * @param durationNanos 业务处理耗时（纳秒）
     */
    void recordJetStreamConsume(String listenerId, String stream, String durable,
                                String ackMode, String outcome, long durationNanos);

    /**
     * 记录 JetStream 重试投递触发计数。
     *
     * @param listenerId 低基数监听器 ID
     * @param stream     Stream 名称
     * @param durable    Durable Consumer 名称
     */
    void recordJetStreamRetry(String listenerId, String stream, String durable);

    /**
     * 记录 JetStream 消息确认/终止/撤销结果计数。
     *
     * @param listenerId 低基数监听器 ID
     * @param stream     Stream 名称
     * @param durable    Durable Consumer 名称
     * @param action     确认动作（{@code ack} / {@code nak} / {@code nak_delay} / {@code term} /
     *                   {@code revoked} / {@code unacknowledged}）
     */
    void recordJetStreamAck(String listenerId, String stream, String durable, String action);
}

final class NoopNatsMetricsRecorder implements NatsMetricsRecorder {

    static final NoopNatsMetricsRecorder INSTANCE = new NoopNatsMetricsRecorder();

    private NoopNatsMetricsRecorder() {
    }

    @Override
    public void recordCorePublish(String outcome, long durationNanos) {
    }

    @Override
    public void recordCoreRequest(String outcome, long durationNanos) {
    }

    @Override
    public void recordCoreConsume(String listenerId, String mode, String outcome, long durationNanos) {
    }

    @Override
    public void recordCoreOverload(String listenerId, String mode) {
    }

    @Override
    public void recordJetStreamPublish(String outcome, long durationNanos) {
    }

    @Override
    public void recordJetStreamConsume(String listenerId, String stream, String durable,
                                       String ackMode, String outcome, long durationNanos) {
    }

    @Override
    public void recordJetStreamRetry(String listenerId, String stream, String durable) {
    }

    @Override
    public void recordJetStreamAck(String listenerId, String stream, String durable, String action) {
    }
}
