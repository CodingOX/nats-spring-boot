// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.observability;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.lang.Nullable;

/**
 * 基于 Micrometer 的 {@link NatsMetricsRecorder} 实现。
 * <p>
 * 仅使用低基数标签（绝不记录 {@code subject}）；所有指标记录均隔离 {@link RuntimeException}
 * 并做告警限流，确保监控后端异常绝不干扰业务收发、重试或确认主链路。
 */
public class MicrometerNatsMetricsRecorder implements NatsMetricsRecorder {

    public static final String METRIC_CORE_PUBLISH = "nats.core.publish";
    public static final String METRIC_CORE_REQUEST = "nats.core.request";
    public static final String METRIC_CORE_CONSUME = "nats.core.consume";
    public static final String METRIC_CORE_OVERLOAD = "nats.core.overload";
    public static final String METRIC_JETSTREAM_PUBLISH = "nats.jetstream.publish";
    public static final String METRIC_JETSTREAM_CONSUME = "nats.jetstream.consume";
    public static final String METRIC_JETSTREAM_RETRY = "nats.jetstream.retry";
    public static final String METRIC_JETSTREAM_ACK = "nats.jetstream.ack";

    private static final String UNKNOWN = "unknown";
    private static final long WARN_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30);
    private static final Log log = LogFactory.getLog(MicrometerNatsMetricsRecorder.class);

    private final MeterRegistry meterRegistry;
    private final AtomicLong lastWarnNanos = new AtomicLong(0L);

    public MicrometerNatsMetricsRecorder(MeterRegistry meterRegistry) {
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
    }

    @Override
    public void recordCorePublish(String outcome, long durationNanos) {
        recordTimer(METRIC_CORE_PUBLISH, durationNanos,
                "outcome", sanitize(outcome));
    }

    @Override
    public void recordCoreRequest(String outcome, long durationNanos) {
        recordTimer(METRIC_CORE_REQUEST, durationNanos,
                "outcome", sanitize(outcome));
    }

    @Override
    public void recordCoreConsume(String listenerId, String mode, String outcome, long durationNanos) {
        recordTimer(METRIC_CORE_CONSUME, durationNanos,
                "listener", sanitize(listenerId),
                "mode", sanitize(mode),
                "outcome", sanitize(outcome));
    }

    @Override
    public void recordCoreOverload(String listenerId, String mode) {
        recordCounter(METRIC_CORE_OVERLOAD,
                "listener", sanitize(listenerId),
                "mode", sanitize(mode));
    }

    @Override
    public void recordJetStreamPublish(String outcome, long durationNanos) {
        recordTimer(METRIC_JETSTREAM_PUBLISH, durationNanos,
                "outcome", sanitize(outcome));
    }

    @Override
    public void recordJetStreamConsume(String listenerId, String stream, String durable,
                                       String ackMode, String outcome, long durationNanos) {
        recordTimer(METRIC_JETSTREAM_CONSUME, durationNanos,
                "listener", sanitize(listenerId),
                "stream", sanitize(stream),
                "durable", sanitize(durable),
                "ack_mode", sanitize(ackMode),
                "outcome", sanitize(outcome));
    }

    @Override
    public void recordJetStreamRetry(String listenerId, String stream, String durable) {
        recordCounter(METRIC_JETSTREAM_RETRY,
                "listener", sanitize(listenerId),
                "stream", sanitize(stream),
                "durable", sanitize(durable));
    }

    @Override
    public void recordJetStreamAck(String listenerId, String stream, String durable, String action) {
        recordCounter(METRIC_JETSTREAM_ACK,
                "listener", sanitize(listenerId),
                "stream", sanitize(stream),
                "durable", sanitize(durable),
                "action", sanitize(action));
    }

    private void recordTimer(String name, long durationNanos, String... tags) {
        try {
            meterRegistry.timer(name, tags).record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
        } catch (RuntimeException ex) {
            logMetricFailure(name, ex);
        }
    }

    private void recordCounter(String name, String... tags) {
        try {
            meterRegistry.counter(name, tags).increment();
        } catch (RuntimeException ex) {
            logMetricFailure(name, ex);
        }
    }

    private void logMetricFailure(String metricName, RuntimeException ex) {
        long now = System.nanoTime();
        long prev = lastWarnNanos.get();
        if (prev == 0L || now - prev >= WARN_INTERVAL_NANOS) {
            if (lastWarnNanos.compareAndSet(prev, now)) {
                log.warn("Failed to record NATS metric '" + metricName + "': " + ex.getMessage());
            }
        } else if (log.isDebugEnabled()) {
            log.debug("Failed to record NATS metric '" + metricName + "'", ex);
        }
    }

    private static String sanitize(@Nullable String value) {
        if (value == null || value.isBlank()) {
            return UNKNOWN;
        }
        return value.trim();
    }
}
