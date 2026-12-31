// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.support.NatsSubjectMatcher;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.util.StringUtils;

/**
 * {@link NatsProperties} 启动期 Fail-Fast 校验器。
 * <p>
 * 负责在建立底层 NATS 连接前集中拦截非法或互斥配置，避免运行时才暴露难以定位的异常。
 */
public class NatsPropertiesValidator {

    private static final Log log = LogFactory.getLog(NatsPropertiesValidator.class);

    /**
     * 校验全部 {@code nats.*} 配置项。
     *
     * @param properties 待校验的配置属性
     * @throws NatsConfigurationException 任一配置非法或存在互斥冲突时抛出
     */
    public void validate(NatsProperties properties) {
        if (properties == null) {
            throw new NatsConfigurationException("NatsProperties 不能为空");
        }

        validateServers(properties.getServers());
        requirePositive(properties.getConnectionTimeout(), "nats.connection-timeout");
        requirePositive(properties.getReconnectWait(), "nats.reconnect-wait");
        if (properties.getMaxReconnects() < -1) {
            throw new NatsConfigurationException(
                    "nats.max-reconnects 不能小于 -1（-1 表示无限重连，0 表示禁用重连），当前值: "
                            + properties.getMaxReconnects());
        }

        validateAuth(properties.getAuth());
        validateTls(properties.getTls());
        validateShutdown(properties.getShutdown());
        validateCore(properties.getCore());
        validateJetStream(properties.getJetstream());
    }

    private void validateServers(List<String> servers) {
        if (servers == null || servers.isEmpty()) {
            throw new NatsConfigurationException("nats.servers 不能为空，至少需要配置一个 NATS 服务地址");
        }
        for (int i = 0; i < servers.size(); i++) {
            String server = servers.get(i);
            if (!StringUtils.hasText(server)) {
                throw new NatsConfigurationException("nats.servers[" + i + "] 不能为空白字符串");
            }
        }
    }

    /**
     * 校验 4 种认证方式的完整性与互斥约束：
     * {@code username/password}、{@code token}、{@code credentials-file}、{@code nkey-seed}。
     */
    private void validateAuth(NatsProperties.Auth auth) {
        boolean hasUsername = StringUtils.hasText(auth.getUsername());
        boolean hasPassword = StringUtils.hasText(auth.getPassword());
        if (hasUsername ^ hasPassword) {
            throw new NatsConfigurationException(
                    "nats.auth.username 与 nats.auth.password 必须成对配置，禁止仅配置单边凭据");
        }

        List<String> configuredModes = new ArrayList<>(4);
        if (hasUsername) {
            configuredModes.add("username/password");
        }
        if (StringUtils.hasText(auth.getToken())) {
            configuredModes.add("token");
        }
        if (StringUtils.hasText(auth.getCredentialsFile())) {
            configuredModes.add("credentials-file");
        }
        if (StringUtils.hasText(auth.getNkeySeed())) {
            configuredModes.add("nkey-seed");
        }

        if (configuredModes.size() > 1) {
            throw new NatsConfigurationException(
                    "nats.auth 仅允许配置一种认证方式，当前混配了互斥方式: " + String.join(", ", configuredModes));
        }
    }

    private void validateTls(NatsProperties.Tls tls) {
        if (tls.isEnabled() && tls.isInsecure()) {
            log.warn("检测到 nats.tls.insecure=true，已跳过服务端 TLS 证书校验；该选项仅限本地测试环境使用，生产环境请务必关闭。");
        }
    }

    private void validateShutdown(NatsProperties.Shutdown shutdown) {
        requirePositive(shutdown.getListenerStopTimeout(), "nats.shutdown.listener-stop-timeout");
        requirePositive(shutdown.getDrainTimeout(), "nats.shutdown.drain-timeout");
    }

    private void validateCore(NatsProperties.Core core) {
        requirePositive(core.getRequestTimeout(), "nats.core.request-timeout");
        if (core.getAsyncTimeout() != null) {
            requirePositive(core.getAsyncTimeout(), "nats.core.async-timeout");
        }
        if (core.getDefaultConcurrency() <= 0) {
            throw new NatsConfigurationException(
                    "nats.core.default-concurrency 必须大于 0，当前值: " + core.getDefaultConcurrency());
        }
        if (core.getMaxPendingTasks() <= 0) {
            throw new NatsConfigurationException(
                    "nats.core.max-pending-tasks 必须大于 0，当前值: " + core.getMaxPendingTasks());
        }
    }

    private void validateJetStream(NatsProperties.JetStream jetStream) {
        if (StringUtils.hasText(jetStream.getDomain()) && StringUtils.hasText(jetStream.getPrefix())) {
            throw new NatsConfigurationException(
                    "nats.jetstream.domain 与 nats.jetstream.prefix 互斥，不能同时配置");
        }
        if (jetStream.getStreamProvisioning() == null) {
            throw new NatsConfigurationException("nats.jetstream.stream-provisioning 不能为空");
        }
        if (jetStream.getConsumerProvisioning() == null) {
            throw new NatsConfigurationException("nats.jetstream.consumer-provisioning 不能为空");
        }
        validateStreamMappings(jetStream.getStreams());
        requirePositive(jetStream.getPublishTimeout(), "nats.jetstream.publish-timeout");

        NatsProperties.Consumer consumer = jetStream.getConsumer();
        StartPolicy startPolicy = consumer.getStartPolicy();
        // StartPolicy.DEFAULT 仅用于 @JetStreamListener 注解区分“未显式覆盖”，全局配置必须明确为 ALL 或 NEW
        if (startPolicy == null || startPolicy == StartPolicy.DEFAULT) {
            throw new NatsConfigurationException(
                    "nats.jetstream.consumer.start-policy 不能为 null 或 DEFAULT，请显式配置为 ALL 或 NEW");
        }

        if (consumer.getConcurrency() <= 0) {
            throw new NatsConfigurationException(
                    "nats.jetstream.consumer.concurrency 必须大于 0，当前值: " + consumer.getConcurrency());
        }
        if (consumer.getPrefetch() > 0 && consumer.getPrefetch() < consumer.getConcurrency()) {
            throw new NatsConfigurationException(
                    "nats.jetstream.consumer.prefetch 显式配置时必须 >= concurrency，当前 prefetch="
                            + consumer.getPrefetch() + ", concurrency=" + consumer.getConcurrency());
        }
        requirePositive(consumer.getAckWait(), "nats.jetstream.consumer.ack-wait");
        if (consumer.getMaxDeliver() == 0 || consumer.getMaxDeliver() < -1) {
            throw new NatsConfigurationException(
                    "nats.jetstream.consumer.max-deliver 必须 >= 1 或为 -1（无限重投），当前值: "
                            + consumer.getMaxDeliver());
        }

        requirePositive(consumer.getAutoInProgress().getMaxDuration(),
                "nats.jetstream.consumer.auto-in-progress.max-duration");

        NatsProperties.Retry retry = consumer.getRetry();
        requirePositive(retry.getInitialDelay(), "nats.jetstream.consumer.retry.initial-delay");
        requirePositive(retry.getMaxDelay(), "nats.jetstream.consumer.retry.max-delay");
        if (retry.getMaxDelay().compareTo(retry.getInitialDelay()) < 0) {
            throw new NatsConfigurationException(
                    "nats.jetstream.consumer.retry.max-delay 不能小于 initial-delay，当前 maxDelay="
                            + retry.getMaxDelay() + ", initialDelay=" + retry.getInitialDelay());
        }
        if (!Double.isFinite(retry.getMultiplier()) || retry.getMultiplier() < 1.0) {
            throw new NatsConfigurationException(
                    "nats.jetstream.consumer.retry.multiplier 必须 >= 1.0 且为有限数值，当前值: "
                            + retry.getMultiplier());
        }
    }

    private void validateStreamMappings(List<NatsProperties.StreamMapping> streams) {
        if (streams == null || streams.isEmpty()) {
            return;
        }
        for (int i = 0; i < streams.size(); i++) {
            NatsProperties.StreamMapping mapping = streams.get(i);
            if (mapping == null || !StringUtils.hasText(mapping.getName())) {
                throw new NatsConfigurationException(
                        "nats.jetstream.streams[" + i + "].name 不能为空白字符串");
            }
            List<String> subjects = mapping.getSubjects();
            if (subjects == null || subjects.isEmpty()) {
                throw new NatsConfigurationException(
                        "nats.jetstream.streams[" + i + "] ('" + mapping.getName()
                                + "') 的 subjects 不能为空");
            }
            for (int j = 0; j < subjects.size(); j++) {
                String subject = subjects.get(j);
                if (!NatsSubjectMatcher.isValidSubject(subject)) {
                    throw new NatsConfigurationException(
                            "nats.jetstream.streams[" + i + "].subjects[" + j + "] ('"
                                    + subject + "') 不是合法的 NATS subject");
                }
            }
        }
    }

    private void requirePositive(Duration value, String propertyName) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new NatsConfigurationException(
                    propertyName + " 必须为正数时长（> 0），当前值: " + value);
        }
    }
}
