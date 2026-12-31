// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.autoconfigure.NatsProperties;
import io.github.codingox.nats.exception.JetStreamException;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.support.DurableNameGenerator;
import io.github.codingox.nats.jetstream.support.NatsSubjectMatcher;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.DeliverPolicy;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * JetStream Stream 与 Durable Consumer 资源管理器。
 * <p>
 * 核心治理原则：
 * <ul>
 *     <li>绝不调用 {@code updateStream}、{@code updateConsumer} 或 {@code addOrUpdateConsumer}，防止覆盖既有资源或重置消费进度；</li>
 *     <li>新建 Consumer 时按顺序执行 {@link JetStreamConsumerCustomizer}，并在发送服务端前强制复检核心语义；</li>
 *     <li>已有 Consumer 跳过 Customizer，语义不兼容一律启动失败，显式运行参数漂移按 {@code strictValidation} 告警或失败。</li>
 * </ul>
 */
public class JetStreamResourceManager {

    private static final Log log = LogFactory.getLog(JetStreamResourceManager.class);

    private static final int ERR_STREAM_NOT_FOUND = 10059;
    private static final int ERR_STREAM_NAME_EXISTS = 10058;
    private static final int ERR_CONSUMER_NOT_FOUND = 10014;
    private static final int ERR_CONSUMER_NAME_EXISTS = 10013;
    private static final int ERR_CONSUMER_ALREADY_EXISTS = 10148;

    private final JetStreamManagement jsm;
    private final NatsProperties.JetStream properties;
    private final Environment environment;
    private final JetStreamStreamResolver streamResolver;
    private final List<JetStreamConsumerCustomizer> customizers;

    public JetStreamResourceManager(JetStreamManagement jsm,
                                    NatsProperties.JetStream properties,
                                    Environment environment,
                                    JetStreamStreamResolver streamResolver,
                                    @Nullable List<JetStreamConsumerCustomizer> customizers) {
        if (jsm == null) {
            throw new IllegalArgumentException("jsm must not be null");
        }
        if (properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        if (environment == null) {
            throw new IllegalArgumentException("environment must not be null");
        }
        if (streamResolver == null) {
            throw new IllegalArgumentException("streamResolver must not be null");
        }
        this.jsm = jsm;
        this.properties = properties;
        this.environment = environment;
        this.streamResolver = streamResolver;
        this.customizers = customizers == null ? List.of() : List.copyOf(customizers);
    }

    /**
     * 按规格绑定或按需创建 Stream 与 Durable Consumer。
     */
    public JetStreamBinding bind(JetStreamResourceSpec spec) {
        validateSpec(spec);

        String durable = resolveDurable(spec);
        String streamName = streamResolver.resolveStream(spec.explicitStream(), spec.subject());

        StreamResolution streamRes = bindOrCreateStream(streamName, spec.subject());
        ConsumerResolution consumerRes = bindOrCreateConsumer(streamName, durable, spec, streamRes.info());

        String effectiveFilterSubject = StringUtils.hasText(
                consumerRes.info().getConsumerConfiguration().getFilterSubject())
                ? consumerRes.info().getConsumerConfiguration().getFilterSubject()
                : spec.subject();

        return new JetStreamBinding(
                streamName,
                durable,
                effectiveFilterSubject,
                streamRes.info(),
                consumerRes.info(),
                streamRes.created(),
                consumerRes.created()
        );
    }

    private void validateSpec(@Nullable JetStreamResourceSpec spec) {
        if (spec == null) {
            throw new NatsConfigurationException("JetStreamResourceSpec must not be null");
        }
        if (!NatsSubjectMatcher.isValidSubject(spec.subject())) {
            throw new NatsConfigurationException(
                    "Invalid NATS subject for JetStream binding: '" + spec.subject() + "'");
        }
        Duration ackWait = spec.explicitAckWait();
        if (ackWait != null && (ackWait.isZero() || ackWait.isNegative())) {
            throw new NatsConfigurationException(
                    "explicitAckWait must be positive for listener '" + spec.listenerId() + "', got: " + ackWait);
        }
        Integer maxDeliver = spec.explicitMaxDeliver();
        if (maxDeliver != null && maxDeliver != -1 && maxDeliver < 1) {
            throw new NatsConfigurationException(
                    "explicitMaxDeliver must be >= 1 or -1 for listener '" + spec.listenerId()
                            + "', got: " + maxDeliver);
        }
    }

    private String resolveDurable(JetStreamResourceSpec spec) {
        if (StringUtils.hasText(spec.explicitDurable())) {
            return spec.explicitDurable().trim();
        }
        String prefix = StringUtils.hasText(properties.getDurablePrefix())
                ? properties.getDurablePrefix()
                : environment.getProperty("spring.application.name");
        return DurableNameGenerator.generate(prefix, spec.subject());
    }

    private StreamResolution bindOrCreateStream(String streamName, String subject) {
        StreamInfo existing = getStreamInfoOrNull(streamName);
        if (existing != null) {
            validateExistingStream(streamName, subject, existing);
            return new StreamResolution(existing, false);
        }

        if (properties.getStreamProvisioning() == ProvisioningMode.BIND_ONLY) {
            throw new NatsConfigurationException(
                    "JetStream stream '" + streamName + "' does not exist and streamProvisioning is BIND_ONLY "
                            + "(subject: '" + subject + "').");
        }

        Set<String> mappedSubjects = findStaticMappingSubjects(streamName);
        List<String> createSubjects;
        if (!mappedSubjects.isEmpty()) {
            boolean covered = mappedSubjects.stream().anyMatch(pattern -> NatsSubjectMatcher.covers(pattern, subject));
            if (!covered) {
                throw new NatsConfigurationException(
                        "Static stream mapping for '" + streamName + "' subjects " + mappedSubjects
                                + " does not cover listener subject '" + subject + "'.");
            }
            createSubjects = List.copyOf(mappedSubjects);
        } else {
            createSubjects = List.of(subject);
        }

        StreamConfiguration cfg = StreamConfiguration.builder()
                .name(streamName)
                .subjects(createSubjects)
                .build();
        try {
            StreamInfo created = jsm.addStream(cfg);
            return new StreamResolution(created, true);
        } catch (JetStreamApiException ex) {
            if (isStreamAlreadyExists(ex)) {
                // 并发创建冲突：重查一次并按已存在路径校验
                StreamInfo raced = getStreamInfoOrNull(streamName);
                if (raced != null) {
                    validateExistingStream(streamName, subject, raced);
                    return new StreamResolution(raced, false);
                }
            }
            throw new JetStreamException("Failed to create JetStream stream '" + streamName + "'", ex);
        } catch (IOException ex) {
            throw new JetStreamException("Failed to create JetStream stream '" + streamName + "'", ex);
        }
    }

    private void validateExistingStream(String streamName, String subject, StreamInfo streamInfo) {
        StreamConfiguration cfg = streamInfo.getConfiguration();
        List<String> serverSubjects = cfg.getSubjects() == null ? List.of() : cfg.getSubjects();

        // Mirror 流没有本地 subjects，跳过覆盖校验
        if (cfg.getMirror() == null) {
            boolean covered = serverSubjects.stream().anyMatch(s -> NatsSubjectMatcher.covers(s, subject));
            if (!covered) {
                throw new NatsConfigurationException(
                        "Existing JetStream stream '" + streamName + "' subjects " + serverSubjects
                                + " do not cover listener subject '" + subject + "'.");
            }
        }

        // 若静态映射中声明了同名 Stream，对比去重集合检测配置漂移
        Set<String> mappedSubjects = findStaticMappingSubjects(streamName);
        if (!mappedSubjects.isEmpty()) {
            Set<String> serverSubjectSet = new LinkedHashSet<>(serverSubjects);
            if (!mappedSubjects.equals(serverSubjectSet)) {
                String msg = "JetStream stream '" + streamName + "' subjects drift detected: "
                        + "static mapping=" + mappedSubjects + ", server=" + serverSubjectSet;
                if (properties.isStrictValidation()) {
                    throw new NatsConfigurationException(msg);
                }
                log.warn(msg);
            }
        }
    }

    private ConsumerResolution bindOrCreateConsumer(String streamName,
                                                    String durable,
                                                    JetStreamResourceSpec spec,
                                                    StreamInfo streamInfo) {
        ConsumerInfo existing = getConsumerInfoOrNull(streamName, durable);
        if (existing != null) {
            validateExistingConsumer(streamName, durable, spec, streamInfo, existing);
            return new ConsumerResolution(existing, false);
        }

        if (properties.getConsumerProvisioning() == ProvisioningMode.BIND_ONLY) {
            throw new NatsConfigurationException(
                    "JetStream consumer '" + durable + "' on stream '" + streamName
                            + "' does not exist and consumerProvisioning is BIND_ONLY.");
        }

        StartPolicy effectiveStart = (spec.explicitStartPolicy() != null
                && spec.explicitStartPolicy() != StartPolicy.DEFAULT)
                ? spec.explicitStartPolicy()
                : properties.getConsumer().getStartPolicy();
        DeliverPolicy deliverPolicy = (effectiveStart == StartPolicy.NEW)
                ? DeliverPolicy.New
                : DeliverPolicy.All;
        Duration ackWait = spec.explicitAckWait() != null
                ? spec.explicitAckWait()
                : properties.getConsumer().getAckWait();
        int maxDeliver = spec.explicitMaxDeliver() != null
                ? spec.explicitMaxDeliver()
                : properties.getConsumer().getMaxDeliver();

        ConsumerConfiguration.Builder builder = ConsumerConfiguration.builder()
                .durable(durable)
                .ackPolicy(AckPolicy.Explicit)
                .deliverPolicy(deliverPolicy)
                .filterSubject(spec.subject())
                .ackWait(ackWait)
                .maxDeliver(maxDeliver);

        String effectiveListenerId = StringUtils.hasText(spec.listenerId()) ? spec.listenerId() : durable;
        for (JetStreamConsumerCustomizer customizer : customizers) {
            customizer.customize(effectiveListenerId, streamName, durable, builder);
        }

        ConsumerConfiguration candidate;
        try {
            candidate = builder.build();
        } catch (IllegalArgumentException ex) {
            throw new NatsConfigurationException(
                    "Invalid ConsumerConfiguration produced by customizer for consumer '"
                            + durable + "' on stream '" + streamName + "': " + ex.getMessage(), ex);
        }
        validateCandidateConsumer(streamName, durable, spec, streamInfo, candidate);

        try {
            // 严禁调用 addOrUpdateConsumer 或 updateConsumer，避免覆盖或重置已有消费进度
            ConsumerInfo created = jsm.createConsumer(streamName, candidate);
            return new ConsumerResolution(created, true);
        } catch (JetStreamApiException ex) {
            if (isConsumerAlreadyExists(ex)) {
                ConsumerInfo raced = getConsumerInfoOrNull(streamName, durable);
                if (raced != null) {
                    validateExistingConsumer(streamName, durable, spec, streamInfo, raced);
                    return new ConsumerResolution(raced, false);
                }
            }
            throw new JetStreamException(
                    "Failed to create JetStream consumer '" + durable + "' on stream '" + streamName + "'", ex);
        } catch (IOException ex) {
            throw new JetStreamException(
                    "Failed to create JetStream consumer '" + durable + "' on stream '" + streamName + "'", ex);
        }
    }

    private void validateCandidateConsumer(String streamName,
                                           String durable,
                                           JetStreamResourceSpec spec,
                                           StreamInfo streamInfo,
                                           ConsumerConfiguration candidate) {
        validateConsumerCoreSemantics(streamName, durable, spec.subject(), streamInfo, candidate);

        if (!Objects.equals(durable, candidate.getDurable())) {
            throw new NatsConfigurationException(
                    "JetStreamConsumerCustomizer must not alter durable name from '" + durable
                            + "' to '" + candidate.getDurable() + "' on stream '" + streamName + "'.");
        }
        if (StringUtils.hasText(candidate.getName()) && !durable.equals(candidate.getName())) {
            throw new NatsConfigurationException(
                    "JetStreamConsumerCustomizer must not set consumer name '" + candidate.getName()
                            + "' different from durable '" + durable + "' on stream '" + streamName + "'.");
        }
        // jnats 将 Duration.ZERO / 负数归一化为 DURATION_UNSET (PT0S)，均在此拦截
        if (candidate.getAckWait() != null
                && (candidate.getAckWait().isZero() || candidate.getAckWait().isNegative())) {
            throw new NatsConfigurationException(
                    "Invalid ackWait " + candidate.getAckWait() + " produced by customizer for consumer '"
                            + durable + "' on stream '" + streamName + "'.");
        }
        if (candidate.maxDeliverWasSet()
                && (candidate.getMaxDeliver() == 0 || candidate.getMaxDeliver() < -1)) {
            throw new NatsConfigurationException(
                    "Invalid maxDeliver " + candidate.getMaxDeliver() + " produced by customizer for consumer '"
                            + durable + "' on stream '" + streamName + "'.");
        }
    }

    private void validateExistingConsumer(String streamName,
                                          String durable,
                                          JetStreamResourceSpec spec,
                                          StreamInfo streamInfo,
                                          ConsumerInfo existing) {
        ConsumerConfiguration actual = existing.getConsumerConfiguration();
        validateConsumerCoreSemantics(streamName, durable, spec.subject(), streamInfo, actual);

        // 仅校验注解显式声明的运行参数；未显式声明时绝不对比全局默认值
        if (spec.explicitAckWait() != null && !spec.explicitAckWait().equals(actual.getAckWait())) {
            handleParameterDrift("ackWait", streamName, durable,
                    spec.explicitAckWait(), actual.getAckWait());
        }
        if (spec.explicitMaxDeliver() != null
                && spec.explicitMaxDeliver().longValue() != actual.getMaxDeliver()) {
            handleParameterDrift("maxDeliver", streamName, durable,
                    spec.explicitMaxDeliver(), actual.getMaxDeliver());
        }

        // StartPolicy 仅在新建时生效，已有 Consumer 差异仅 INFO 提示，严格模式也不失败
        if (spec.explicitStartPolicy() != null && spec.explicitStartPolicy() != StartPolicy.DEFAULT) {
            DeliverPolicy expectedDeliver = (spec.explicitStartPolicy() == StartPolicy.NEW)
                    ? DeliverPolicy.New
                    : DeliverPolicy.All;
            if (actual.getDeliverPolicy() != expectedDeliver) {
                log.info("Existing JetStream consumer '" + durable + "' on stream '" + streamName
                        + "' uses deliverPolicy=" + actual.getDeliverPolicy()
                        + " (declared StartPolicy=" + spec.explicitStartPolicy()
                        + "); keeping existing consumer cursor unchanged.");
            }
        }
    }

    private void validateConsumerCoreSemantics(String streamName,
                                               String durable,
                                               String listenerSubject,
                                               StreamInfo streamInfo,
                                               ConsumerConfiguration cfg) {
        if (StringUtils.hasText(cfg.getDeliverSubject()) || StringUtils.hasText(cfg.getDeliverGroup())) {
            throw new NatsConfigurationException(
                    "JetStream consumer '" + durable + "' on stream '" + streamName
                            + "' must be a Pull consumer (deliverSubject/deliverGroup must be empty).");
        }
        if (cfg.getAckPolicy() != AckPolicy.Explicit) {
            throw new NatsConfigurationException(
                    "JetStream consumer '" + durable + "' on stream '" + streamName
                            + "' must use AckPolicy.Explicit, got: " + cfg.getAckPolicy());
        }
        validateFilterSubjectCompatibility(streamName, durable, listenerSubject, streamInfo, cfg);
    }

    private void validateFilterSubjectCompatibility(String streamName,
                                                    String durable,
                                                    String listenerSubject,
                                                    StreamInfo streamInfo,
                                                    ConsumerConfiguration cfg) {
        if (cfg.hasMultipleFilterSubjects()) {
            throw new NatsConfigurationException(
                    "JetStream consumer '" + durable + "' on stream '" + streamName
                            + "' uses multiple filterSubjects " + cfg.getFilterSubjects()
                            + ", which is incompatible with single listener subject '" + listenerSubject + "'.");
        }
        String filterSubject = cfg.getFilterSubject();
        if (StringUtils.hasText(filterSubject)) {
            if (!listenerSubject.equals(filterSubject)) {
                throw new NatsConfigurationException(
                        "JetStream consumer '" + durable + "' on stream '" + streamName
                                + "' filterSubject '" + filterSubject
                                + "' does not match listener subject '" + listenerSubject + "'.");
            }
            return;
        }
        // 无 filterSubject 时，仅当 Stream subjects 非空且全部被 listenerSubject 覆盖时兼容
        List<String> streamSubjects = streamInfo.getConfiguration().getSubjects();
        boolean allCovered = streamSubjects != null && !streamSubjects.isEmpty()
                && streamSubjects.stream().allMatch(s -> NatsSubjectMatcher.covers(listenerSubject, s));
        if (!allCovered) {
            throw new NatsConfigurationException(
                    "JetStream consumer '" + durable + "' on stream '" + streamName
                            + "' has no filterSubject and stream subjects " + streamSubjects
                            + " are not fully covered by listener subject '" + listenerSubject + "'.");
        }
    }

    private void handleParameterDrift(String paramName,
                                      String streamName,
                                      String durable,
                                      Object declaredValue,
                                      Object serverValue) {
        String message = "JetStream consumer '" + durable + "' on stream '" + streamName
                + "' parameter drift on " + paramName
                + ": declared=" + declaredValue + ", server=" + serverValue;
        if (properties.isStrictValidation()) {
            throw new NatsConfigurationException(message);
        }
        log.warn(message + "; binding with existing server configuration.");
    }

    private Set<String> findStaticMappingSubjects(String streamName) {
        List<NatsProperties.StreamMapping> mappings = properties.getStreams();
        if (mappings == null || mappings.isEmpty()) {
            return Set.of();
        }
        Set<String> result = new LinkedHashSet<>();
        for (NatsProperties.StreamMapping mapping : mappings) {
            if (mapping == null || mapping.getName() == null) {
                continue;
            }
            if (streamName.equals(mapping.getName().trim()) && mapping.getSubjects() != null) {
                for (String s : mapping.getSubjects()) {
                    if (StringUtils.hasText(s)) {
                        result.add(s);
                    }
                }
            }
        }
        return result;
    }

    @Nullable
    private StreamInfo getStreamInfoOrNull(String streamName) {
        try {
            return jsm.getStreamInfo(streamName);
        } catch (JetStreamApiException ex) {
            if (ex.getApiErrorCode() == ERR_STREAM_NOT_FOUND || ex.getErrorCode() == 404) {
                return null;
            }
            throw new JetStreamException("Failed to fetch info for JetStream stream '" + streamName + "'", ex);
        } catch (IOException ex) {
            throw new JetStreamException("Failed to fetch info for JetStream stream '" + streamName + "'", ex);
        }
    }

    @Nullable
    private ConsumerInfo getConsumerInfoOrNull(String streamName, String durable) {
        try {
            return jsm.getConsumerInfo(streamName, durable);
        } catch (JetStreamApiException ex) {
            if (ex.getApiErrorCode() == ERR_CONSUMER_NOT_FOUND || ex.getErrorCode() == 404) {
                return null;
            }
            throw new JetStreamException(
                    "Failed to fetch info for JetStream consumer '" + durable + "' on stream '" + streamName + "'",
                    ex);
        } catch (IOException ex) {
            throw new JetStreamException(
                    "Failed to fetch info for JetStream consumer '" + durable + "' on stream '" + streamName + "'",
                    ex);
        }
    }

    private static boolean isStreamAlreadyExists(JetStreamApiException ex) {
        if (ex.getApiErrorCode() == ERR_STREAM_NAME_EXISTS) {
            return true;
        }
        String desc = ex.getErrorDescription();
        return desc != null && desc.toLowerCase(Locale.ROOT).contains("already in use");
    }

    private static boolean isConsumerAlreadyExists(JetStreamApiException ex) {
        if (ex.getApiErrorCode() == ERR_CONSUMER_NAME_EXISTS
                || ex.getApiErrorCode() == ERR_CONSUMER_ALREADY_EXISTS) {
            return true;
        }
        String desc = ex.getErrorDescription();
        return ex.getErrorCode() == 400
                && desc != null
                && desc.toLowerCase(Locale.ROOT).contains("already exists");
    }

    private record StreamResolution(StreamInfo info, boolean created) {
    }

    private record ConsumerResolution(ConsumerInfo info, boolean created) {
    }
}
