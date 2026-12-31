// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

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
    private static final Pattern VALID_DURABLE_PATTERN = Pattern.compile("^[A-Za-z0-9_-]+$");

    private final JetStreamManagement jsm;
    private final NatsProperties.JetStream properties;
    private final Environment environment;
    private final JetStreamStreamResolver streamResolver;
    private final List<JetStreamConsumerCustomizer> customizers;
    private final Map<String, Set<String>> staticMappingSubjectsSnapshot;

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
        // 构造期将静态映射 subjects 固化为不可变快照，避免运行期可变配置影响校验一致性
        this.staticMappingSubjectsSnapshot = snapshotStaticMappings(properties.getStreams());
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
        if (StringUtils.hasText(spec.explicitDurable())) {
            String trimmedDurable = spec.explicitDurable().trim();
            if (!VALID_DURABLE_PATTERN.matcher(trimmedDurable).matches()) {
                throw new NatsConfigurationException(
                        "Invalid explicitDurable '" + spec.explicitDurable()
                                + "' for listener '" + spec.listenerId()
                                + "': only [A-Za-z0-9_-] characters are allowed.");
            }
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

        // Mirror 流无本地 subjects，跳过覆盖校验与本地 subjects 静态映射漂移校验
        if (cfg.getMirror() == null) {
            boolean covered = serverSubjects.stream().anyMatch(s -> NatsSubjectMatcher.covers(s, subject));
            if (!covered) {
                throw new NatsConfigurationException(
                        "Existing JetStream stream '" + streamName + "' subjects " + serverSubjects
                                + " do not cover listener subject '" + subject + "'.");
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
        // 说明：jnats 2.27.0 会在 ConsumerConfiguration.Builder.maxDeliver 内部将 <= 0（含 0 与 -2）
        // 静默归一化为 -1（无限重投），因此无法在 build() 后从 candidate 区分非法意图，故不在此写不可达校验。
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
        // 无 filterSubject 时，Mirror 流因无本地 subjects，必须要求 Consumer 显式配置匹配的 filterSubject
        if (streamInfo.getConfiguration().getMirror() != null) {
            throw new NatsConfigurationException(
                    "Mirror stream '" + streamName + "' has no local subjects; consumer '" + durable
                            + "' must explicitly configure a matching filterSubject '" + listenerSubject + "'.");
        }
        // 普通 Stream 无 filterSubject 时，仅当 Stream subjects 非空且全部被 listenerSubject 覆盖时兼容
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
        return staticMappingSubjectsSnapshot.getOrDefault(streamName, Set.of());
    }

    private static Map<String, Set<String>> snapshotStaticMappings(
            @Nullable List<NatsProperties.StreamMapping> mappings) {
        if (mappings == null || mappings.isEmpty()) {
            return Map.of();
        }
        Map<String, Set<String>> temp = new LinkedHashMap<>();
        for (NatsProperties.StreamMapping mapping : mappings) {
            if (mapping == null || !StringUtils.hasText(mapping.getName()) || mapping.getSubjects() == null) {
                continue;
            }
            String key = mapping.getName().trim();
            Set<String> subjects = temp.computeIfAbsent(key, ignored -> new LinkedHashSet<>());
            for (String s : mapping.getSubjects()) {
                if (StringUtils.hasText(s)) {
                    subjects.add(s);
                }
            }
        }
        Map<String, Set<String>> immutable = new LinkedHashMap<>(temp.size());
        for (Map.Entry<String, Set<String>> entry : temp.entrySet()) {
            if (!entry.getValue().isEmpty()) {
                immutable.put(entry.getKey(), Collections.unmodifiableSet(entry.getValue()));
            }
        }
        return Collections.unmodifiableMap(immutable);
    }

    @Nullable
    private StreamInfo getStreamInfoOrNull(String streamName) {
        try {
            return jsm.getStreamInfo(streamName);
        } catch (JetStreamApiException ex) {
            int apiCode = ex.getApiErrorCode();
            // apiCode <= 0 兼容真实 jnats 的 Error.NOT_SET (-1) 与 mock 默认值 0
            if (apiCode == ERR_STREAM_NOT_FOUND || (apiCode <= 0 && ex.getErrorCode() == 404)) {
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
            int apiCode = ex.getApiErrorCode();
            // 仅在明确 10014 或无 apiErrorCode 且 HTTP 404 时视为 Consumer 不存在，避免吞并 10059 等其他错误
            if (apiCode == ERR_CONSUMER_NOT_FOUND || (apiCode <= 0 && ex.getErrorCode() == 404)) {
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
        int apiCode = ex.getApiErrorCode();
        if (apiCode == ERR_STREAM_NAME_EXISTS) {
            return true;
        }
        if (apiCode > 0) {
            return false;
        }
        String desc = ex.getErrorDescription();
        return desc != null && desc.toLowerCase(Locale.ROOT).contains("already in use");
    }

    private static boolean isConsumerAlreadyExists(JetStreamApiException ex) {
        int apiCode = ex.getApiErrorCode();
        if (apiCode == ERR_CONSUMER_NAME_EXISTS || apiCode == ERR_CONSUMER_ALREADY_EXISTS) {
            return true;
        }
        if (apiCode > 0) {
            return false;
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
