// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import io.github.codingox.nats.autoconfigure.NatsProperties;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.support.NatsSubjectMatcher;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * JetStream Stream 三级解析器。
 * <p>
 * 解析顺序：
 * <ol>
 *     <li>显式声明的 {@code stream}（最高优先级，跳过静态映射与服务端查询）；</li>
 *     <li>全局静态映射 {@code nats.jetstream.streams}（兼容生产最小权限，命中多个 Stream 直接报错）；</li>
 *     <li>服务端反查 {@link JetStreamManagement#getStreamNames(String)}（仅在唯一命中时成功）。</li>
 * </ol>
 */
public class JetStreamStreamResolver {

    private final JetStreamManagement jsm;
    private final List<StaticMappingSnapshot> staticMappings;

    public JetStreamStreamResolver(JetStreamManagement jsm,
                                   @Nullable List<NatsProperties.StreamMapping> staticMappings) {
        if (jsm == null) {
            throw new IllegalArgumentException("jsm must not be null");
        }
        this.jsm = jsm;
        this.staticMappings = snapshotMappings(staticMappings);
    }

    /**
     * 按三级优先级解析目标 Subject 归属的 Stream 名称。
     */
    public String resolveStream(@Nullable String explicitStream, @Nullable String subject) {
        if (!NatsSubjectMatcher.isValidSubject(subject)) {
            throw new NatsConfigurationException(
                    "Invalid NATS subject for JetStream stream resolution: '" + subject + "'");
        }

        // 第一级：显式 stream 优先，绝不访问静态映射或服务端
        if (StringUtils.hasText(explicitStream)) {
            return explicitStream.trim();
        }

        // 第二级：全局静态映射匹配（使用 LinkedHashSet 去重并保持配置顺序）
        Set<String> matched = new LinkedHashSet<>();
        for (StaticMappingSnapshot mapping : staticMappings) {
            if (!StringUtils.hasText(mapping.name())) {
                continue;
            }
            for (String pattern : mapping.subjects()) {
                if (NatsSubjectMatcher.covers(pattern, subject)) {
                    matched.add(mapping.name());
                    break;
                }
            }
        }
        if (matched.size() == 1) {
            return matched.iterator().next();
        }
        if (matched.size() > 1) {
            throw new NatsConfigurationException(
                    "Ambiguous static JetStream stream mappings for subject '" + subject
                            + "': matched streams " + matched
                            + ". Please specify 'stream' explicitly on @JetStreamListener.");
        }

        // 第三级：服务端反查
        List<String> serverStreams;
        try {
            serverStreams = jsm.getStreamNames(subject);
        } catch (IOException | JetStreamApiException ex) {
            throw new NatsConfigurationException(
                    "Failed to resolve JetStream stream from server for subject '" + subject
                            + "'. Please specify 'stream' explicitly or configure 'nats.jetstream.streams'.", ex);
        }

        if (serverStreams == null || serverStreams.isEmpty()) {
            throw new NatsConfigurationException(
                    "No JetStream stream found on server covering subject '" + subject
                            + "'. Please specify 'stream' explicitly or configure 'nats.jetstream.streams'.");
        }
        if (serverStreams.size() > 1) {
            throw new NatsConfigurationException(
                    "Multiple JetStream streams found on server covering subject '" + subject
                            + "': " + serverStreams
                            + ". Please specify 'stream' explicitly or configure 'nats.jetstream.streams'.");
        }
        return serverStreams.get(0);
    }

    private static List<StaticMappingSnapshot> snapshotMappings(
            @Nullable List<NatsProperties.StreamMapping> mappings) {
        if (mappings == null || mappings.isEmpty()) {
            return List.of();
        }
        List<StaticMappingSnapshot> snapshot = new ArrayList<>(mappings.size());
        for (NatsProperties.StreamMapping mapping : mappings) {
            if (mapping == null) {
                continue;
            }
            String trimmedName = mapping.getName() == null ? "" : mapping.getName().trim();
            List<String> subjectsCopy = mapping.getSubjects() == null
                    ? List.of()
                    : List.copyOf(mapping.getSubjects());
            snapshot.add(new StaticMappingSnapshot(trimmedName, subjectsCopy));
        }
        return List.copyOf(snapshot);
    }

    private record StaticMappingSnapshot(String name, List<String> subjects) {
    }
}
