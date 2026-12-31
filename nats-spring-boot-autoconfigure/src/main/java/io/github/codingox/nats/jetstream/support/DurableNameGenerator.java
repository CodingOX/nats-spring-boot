// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

import io.github.codingox.nats.exception.NatsConfigurationException;
import org.springframework.lang.Nullable;

/**
 * JetStream Durable 确定性命名推导工具（发布后锁定兼容）。
 * <p>
 * 算法规范：{@code {appPart}--{subjectPart}--{shortHash}}
 * <ul>
 *     <li>{@code shortHash}：对 {@code rawAppName + "\0" + rawSubject} 计算 SHA-256 取前 8 位小写十六进制；</li>
 *     <li>不使用 Java 类名、方法名或实例 ID，确保重构代码与多实例扩缩容不会改变消费身份；</li>
 *     <li>可读段仅保留 NATS 允许的 {@code [A-Za-z0-9_-]}，清洗后为空时分别回退 {@code "app"} / {@code "sub"}。</li>
 * </ul>
 */
public final class DurableNameGenerator {

    private static final int MAX_APP_PART_LENGTH = 32;
    private static final int MAX_SUBJECT_PART_LENGTH = 48;

    private DurableNameGenerator() {
    }

    /**
     * 按规范推导稳定的 Durable 名称。
     *
     * @param rawAppName 应用名或 durable-prefix（不可为空）
     * @param rawSubject 监听 Subject（不可为空）
     * @return 符合 NATS Durable 命名约束的确定性名称
     */
    public static String generate(@Nullable String rawAppName, @Nullable String rawSubject) {
        if (rawAppName == null || rawAppName.isBlank()) {
            throw new NatsConfigurationException(
                    "Cannot derive JetStream durable name: 'spring.application.name' (or 'nats.jetstream.durable-prefix') "
                            + "is blank. Please configure an application name or specify 'durable' explicitly on @JetStreamListener.");
        }
        if (rawSubject == null || rawSubject.isBlank()) {
            throw new NatsConfigurationException(
                    "Cannot derive JetStream durable name: listener subject must not be blank.");
        }

        String shortHash = computeShortHash(rawAppName, rawSubject);
        String appPart = sanitizeSegment(rawAppName, MAX_APP_PART_LENGTH, "app");
        String subjectPart = sanitizeSubject(rawSubject);

        return appPart + "--" + subjectPart + "--" + shortHash;
    }

    /**
     * 对原始应用名与 Subject 使用空字符 {@code \0} 分隔后取 SHA-256 前 4 字节（8 位小写 hex），
     * 消除边界拼接碰撞（如 {@code "a-b"+"c"} 与 {@code "a"+"b-c"}）。
     */
    private static String computeShortHash(String rawAppName, String rawSubject) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] input = (rawAppName + "\0" + rawSubject).getBytes(StandardCharsets.UTF_8);
            byte[] hash = digest.digest(input);
            return HexFormat.of().formatHex(hash, 0, 4);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm not available", ex);
        }
    }

    private static String sanitizeSubject(String rawSubject) {
        // 先将 NATS 通配符与层级分隔符转为可读且合法的 Durable 字符
        String expanded = rawSubject
                .replace(".", "-")
                .replace("*", "any")
                .replace(">", "all");
        return sanitizeSegment(expanded, MAX_SUBJECT_PART_LENGTH, "sub");
    }

    private static String sanitizeSegment(String input, int maxLength, String fallback) {
        StringBuilder sb = new StringBuilder(Math.min(input.length(), maxLength));
        boolean lastWasDash = false;
        for (int i = 0; i < input.length(); i++) {
            char c = input.charAt(i);
            boolean legal = (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '_'
                    || c == '-';
            if (legal && c != '-') {
                sb.append(c);
                lastWasDash = false;
            } else {
                // 非法字符与连字符统一折叠为单个 '-'
                if (!lastWasDash && !sb.isEmpty()) {
                    sb.append('-');
                    lastWasDash = true;
                }
            }
        }
        // 截断至最大长度，并清理末尾可能残留的 '-'
        if (sb.length() > maxLength) {
            sb.setLength(maxLength);
        }
        while (!sb.isEmpty() && sb.charAt(sb.length() - 1) == '-') {
            sb.setLength(sb.length() - 1);
        }
        return sb.isEmpty() ? fallback : sb.toString();
    }
}
