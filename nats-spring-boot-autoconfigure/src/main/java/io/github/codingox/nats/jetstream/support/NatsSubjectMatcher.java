// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream.support;

import org.springframework.lang.Nullable;

/**
 * NATS 原生 Subject 合法性校验与通配符覆盖判断工具（支持 {@code *} 单级通配符与 {@code >} 尾部多级通配符）。
 * <p>
 * 职责分离：
 * <ul>
 *     <li>{@link #isValidSubject(String)} / {@link #isValidPublishSubject(String)} / {@link #validateSubject(String, boolean)}：
 *     统一校验 NATS Subject 语法合法性（供注解、发布、静态 Stream 映射复用）；</li>
 *     <li>{@link #covers(String, String)}：判断两个合法 Subject 之间的覆盖关系。</li>
 * </ul>
 */
public final class NatsSubjectMatcher {

    private NatsSubjectMatcher() {
    }

    /**
     * 判断给定字符串是否为合法的 NATS Subject（允许 {@code *} 与尾部 {@code >} 通配符）。
     */
    public static boolean isValidSubject(@Nullable String subject) {
        return isValidSubjectInternal(subject, true);
    }

    /**
     * 判断给定字符串是否为合法的发布 Subject（禁止通配符 {@code *} 与 {@code >}）。
     */
    public static boolean isValidPublishSubject(@Nullable String subject) {
        return isValidSubjectInternal(subject, false);
    }

    /**
     * 校验 Subject 合法性，非法时抛出 {@link IllegalArgumentException}。
     *
     * @param subject        待校验的 Subject
     * @param allowWildcards 是否允许通配符（订阅/过滤为 {@code true}，发布为 {@code false}）
     * @return 原样返回合法 Subject，便于链式使用
     */
    public static String validateSubject(@Nullable String subject, boolean allowWildcards) {
        if (!isValidSubjectInternal(subject, allowWildcards)) {
            throw new IllegalArgumentException(
                    "Invalid NATS subject" + (allowWildcards ? "" : " for publish") + ": '" + subject + "'");
        }
        return subject;
    }

    /**
     * 判断 {@code streamPattern} 是否完全覆盖 {@code targetSubject}（{@code targetSubject} 本身也可含通配符）。
     * <p>
     * 示例：
     * <ul>
     *     <li>{@code covers("order.>", "order.created")} → {@code true}</li>
     *     <li>{@code covers("order.>", "order.*")} → {@code true}</li>
     *     <li>{@code covers("order.>", "order.v1.>")} → {@code true}</li>
     *     <li>{@code covers("order.*", "order.created")} → {@code true}</li>
     *     <li>{@code covers("order.*", "order.>")} → {@code false}</li>
     * </ul>
     */
    public static boolean covers(@Nullable String streamPattern, @Nullable String targetSubject) {
        if (streamPattern == null || streamPattern.isEmpty()
                || targetSubject == null || targetSubject.isEmpty()) {
            return false;
        }
        String[] pTokens = streamPattern.split("\\.", -1);
        String[] tTokens = targetSubject.split("\\.", -1);
        if (!isValidSubjectTokens(pTokens, true) || !isValidSubjectTokens(tTokens, true)) {
            return false;
        }

        int pi = 0;
        int ti = 0;
        while (pi < pTokens.length && ti < tTokens.length) {
            String p = pTokens[pi];
            String t = tTokens[ti];

            // '>' 匹配剩余 1 个或多个 token（无论目标是具体 token、'*' 还是 '>'，均被覆盖）
            if (">".equals(p)) {
                return true;
            }
            // 若目标是 '>' 但模式不是 '>'，说明目标可匹配无限多级而模式只能匹配有限级，不覆盖
            if (">".equals(t)) {
                return false;
            }
            if (!"*".equals(p) && !p.equals(t)) {
                return false;
            }
            pi++;
            ti++;
        }
        return pi == pTokens.length && ti == tTokens.length;
    }

    private static boolean isValidSubjectInternal(@Nullable String subject, boolean allowWildcards) {
        if (subject == null || subject.isEmpty()) {
            return false;
        }
        return isValidSubjectTokens(subject.split("\\.", -1), allowWildcards);
    }

    private static boolean isValidSubjectTokens(String[] tokens, boolean allowWildcards) {
        for (int i = 0; i < tokens.length; i++) {
            String token = tokens[i];
            if (token.isEmpty()) {
                return false;
            }
            // NATS 规范：token 只能包含可见 ASCII 非空白字符（禁止空格、\t、\r、\n 及控制字符）
            for (int cIdx = 0; cIdx < token.length(); cIdx++) {
                char c = token.charAt(cIdx);
                if (c <= 0x20 || c >= 0x7F) {
                    return false;
                }
            }
            // NATS 规范：'>' 只能独立出现在最后一级 token
            if (token.contains(">")) {
                if (!allowWildcards || !">".equals(token) || i != tokens.length - 1) {
                    return false;
                }
            }
            // '*' 只能作为独立 token 出现
            if (token.contains("*")) {
                if (!allowWildcards || !"*".equals(token)) {
                    return false;
                }
            }
        }
        return true;
    }
}
