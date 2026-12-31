package io.github.codingox.nats.jetstream.support;

/**
 * NATS 原生 Subject 通配符匹配与覆盖判断工具（支持 {@code *} 单级通配符与 {@code >} 尾部多级通配符）。
 * <p>
 * 主要用于静态 Stream 映射解析，判断 Stream 声明的 Subject 模式是否覆盖监听器的目标 Subject。
 */
public final class NatsSubjectMatcher {

    private NatsSubjectMatcher() {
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
    public static boolean covers(String streamPattern, String targetSubject) {
        if (streamPattern == null || streamPattern.isBlank()
                || targetSubject == null || targetSubject.isBlank()) {
            return false;
        }
        String[] pTokens = streamPattern.split("\\.", -1);
        String[] tTokens = targetSubject.split("\\.", -1);
        if (!isValidSubjectTokens(pTokens) || !isValidSubjectTokens(tTokens)) {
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

    private static boolean isValidSubjectTokens(String[] tokens) {
        for (int i = 0; i < tokens.length; i++) {
            String token = tokens[i];
            if (token.isEmpty()) {
                return false;
            }
            // NATS 规范：'>' 只能独立出现在最后一级 token
            if (token.contains(">") && (!">".equals(token) || i != tokens.length - 1)) {
                return false;
            }
            // '*' 只能作为独立 token 出现
            if (token.contains("*") && !"*".equals(token)) {
                return false;
            }
        }
        return true;
    }
}
