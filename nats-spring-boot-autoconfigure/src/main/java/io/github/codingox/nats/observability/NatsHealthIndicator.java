// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.observability;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import io.nats.client.Connection;
import io.nats.client.api.ServerInfo;
import org.springframework.boot.actuate.health.AbstractHealthIndicator;
import org.springframework.boot.actuate.health.Health;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * NATS 连接健康指示器（Spring Boot Actuator）。
 * <p>
 * 仅执行无阻塞本地状态读取：不调用 {@code flush()}、{@code jetStream()} 或任何网络 I/O；
 * 对连接地址与服务端信息执行严格白名单与脱敏，绝不暴露 {@code nonce}、{@code clientIp}、
 * 凭据或异常堆栈。
 */
public class NatsHealthIndicator extends AbstractHealthIndicator {

    private final Connection connection;

    public NatsHealthIndicator(Connection connection) {
        super("NATS health check failed");
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        Connection.Status status = connection.getStatus();
        if (status == Connection.Status.CONNECTED) {
            builder.up();
        } else {
            builder.down();
        }
        builder.withDetail("status", status != null ? status.name() : "UNKNOWN");

        String connectedUrl = sanitizeUrl(connection.getConnectedUrlRedacted());
        if (connectedUrl != null) {
            builder.withDetail("connectedUrl", connectedUrl);
        }

        Map<String, Object> serverDetails = extractServerDetails(connection.getServerInfo());
        if (!serverDetails.isEmpty()) {
            builder.withDetail("serverInfo", serverDetails);
        }
    }

    private static Map<String, Object> extractServerDetails(@Nullable ServerInfo serverInfo) {
        Map<String, Object> details = new LinkedHashMap<>();
        if (serverInfo == null || serverInfo == ServerInfo.EMPTY_INFO) {
            return details;
        }
        boolean hasIdentity = false;
        if (StringUtils.hasText(serverInfo.getServerId())) {
            details.put("serverId", serverInfo.getServerId());
            hasIdentity = true;
        }
        if (StringUtils.hasText(serverInfo.getServerName())) {
            details.put("serverName", serverInfo.getServerName());
        }
        if (StringUtils.hasText(serverInfo.getVersion())) {
            details.put("version", serverInfo.getVersion());
            hasIdentity = true;
        }
        if (StringUtils.hasText(serverInfo.getCluster())) {
            details.put("cluster", serverInfo.getCluster());
        }
        if (hasIdentity) {
            details.put("jetStreamAvailable", serverInfo.isJetStreamAvailable());
        }
        if (serverInfo.getMaxPayload() > 0) {
            details.put("maxPayload", serverInfo.getMaxPayload());
        }
        if (serverInfo.isLameDuckMode()) {
            details.put("lameDuckMode", true);
        }
        return details;
    }

    /**
     * 防御性 URL 脱敏：即使底层实现或 Mock 未隐藏 authority 中的 {@code userinfo@}，
     * 也统一替换为 {@code ***@}，避免用户名、密码或 Token 泄露到健康检查响应。
     */
    @Nullable
    static String sanitizeUrl(@Nullable String rawUrl) {
        if (!StringUtils.hasText(rawUrl)) {
            return null;
        }
        String trimmed = rawUrl.trim();
        int schemeEnd = trimmed.indexOf("://");
        if (schemeEnd < 0) {
            return trimmed;
        }
        int authorityStart = schemeEnd + 3;
        int pathStart = trimmed.length();
        for (int i = authorityStart; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c == '/' || c == '?' || c == '#') {
                pathStart = i;
                break;
            }
        }
        int atIndex = trimmed.lastIndexOf('@', pathStart - 1);
        if (atIndex >= authorityStart) {
            return trimmed.substring(0, authorityStart) + "***@" + trimmed.substring(atIndex + 1);
        }
        return trimmed;
    }
}
