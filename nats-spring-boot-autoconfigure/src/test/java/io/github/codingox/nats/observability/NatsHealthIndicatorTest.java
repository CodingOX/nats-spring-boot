// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.observability;

import java.util.Map;

import io.nats.client.Connection;
import io.nats.client.api.ServerInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link NatsHealthIndicator} 行为测试：状态映射、安全脱敏与无副作用约束。
 */
class NatsHealthIndicatorTest {

    @Test
    void shouldRejectNullConnection() {
        assertThatThrownBy(() -> new NatsHealthIndicator(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void shouldReportUpWithSafeServerDetailsWhenConnected() {
        Connection connection = mock(Connection.class);
        ServerInfo serverInfo = new ServerInfo(
                "INFO {\"server_id\":\"SRV-1\",\"server_name\":\"nats-a\",\"version\":\"2.12.0\","
                        + "\"cluster\":\"prod\",\"jetstream\":true,\"max_payload\":1048576,"
                        + "\"nonce\":\"secret-nonce\",\"client_ip\":\"10.0.0.9\"}");
        when(connection.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(connection.getConnectedUrlRedacted()).thenReturn("nats://localhost:4222");
        when(connection.getServerInfo()).thenReturn(serverInfo);

        Health health = new NatsHealthIndicator(connection).health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails())
                .containsEntry("status", "CONNECTED")
                .containsEntry("connectedUrl", "nats://localhost:4222")
                .containsKey("serverInfo");
        @SuppressWarnings("unchecked")
        Map<String, Object> serverDetails = (Map<String, Object>) health.getDetails().get("serverInfo");
        assertThat(serverDetails)
                .containsEntry("serverId", "SRV-1")
                .containsEntry("serverName", "nats-a")
                .containsEntry("version", "2.12.0")
                .containsEntry("cluster", "prod")
                .containsEntry("jetStreamAvailable", true)
                .containsEntry("maxPayload", 1048576L)
                .doesNotContainKeys("nonce", "clientIp", "lameDuckMode");

        verify(connection, never()).getConnectedUrl();
    }

    @Test
    void shouldIncludeLameDuckModeWhenTrue() {
        Connection connection = mock(Connection.class);
        ServerInfo serverInfo = new ServerInfo(
                "INFO {\"server_id\":\"SRV-2\",\"version\":\"2.12.0\",\"ldm\":true,\"jetstream\":false}");
        when(connection.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(connection.getConnectedUrlRedacted()).thenReturn("nats://127.0.0.1:4222");
        when(connection.getServerInfo()).thenReturn(serverInfo);

        Health health = new NatsHealthIndicator(connection).health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        @SuppressWarnings("unchecked")
        Map<String, Object> serverDetails = (Map<String, Object>) health.getDetails().get("serverInfo");
        assertThat(serverDetails)
                .containsEntry("lameDuckMode", true)
                .containsEntry("jetStreamAvailable", false);
    }

    @ParameterizedTest
    @EnumSource(value = Connection.Status.class, names = {"RECONNECTING", "CONNECTING", "DISCONNECTED", "CLOSED"})
    void shouldReportDownForNonConnectedStatuses(Connection.Status status) {
        Connection connection = mock(Connection.class);
        when(connection.getStatus()).thenReturn(status);
        when(connection.getConnectedUrlRedacted()).thenReturn(null);
        when(connection.getServerInfo()).thenReturn(null);

        Health health = new NatsHealthIndicator(connection).health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails())
                .containsEntry("status", status.name())
                .doesNotContainKeys("connectedUrl", "serverInfo");
    }

    @Test
    void shouldReportDownWithUnknownStatusWhenStatusIsNull() {
        Connection connection = mock(Connection.class);
        when(connection.getStatus()).thenReturn(null);

        Health health = new NatsHealthIndicator(connection).health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails()).containsEntry("status", "UNKNOWN");
    }

    @Test
    void shouldOmitServerInfoWhenEmptyInfoReturned() {
        Connection connection = mock(Connection.class);
        when(connection.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(connection.getConnectedUrlRedacted()).thenReturn("nats://localhost:4222");
        when(connection.getServerInfo()).thenReturn(ServerInfo.EMPTY_INFO);

        Health health = new NatsHealthIndicator(connection).health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).doesNotContainKey("serverInfo");
    }

    @Test
    void shouldDefensivelySanitizeUserPassAndTokenInConnectedUrl() {
        Connection userPassConn = mock(Connection.class);
        when(userPassConn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(userPassConn.getConnectedUrlRedacted()).thenReturn("nats://alice:s3cr3t@broker.internal:4222");

        Health userPassHealth = new NatsHealthIndicator(userPassConn).health();
        assertThat(String.valueOf(userPassHealth.getDetails().get("connectedUrl")))
                .doesNotContain("alice")
                .doesNotContain("s3cr3t")
                .contains("broker.internal:4222")
                .contains("***@");

        Connection tokenConn = mock(Connection.class);
        when(tokenConn.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(tokenConn.getConnectedUrlRedacted()).thenReturn("tls://my-secret-token@broker.internal:4222");

        Health tokenHealth = new NatsHealthIndicator(tokenConn).health();
        assertThat(String.valueOf(tokenHealth.getDetails().get("connectedUrl")))
                .doesNotContain("my-secret-token")
                .contains("broker.internal:4222")
                .contains("***@");
    }

    @Test
    void shouldNeverTriggerJetStreamOrFlush() throws Exception {
        Connection connection = mock(Connection.class);
        when(connection.getStatus()).thenReturn(Connection.Status.CONNECTED);
        when(connection.getConnectedUrlRedacted()).thenReturn("nats://localhost:4222");

        new NatsHealthIndicator(connection).health();

        verify(connection, never()).jetStream();
        verify(connection, never()).jetStreamManagement();
        verify(connection, never()).flush(org.mockito.ArgumentMatchers.any());
    }
}
