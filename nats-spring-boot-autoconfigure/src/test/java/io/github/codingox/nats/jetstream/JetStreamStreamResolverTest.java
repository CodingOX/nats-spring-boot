// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.jetstream;

import java.io.IOException;
import java.util.List;

import io.github.codingox.nats.autoconfigure.NatsProperties;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.nats.client.JetStreamApiException;
import io.nats.client.JetStreamManagement;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link JetStreamStreamResolver} 单元测试。
 */
class JetStreamStreamResolverTest {

    private final JetStreamManagement jsm = mock(JetStreamManagement.class);

    @Test
    void constructorRejectsNullJsm() {
        assertThatThrownBy(() -> new JetStreamStreamResolver(null, List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsInvalidSubject() {
        JetStreamStreamResolver resolver = new JetStreamStreamResolver(jsm, List.of());

        assertThatThrownBy(() -> resolver.resolveStream(null, null))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> resolver.resolveStream("ORDERS", "order.>.invalid"))
                .isInstanceOf(NatsConfigurationException.class);
        assertThatThrownBy(() -> resolver.resolveStream(null, "   "))
                .isInstanceOf(NatsConfigurationException.class);
        verifyNoInteractions(jsm);
    }

    @Test
    void explicitStreamWinsWithoutTouchingMappingsOrServer() {
        List<NatsProperties.StreamMapping> mappings = List.of(
                mapping("OTHER_1", "order.>"),
                mapping("OTHER_2", "order.>")
        );
        JetStreamStreamResolver resolver = new JetStreamStreamResolver(jsm, mappings);

        String resolved = resolver.resolveStream("  ORDERS_EXPLICIT  ", "order.created");

        assertThat(resolved).isEqualTo("ORDERS_EXPLICIT");
        verifyNoInteractions(jsm);
    }

    @Test
    void staticMappingUniqueMatchSkipsServerLookup() {
        List<NatsProperties.StreamMapping> mappings = List.of(
                mapping("  ORDERS  ", "order.>"),
                mapping("PAYMENTS", "payment.*")
        );
        JetStreamStreamResolver resolver = new JetStreamStreamResolver(jsm, mappings);

        assertThat(resolver.resolveStream(null, "order.created")).isEqualTo("ORDERS");
        assertThat(resolver.resolveStream("  ", "order.v1.created")).isEqualTo("ORDERS");
        assertThat(resolver.resolveStream(null, "payment.succeeded")).isEqualTo("PAYMENTS");
        verifyNoInteractions(jsm);
    }

    @Test
    void staticMappingDeduplicatesSameStreamName() {
        List<NatsProperties.StreamMapping> mappings = List.of(
                mapping("ORDERS", "order.created"),
                mapping(" ORDERS ", "order.*")
        );
        JetStreamStreamResolver resolver = new JetStreamStreamResolver(jsm, mappings);

        assertThat(resolver.resolveStream(null, "order.created")).isEqualTo("ORDERS");
        verifyNoInteractions(jsm);
    }

    @Test
    void staticMappingMultipleStreamsFailsWithoutFallingBackToServer() {
        List<NatsProperties.StreamMapping> mappings = List.of(
                mapping("ORDERS_A", "order.>"),
                mapping("ORDERS_B", "order.*")
        );
        JetStreamStreamResolver resolver = new JetStreamStreamResolver(jsm, mappings);

        assertThatThrownBy(() -> resolver.resolveStream(null, "order.created"))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("ORDERS_A")
                .hasMessageContaining("ORDERS_B")
                .hasMessageContaining("stream");
        verifyNoInteractions(jsm);
    }

    @Test
    void staticMappingWildcardCoverageRespectsSemantics() throws Exception {
        List<NatsProperties.StreamMapping> mappings = List.of(
                mapping("SINGLE_LEVEL", "order.*")
        );
        JetStreamStreamResolver resolver = new JetStreamStreamResolver(jsm, mappings);
        // order.* 不覆盖 order.>，应回落到服务端反查
        when(jsm.getStreamNames("order.>")).thenReturn(List.of("SERVER_ORDERS"));

        assertThat(resolver.resolveStream(null, "order.>")).isEqualTo("SERVER_ORDERS");
        verify(jsm).getStreamNames("order.>");
    }

    @Test
    void serverLookupUniqueMatchSucceeds() throws Exception {
        JetStreamStreamResolver resolver = new JetStreamStreamResolver(jsm, null);
        when(jsm.getStreamNames("order.created")).thenReturn(List.of("ORDERS"));

        assertThat(resolver.resolveStream(null, "order.created")).isEqualTo("ORDERS");
        verify(jsm).getStreamNames("order.created");
    }

    @Test
    void serverLookupNoMatchMultipleOrErrorsThrowConfigurationException() throws Exception {
        JetStreamStreamResolver resolver = new JetStreamStreamResolver(jsm, List.of());

        when(jsm.getStreamNames("empty.sub")).thenReturn(List.of());
        when(jsm.getStreamNames("null.sub")).thenReturn(null);
        when(jsm.getStreamNames("multi.sub")).thenReturn(List.of("S1", "S2"));
        when(jsm.getStreamNames("io.sub")).thenThrow(new IOException("timeout"));
        when(jsm.getStreamNames("api.sub")).thenThrow(mock(JetStreamApiException.class));

        assertThatThrownBy(() -> resolver.resolveStream(null, "empty.sub"))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("nats.jetstream.streams");
        assertThatThrownBy(() -> resolver.resolveStream(null, "null.sub"))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("nats.jetstream.streams");
        assertThatThrownBy(() -> resolver.resolveStream(null, "multi.sub"))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("S1")
                .hasMessageContaining("S2")
                .hasMessageContaining("nats.jetstream.streams");
        assertThatThrownBy(() -> resolver.resolveStream(null, "io.sub"))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("nats.jetstream.streams")
                .hasCauseInstanceOf(IOException.class);
        assertThatThrownBy(() -> resolver.resolveStream(null, "api.sub"))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("nats.jetstream.streams")
                .hasCauseInstanceOf(JetStreamApiException.class);
    }

    private static NatsProperties.StreamMapping mapping(String name, String... subjects) {
        NatsProperties.StreamMapping mapping = new NatsProperties.StreamMapping();
        mapping.setName(name);
        mapping.setSubjects(List.of(subjects));
        return mapping;
    }
}
