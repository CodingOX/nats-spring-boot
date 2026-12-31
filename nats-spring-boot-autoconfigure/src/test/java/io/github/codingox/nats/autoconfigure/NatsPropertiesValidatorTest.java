// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.time.Duration;
import java.util.Collections;
import java.util.List;

import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.jetstream.ProvisioningMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link NatsPropertiesValidator} 启动期配置校验测试。
 */
@ExtendWith(OutputCaptureExtension.class)
class NatsPropertiesValidatorTest {

    private final NatsPropertiesValidator validator = new NatsPropertiesValidator();

    @Test
    void shouldAcceptDefaultProperties() {
        NatsProperties properties = new NatsProperties();

        assertThatCode(() -> validator.validate(properties)).doesNotThrowAnyException();
    }

    @Test
    void shouldAcceptEachSingleAuthMode() {
        NatsProperties userPass = new NatsProperties();
        userPass.getAuth().setUsername("alice");
        userPass.getAuth().setPassword("secret");
        assertThatCode(() -> validator.validate(userPass)).doesNotThrowAnyException();

        NatsProperties token = new NatsProperties();
        token.getAuth().setToken("my-token");
        assertThatCode(() -> validator.validate(token)).doesNotThrowAnyException();

        NatsProperties creds = new NatsProperties();
        creds.getAuth().setCredentialsFile("classpath:nats.creds");
        assertThatCode(() -> validator.validate(creds)).doesNotThrowAnyException();

        NatsProperties nkey = new NatsProperties();
        nkey.getAuth().setNkeySeed("SUACSSL3HQHUDXKFSNVGEH6GLCZ33J44N7G7G55G44Z2");
        assertThatCode(() -> validator.validate(nkey)).doesNotThrowAnyException();
    }

    @Test
    void shouldRejectMixedOrIncompleteAuthConfigurations() {
        NatsProperties onlyUsername = new NatsProperties();
        onlyUsername.getAuth().setUsername("alice");
        assertThatThrownBy(() -> validator.validate(onlyUsername))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("username")
                .hasMessageContaining("password");

        NatsProperties onlyPassword = new NatsProperties();
        onlyPassword.getAuth().setPassword("secret");
        assertThatThrownBy(() -> validator.validate(onlyPassword))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("username")
                .hasMessageContaining("password");

        NatsProperties userPassAndToken = new NatsProperties();
        userPassAndToken.getAuth().setUsername("alice");
        userPassAndToken.getAuth().setPassword("secret");
        userPassAndToken.getAuth().setToken("my-token");
        assertThatThrownBy(() -> validator.validate(userPassAndToken))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("互斥");

        NatsProperties credsAndNkey = new NatsProperties();
        credsAndNkey.getAuth().setCredentialsFile("file:/tmp/user.creds");
        credsAndNkey.getAuth().setNkeySeed("SUACSSL3HQHUDXKFSNVGEH6GLCZ33J44N7G7G55G44Z2");
        assertThatThrownBy(() -> validator.validate(credsAndNkey))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("互斥");
    }

    @Test
    void shouldRejectEmptyOrBlankServers() {
        NatsProperties emptyServers = new NatsProperties();
        emptyServers.setServers(Collections.emptyList());
        assertThatThrownBy(() -> validator.validate(emptyServers))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("nats.servers");

        NatsProperties blankServerEntry = new NatsProperties();
        blankServerEntry.setServers(List.of("nats://localhost:4222", "   "));
        assertThatThrownBy(() -> validator.validate(blankServerEntry))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("nats.servers");
    }

    @Test
    void shouldRejectDefaultGlobalStartPolicy() {
        NatsProperties properties = new NatsProperties();
        properties.getJetstream().getConsumer().setStartPolicy(StartPolicy.DEFAULT);

        assertThatThrownBy(() -> validator.validate(properties))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("start-policy");
    }

    @Test
    void shouldRejectNonPositiveTimeoutsAndInvalidNumericParameters() {
        NatsProperties zeroConnTimeout = new NatsProperties();
        zeroConnTimeout.setConnectionTimeout(Duration.ZERO);
        assertThatThrownBy(() -> validator.validate(zeroConnTimeout))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("connection-timeout");

        NatsProperties negativeRequestTimeout = new NatsProperties();
        negativeRequestTimeout.getCore().setRequestTimeout(Duration.ofSeconds(-1));
        assertThatThrownBy(() -> validator.validate(negativeRequestTimeout))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("request-timeout");

        NatsProperties zeroAsyncTimeout = new NatsProperties();
        zeroAsyncTimeout.getCore().setAsyncTimeout(Duration.ZERO);
        assertThatThrownBy(() -> validator.validate(zeroAsyncTimeout))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("async-timeout");

        NatsProperties negativeAsyncTimeout = new NatsProperties();
        negativeAsyncTimeout.getCore().setAsyncTimeout(Duration.ofMillis(-10));
        assertThatThrownBy(() -> validator.validate(negativeAsyncTimeout))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("async-timeout");

        NatsProperties validAsyncTimeout = new NatsProperties();
        validAsyncTimeout.getCore().setAsyncTimeout(Duration.ofSeconds(3));
        assertThatCode(() -> validator.validate(validAsyncTimeout)).doesNotThrowAnyException();

        NatsProperties zeroDrainTimeout = new NatsProperties();
        zeroDrainTimeout.getShutdown().setDrainTimeout(Duration.ZERO);
        assertThatThrownBy(() -> validator.validate(zeroDrainTimeout))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("drain-timeout");

        NatsProperties invalidConcurrency = new NatsProperties();
        invalidConcurrency.getCore().setDefaultConcurrency(0);
        assertThatThrownBy(() -> validator.validate(invalidConcurrency))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("default-concurrency");

        NatsProperties invalidPendingTasks = new NatsProperties();
        invalidPendingTasks.getCore().setMaxPendingTasks(0);
        assertThatThrownBy(() -> validator.validate(invalidPendingTasks))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("max-pending-tasks");

        NatsProperties invalidPrefetch = new NatsProperties();
        invalidPrefetch.getJetstream().getConsumer().setConcurrency(4);
        invalidPrefetch.getJetstream().getConsumer().setPrefetch(2);
        assertThatThrownBy(() -> validator.validate(invalidPrefetch))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("prefetch");

        NatsProperties invalidMultiplier = new NatsProperties();
        invalidMultiplier.getJetstream().getConsumer().getRetry().setMultiplier(0.5);
        assertThatThrownBy(() -> validator.validate(invalidMultiplier))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("multiplier");

        NatsProperties invalidMaxReconnects = new NatsProperties();
        invalidMaxReconnects.setMaxReconnects(-2);
        assertThatThrownBy(() -> validator.validate(invalidMaxReconnects))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("max-reconnects");

        NatsProperties maxDelayLessThanInitial = new NatsProperties();
        maxDelayLessThanInitial.getJetstream().getConsumer().getRetry().setInitialDelay(Duration.ofSeconds(10));
        maxDelayLessThanInitial.getJetstream().getConsumer().getRetry().setMaxDelay(Duration.ofSeconds(5));
        assertThatThrownBy(() -> validator.validate(maxDelayLessThanInitial))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("max-delay");
    }

    @Test
    void shouldLogWarningOnlyWhenTlsAndInsecureBothEnabled(CapturedOutput output) {
        // tls.enabled=false 时即使 insecure=true 也不应误报“已跳过 TLS 证书校验”
        NatsProperties tlsDisabled = new NatsProperties();
        tlsDisabled.getTls().setEnabled(false);
        tlsDisabled.getTls().setInsecure(true);
        assertThatCode(() -> validator.validate(tlsDisabled)).doesNotThrowAnyException();
        assertThat(output.getOut() + output.getErr()).doesNotContain("nats.tls.insecure=true");

        NatsProperties properties = new NatsProperties();
        properties.getTls().setEnabled(true);
        properties.getTls().setInsecure(true);

        assertThatCode(() -> validator.validate(properties)).doesNotThrowAnyException();
        assertThat(output.getOut() + output.getErr())
                .contains("WARN")
                .contains("nats.tls.insecure=true");
    }

    @Test
    void shouldRejectBothDomainAndPrefixConfigured() {
        NatsProperties properties = new NatsProperties();
        properties.getJetstream().setDomain("hub");
        properties.getJetstream().setPrefix("CUSTOM.API");

        assertThatThrownBy(() -> validator.validate(properties))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("domain")
                .hasMessageContaining("prefix");
    }

    @Test
    void shouldRejectNullProvisioningModes() {
        NatsProperties nullStreamMode = new NatsProperties();
        nullStreamMode.getJetstream().setStreamProvisioning(null);
        assertThatThrownBy(() -> validator.validate(nullStreamMode))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("stream-provisioning");

        NatsProperties nullConsumerMode = new NatsProperties();
        nullConsumerMode.getJetstream().setConsumerProvisioning(null);
        assertThatThrownBy(() -> validator.validate(nullConsumerMode))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("consumer-provisioning");
    }

    @Test
    void shouldRejectInvalidStaticStreamMappings() {
        NatsProperties blankName = new NatsProperties();
        NatsProperties.StreamMapping m1 = new NatsProperties.StreamMapping();
        m1.setName("  ");
        m1.setSubjects(List.of("order.>"));
        blankName.getJetstream().setStreams(List.of(m1));
        assertThatThrownBy(() -> validator.validate(blankName))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("streams");

        NatsProperties emptySubjects = new NatsProperties();
        NatsProperties.StreamMapping m2 = new NatsProperties.StreamMapping();
        m2.setName("ORDERS");
        m2.setSubjects(List.of());
        emptySubjects.getJetstream().setStreams(List.of(m2));
        assertThatThrownBy(() -> validator.validate(emptySubjects))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("ORDERS");

        NatsProperties invalidSubject = new NatsProperties();
        NatsProperties.StreamMapping m3 = new NatsProperties.StreamMapping();
        m3.setName("ORDERS");
        m3.setSubjects(List.of("order.>.bad"));
        invalidSubject.getJetstream().setStreams(List.of(m3));
        assertThatThrownBy(() -> validator.validate(invalidSubject))
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("order.>.bad");

        NatsProperties valid = new NatsProperties();
        NatsProperties.StreamMapping m4 = new NatsProperties.StreamMapping();
        m4.setName("ORDERS");
        m4.setSubjects(List.of("order.>", "audit.*"));
        valid.getJetstream().setStreamProvisioning(ProvisioningMode.BIND_ONLY);
        valid.getJetstream().setConsumerProvisioning(ProvisioningMode.CREATE_IF_ABSENT);
        valid.getJetstream().setStreams(List.of(m4));
        assertThatCode(() -> validator.validate(valid)).doesNotThrowAnyException();
    }
}
