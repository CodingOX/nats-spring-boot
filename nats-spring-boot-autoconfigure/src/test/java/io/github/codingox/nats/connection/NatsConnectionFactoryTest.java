// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.connection;

import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import io.github.codingox.nats.autoconfigure.NatsConnectionOptionsCustomizer;
import io.github.codingox.nats.autoconfigure.NatsProperties;
import io.github.codingox.nats.autoconfigure.NatsPropertiesValidator;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.exception.NatsConnectionException;
import io.nats.client.Connection;
import io.nats.client.NKey;
import io.nats.client.Options;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * {@link NatsConnectionFactory} 选项构建、认证/TLS 装配、Customizer 顺序与建连异常转换测试。
 */
class NatsConnectionFactoryTest {

    private final NatsPropertiesValidator validator = new NatsPropertiesValidator();

    @Test
    void shouldBuildBasicOptionsAndResolveConnectionNameFallbackChain() {
        NatsProperties properties = new NatsProperties();
        properties.setServers(List.of("nats://10.0.0.1:4222", "nats://10.0.0.2:4222"));
        properties.setConnectionTimeout(Duration.ofSeconds(7));
        properties.setReconnectWait(Duration.ofSeconds(3));
        properties.setMaxReconnects(15);

        // 1) 未配置 connection-name 与 spring.application.name -> 回退 "nats-spring-app"
        NatsConnectionFactory defaultNameFactory = new NatsConnectionFactory(
                properties, validator, new MockEnvironment(), new DefaultResourceLoader(), List.of());
        Options defaultOptions = defaultNameFactory.buildOptions();
        assertThat(defaultOptions.getServers())
                .extracting(Object::toString)
                .containsExactly("nats://10.0.0.1:4222", "nats://10.0.0.2:4222");
        assertThat(defaultOptions.getConnectionName()).isEqualTo("nats-spring-app");
        assertThat(defaultOptions.getConnectionTimeout()).isEqualTo(Duration.ofSeconds(7));
        assertThat(defaultOptions.getReconnectWait()).isEqualTo(Duration.ofSeconds(3));
        assertThat(defaultOptions.getMaxReconnect()).isEqualTo(15);

        // 2) 未配置 connection-name，但配置 spring.application.name -> 回退应用名
        MockEnvironment appEnv = new MockEnvironment().withProperty("spring.application.name", "order-service");
        NatsConnectionFactory appNameFactory = new NatsConnectionFactory(
                properties, validator, appEnv, new DefaultResourceLoader(), List.of());
        assertThat(appNameFactory.buildOptions().getConnectionName()).isEqualTo("order-service");

        // 3) 显式配置 connection-name -> 最高优先级
        properties.setConnectionName("custom-conn");
        assertThat(appNameFactory.buildOptions().getConnectionName()).isEqualTo("custom-conn");
    }

    @Test
    void shouldConfigureAllFourAuthenticationModes(@TempDir Path tempDir) throws Exception {
        // 1) username / password
        NatsProperties userPassProps = new NatsProperties();
        userPassProps.getAuth().setUsername("alice");
        userPassProps.getAuth().setPassword("s3cr3t");
        Options userPassOptions = newFactory(userPassProps).buildOptions();
        assertThat(new String(userPassOptions.getUsernameChars())).isEqualTo("alice");
        assertThat(new String(userPassOptions.getPasswordChars())).isEqualTo("s3cr3t");

        // 2) token
        NatsProperties tokenProps = new NatsProperties();
        tokenProps.getAuth().setToken("tok-12345");
        Options tokenOptions = newFactory(tokenProps).buildOptions();
        assertThat(new String(tokenOptions.getTokenChars())).isEqualTo("tok-12345");

        // 3) credentials-file（同时验证 file: 与 classpath: ResourceLoader 加载）
        NKey userKey = NKey.createUser(null);
        String credsContent = """
                -----BEGIN NATS USER JWT-----
                eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.e30.c2ln
                ------END NATS USER JWT------

                -----BEGIN USER NKEY SEED-----
                %s
                ------END USER NKEY SEED------
                """.formatted(new String(userKey.getSeed()));
        Path credsFile = tempDir.resolve("user.creds");
        Files.writeString(credsFile, credsContent, StandardCharsets.UTF_8);

        NatsProperties fileCredsProps = new NatsProperties();
        fileCredsProps.getAuth().setCredentialsFile(credsFile.toUri().toString());
        Options fileCredsOptions = newFactory(fileCredsProps).buildOptions();
        assertThat(fileCredsOptions.getAuthHandler()).isNotNull();
        assertThat(fileCredsOptions.getAuthHandler().getJWT()).isNotEmpty();

        ResourceLoader classpathStubLoader = new DefaultResourceLoader() {
            @Override
            public Resource getResource(String location) {
                if ("classpath:nats/test.creds".equals(location)) {
                    return new ByteArrayResource(credsContent.getBytes(StandardCharsets.UTF_8));
                }
                return super.getResource(location);
            }
        };
        NatsProperties cpCredsProps = new NatsProperties();
        cpCredsProps.getAuth().setCredentialsFile("classpath:nats/test.creds");
        NatsConnectionFactory cpFactory = new NatsConnectionFactory(
                cpCredsProps, validator, new MockEnvironment(), classpathStubLoader, List.of());
        Options cpCredsOptions = cpFactory.buildOptions();
        assertThat(cpCredsOptions.getAuthHandler()).isNotNull();
        assertThat(cpCredsOptions.getAuthHandler().getID()).isEqualTo(userKey.getPublicKey());

        // 4) nkey-seed
        NatsProperties nkeyProps = new NatsProperties();
        nkeyProps.getAuth().setNkeySeed(new String(userKey.getSeed()));
        Options nkeyOptions = newFactory(nkeyProps).buildOptions();
        assertThat(nkeyOptions.getAuthHandler()).isNotNull();
        assertThat(nkeyOptions.getAuthHandler().getID()).isEqualTo(userKey.getPublicKey());
        assertThat(nkeyOptions.getAuthHandler().getJWT()).isNull();
        assertThat(nkeyOptions.getAuthHandler().sign("nonce".getBytes(StandardCharsets.UTF_8))).isNotEmpty();
    }

    @Test
    void shouldConfigureTlsWithDefaultInsecureAndStores(@TempDir Path tempDir) throws Exception {
        // 1) TLS enabled 默认系统 TrustStore
        NatsProperties defaultTls = new NatsProperties();
        defaultTls.getTls().setEnabled(true);
        Options defaultTlsOptions = newFactory(defaultTls).buildOptions();
        assertThat(defaultTlsOptions.isTLSRequired()).isTrue();
        assertThat(defaultTlsOptions.getSslContext()).isNotNull();

        // 2) TLS insecure=true
        NatsProperties insecureTls = new NatsProperties();
        insecureTls.getTls().setEnabled(true);
        insecureTls.getTls().setInsecure(true);
        Options insecureOptions = newFactory(insecureTls).buildOptions();
        assertThat(insecureOptions.isTLSRequired()).isTrue();
        assertThat(insecureOptions.getSslContext()).isNotNull();

        // 3) TLS 自定义 trustStore + keyStore (PKCS12)
        Path storePath = tempDir.resolve("test-store.p12");
        KeyStore ks = KeyStore.getInstance("PKCS12");
        ks.load(null, "changeit".toCharArray());
        try (OutputStream out = Files.newOutputStream(storePath)) {
            ks.store(out, "changeit".toCharArray());
        }

        NatsProperties customStoreTls = new NatsProperties();
        customStoreTls.getTls().setEnabled(true);
        customStoreTls.getTls().setTrustStore(storePath.toUri().toString());
        customStoreTls.getTls().setTrustStorePassword("changeit");
        customStoreTls.getTls().setKeyStore(storePath.toUri().toString());
        customStoreTls.getTls().setKeyStorePassword("changeit");

        Options storeOptions = newFactory(customStoreTls).buildOptions();
        assertThat(storeOptions.isTLSRequired()).isTrue();
        assertThat(storeOptions.getSslContext()).isNotNull();

        // 4) 缺失 trustStore 资源 -> NatsConfigurationException
        NatsProperties missingStoreTls = new NatsProperties();
        missingStoreTls.getTls().setEnabled(true);
        missingStoreTls.getTls().setTrustStore("classpath:not-found-truststore.p12");
        assertThatThrownBy(() -> newFactory(missingStoreTls).buildOptions())
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("trust-store");
    }

    @Test
    void shouldApplyCustomizersInOrderAndFailFastOnException() {
        NatsProperties properties = new NatsProperties();
        List<String> order = new ArrayList<>();

        NatsConnectionOptionsCustomizer first = builder -> {
            order.add("first");
            builder.connectionName("from-first");
        };
        NatsConnectionOptionsCustomizer second = builder -> {
            order.add("second");
            builder.connectionName("from-second");
        };

        NatsConnectionFactory factory = new NatsConnectionFactory(
                properties, validator, new MockEnvironment(), new DefaultResourceLoader(), List.of(first, second));
        Options options = factory.buildOptions();

        assertThat(order).containsExactly("first", "second");
        assertThat(options.getConnectionName()).isEqualTo("from-second");

        // Customizer 抛出异常必须直接 Fail-Fast 透传
        NatsConnectionOptionsCustomizer failing = builder -> {
            throw new IllegalStateException("customizer boom");
        };
        NatsConnectionFactory failingFactory = new NatsConnectionFactory(
                properties, validator, new MockEnvironment(), new DefaultResourceLoader(), List.of(first, failing));
        assertThatThrownBy(failingFactory::buildOptions)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("customizer boom");
    }

    @Test
    void shouldWrapConnectFailureAndSanitizeEmbeddedUrlCredentialsAcrossFullStackTrace() {
        NatsProperties properties = new NatsProperties();
        properties.setServers(List.of(
                "nats://admin:top-secret-pass@127.0.0.1:4222",
                "nats://my-secret-token@127.0.0.1:4223"));
        NatsConnectionFactory factory = new NatsConnectionFactory(
                properties,
                validator,
                new MockEnvironment(),
                new DefaultResourceLoader(),
                List.of(),
                options -> {
                    java.io.IOException root = new java.io.IOException(
                            "dial failed for nats://root-user:nested-secret@127.0.0.1:4222");
                    java.io.IOException outer = new java.io.IOException(
                            "Unable to connect to nats://admin:top-secret-pass@127.0.0.1:4222", root);
                    outer.addSuppressed(new IllegalStateException(
                            "fallback failed on nats://suppressed-tok@127.0.0.1:4223"));
                    throw outer;
                });

        Throwable thrown = catchThrowable(factory::createConnection);
        assertThat(thrown)
                .isInstanceOf(NatsConnectionException.class)
                .hasMessageContaining("连接 NATS 服务失败")
                .hasMessageContaining("nats://***@127.0.0.1:4222")
                .hasMessageContaining("nats://***@127.0.0.1:4223")
                .hasCauseInstanceOf(java.io.IOException.class);

        // 验证完整堆栈（含外层、嵌套 cause 与 suppressed）绝不泄露任何明文账密或 Token
        String fullStackTrace = stackTraceOf(thrown);
        assertThat(fullStackTrace)
                .contains("nats://***@127.0.0.1:4222")
                .contains("nats://***@127.0.0.1:4223")
                .doesNotContain("top-secret-pass")
                .doesNotContain("my-secret-token")
                .doesNotContain("nested-secret")
                .doesNotContain("suppressed-tok");
    }

    @Test
    void shouldRestoreInterruptFlagWhenConnectInterruptedAndSanitizeCause() {
        NatsProperties properties = new NatsProperties();
        properties.setServers(List.of("nats://user:hidden@127.0.0.1:4222"));
        NatsConnectionFactory factory = new NatsConnectionFactory(
                properties,
                validator,
                new MockEnvironment(),
                new DefaultResourceLoader(),
                List.of(),
                options -> {
                    throw new InterruptedException("interrupted on nats://user:hidden@127.0.0.1:4222");
                });

        try {
            Throwable thrown = catchThrowable(factory::createConnection);
            assertThat(thrown)
                    .isInstanceOf(NatsConnectionException.class)
                    .hasMessageContaining("nats://***@127.0.0.1:4222")
                    .hasCauseInstanceOf(InterruptedException.class);
            assertThat(stackTraceOf(thrown))
                    .contains("nats://***@127.0.0.1:4222")
                    .doesNotContain("hidden");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    private static String stackTraceOf(Throwable throwable) {
        StringWriter sw = new StringWriter();
        throwable.printStackTrace(new PrintWriter(sw));
        return sw.toString();
    }

    @Test
    void shouldRejectInvalidLocalResourcePathWithNatsConfigurationException() {
        NatsProperties properties = new NatsProperties();
        properties.getAuth().setCredentialsFile("bad\u0000path.creds");

        assertThatThrownBy(() -> newFactory(properties).buildOptions())
                .isInstanceOf(NatsConfigurationException.class)
                .hasMessageContaining("credentials-file");
    }

    private NatsConnectionFactory newFactory(NatsProperties properties) {
        return new NatsConnectionFactory(
                properties, validator, new MockEnvironment(), new DefaultResourceLoader(), List.of());
    }
}
