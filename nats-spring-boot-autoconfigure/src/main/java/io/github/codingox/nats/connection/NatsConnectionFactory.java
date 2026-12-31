// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.connection;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

import io.github.codingox.nats.autoconfigure.NatsConnectionOptionsCustomizer;
import io.github.codingox.nats.autoconfigure.NatsProperties;
import io.github.codingox.nats.autoconfigure.NatsPropertiesValidator;
import io.github.codingox.nats.exception.NatsConfigurationException;
import io.github.codingox.nats.exception.NatsConnectionException;
import io.nats.client.AuthHandler;
import io.nats.client.Connection;
import io.nats.client.NKey;
import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.client.support.SSLUtils;
import org.springframework.core.env.Environment;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.lang.Nullable;
import org.springframework.util.ResourceUtils;
import org.springframework.util.StringUtils;

/**
 * 底层 NATS {@link Options} 组装与 {@link Connection} 创建工厂。
 * <p>
 * 负责将 {@link NatsProperties}、Spring {@link Environment}、{@link ResourceLoader}
 * 以及有序的 {@link NatsConnectionOptionsCustomizer} 列表映射为 {@code jnats} 连接选项，
 * 并建立托管连接。
 */
public class NatsConnectionFactory {

    static final String DEFAULT_CONNECTION_NAME = "nats-spring-app";

    /** 匹配 URI 中的 scheme://userInfo@ 段，用于在日志和异常消息中脱敏内嵌账密或 Token */
    private static final Pattern URI_USERINFO_PATTERN = Pattern.compile("([a-zA-Z][a-zA-Z0-9+.-]*://)([^/@\\s]+)@");

    private final NatsProperties properties;
    private final NatsPropertiesValidator validator;
    private final Environment environment;
    private final ResourceLoader resourceLoader;
    private final List<NatsConnectionOptionsCustomizer> customizers;
    private final ConnectionConnector connector;

    /**
     * 底层建连函数式接缝，默认委托 {@link Nats#connect(Options)}，便于单测隔离网络。
     */
    @FunctionalInterface
    public interface ConnectionConnector {
        Connection connect(Options options) throws IOException, InterruptedException;
    }

    public NatsConnectionFactory(
            NatsProperties properties,
            NatsPropertiesValidator validator,
            Environment environment,
            ResourceLoader resourceLoader,
            List<NatsConnectionOptionsCustomizer> customizers) {
        this(properties, validator, environment, resourceLoader, customizers, Nats::connect);
    }

    public NatsConnectionFactory(
            NatsProperties properties,
            NatsPropertiesValidator validator,
            Environment environment,
            ResourceLoader resourceLoader,
            List<NatsConnectionOptionsCustomizer> customizers,
            ConnectionConnector connector) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.validator = Objects.requireNonNull(validator, "validator must not be null");
        this.environment = Objects.requireNonNull(environment, "environment must not be null");
        this.resourceLoader = Objects.requireNonNull(resourceLoader, "resourceLoader must not be null");
        this.customizers = customizers != null ? List.copyOf(customizers) : List.of();
        this.connector = Objects.requireNonNull(connector, "connector must not be null");
    }

    /**
     * 校验配置并构建完整的 {@link Options} 实例。
     * <p>
     * 配置非法抛出 {@link NatsConfigurationException}；定制器 {@link NatsConnectionOptionsCustomizer}
     * 抛出的任何异常将直接向上传播（Fail-Fast）。
     */
    public Options buildOptions() {
        validator.validate(properties);

        Options.Builder builder = new Options.Builder()
                .servers(properties.getServers().toArray(String[]::new))
                .connectionName(resolveConnectionName())
                .connectionTimeout(properties.getConnectionTimeout())
                .reconnectWait(properties.getReconnectWait())
                .maxReconnects(properties.getMaxReconnects());

        configureAuth(builder, properties.getAuth());
        configureTls(builder, properties.getTls());

        // 按 Spring @Order 排序后的顺序依次执行定制器；异常直接 Fail-Fast 中断启动
        for (NatsConnectionOptionsCustomizer customizer : customizers) {
            customizer.customize(builder);
        }
        return builder.build();
    }

    /**
     * 构建连接选项并首次建立 NATS 连接。
     *
     * @return 已建立的底层 {@link Connection}
     * @throws NatsConfigurationException 配置非法时抛出
     * @throws NatsConnectionException    首次建连失败或线程被中断时抛出
     */
    public Connection createConnection() {
        Options options = buildOptions();
        try {
            return connector.connect(options);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            String safeCauseMessage = sanitizeCredentials(ex.getMessage());
            throw new NatsConnectionException(
                    "连接 NATS 服务时线程被中断，servers=" + sanitizeServers(properties.getServers())
                            + (safeCauseMessage != null ? ": " + safeCauseMessage : ""),
                    sanitizeCause(ex));
        } catch (IOException | RuntimeException ex) {
            String safeCauseMessage = sanitizeCredentials(ex.getMessage());
            throw new NatsConnectionException(
                    "连接 NATS 服务失败，servers=" + sanitizeServers(properties.getServers())
                            + (safeCauseMessage != null ? ": " + safeCauseMessage : ""),
                    sanitizeCause(ex));
        }
    }

    /**
     * 解析连接名称：nats.connection-name -> spring.application.name -> "nats-spring-app"。
     */
    private String resolveConnectionName() {
        if (StringUtils.hasText(properties.getConnectionName())) {
            return properties.getConnectionName().trim();
        }
        String appName = environment.getProperty("spring.application.name");
        if (StringUtils.hasText(appName)) {
            return appName.trim();
        }
        return DEFAULT_CONNECTION_NAME;
    }

    private void configureAuth(Options.Builder builder, NatsProperties.Auth auth) {
        if (StringUtils.hasText(auth.getUsername())) {
            builder.userInfo(auth.getUsername().toCharArray(), auth.getPassword().toCharArray());
            return;
        }
        if (StringUtils.hasText(auth.getToken())) {
            builder.token(auth.getToken().toCharArray());
            return;
        }
        if (StringUtils.hasText(auth.getCredentialsFile())) {
            byte[] credsBytes = readResourceBytes(auth.getCredentialsFile(), "nats.auth.credentials-file");
            try {
                builder.authHandler(Nats.staticCredentials(credsBytes));
            } catch (Exception ex) {
                throw new NatsConfigurationException(
                        "解析 nats.auth.credentials-file 凭据内容失败: " + ex.getMessage(), ex);
            }
            return;
        }
        if (StringUtils.hasText(auth.getNkeySeed())) {
            builder.authHandler(createNKeyAuthHandler(auth.getNkeySeed().trim()));
        }
    }

    private AuthHandler createNKeyAuthHandler(String seed) {
        final NKey nkey;
        final char[] publicKey;
        try {
            nkey = NKey.fromSeed(seed.toCharArray());
            publicKey = nkey.getPublicKey();
        } catch (Exception ex) {
            throw new NatsConfigurationException("无效的 nats.auth.nkey-seed: " + ex.getMessage(), ex);
        }
        return new AuthHandler() {
            @Override
            public byte[] sign(byte[] nonce) {
                try {
                    return nkey.sign(nonce);
                } catch (GeneralSecurityException | IOException ex) {
                    throw new NatsConnectionException("使用 NKey 签名服务端挑战失败: " + ex.getMessage(), ex);
                }
            }

            @Override
            public char[] getID() {
                return publicKey.clone();
            }

            @Override
            @Nullable
            public char[] getJWT() {
                return null;
            }
        };
    }

    private void configureTls(Options.Builder builder, NatsProperties.Tls tls) {
        if (!tls.isEnabled()) {
            return;
        }
        if (tls.isInsecure()) {
            try {
                builder.sslContext(SSLUtils.createTrustAllTlsContext());
                return;
            } catch (GeneralSecurityException ex) {
                throw new NatsConfigurationException("初始化 insecure TLS SSLContext 失败: " + ex.getMessage(), ex);
            }
        }

        boolean hasTrustStore = StringUtils.hasText(tls.getTrustStore());
        boolean hasKeyStore = StringUtils.hasText(tls.getKeyStore());
        if (!hasTrustStore && !hasKeyStore) {
            try {
                builder.secure();
                return;
            } catch (NoSuchAlgorithmException ex) {
                throw new NatsConfigurationException("初始化默认 TLS SSLContext 失败: " + ex.getMessage(), ex);
            }
        }

        try {
            KeyManager[] keyManagers = null;
            if (hasKeyStore) {
                char[] keyStorePassword = toPasswordChars(tls.getKeyStorePassword());
                KeyStore keyStore = loadKeyStore(tls.getKeyStore(), keyStorePassword, "nats.tls.key-store");
                KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                kmf.init(keyStore, keyStorePassword);
                keyManagers = kmf.getKeyManagers();
            }

            TrustManager[] trustManagers = null;
            if (hasTrustStore) {
                char[] trustStorePassword = toPasswordChars(tls.getTrustStorePassword());
                KeyStore trustStore = loadKeyStore(tls.getTrustStore(), trustStorePassword, "nats.tls.trust-store");
                TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(trustStore);
                trustManagers = tmf.getTrustManagers();
            }

            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(keyManagers, trustManagers, new SecureRandom());
            builder.sslContext(sslContext);
        } catch (NatsConfigurationException ex) {
            throw ex;
        } catch (GeneralSecurityException | IOException ex) {
            throw new NatsConfigurationException("加载 TLS 密钥库/信任库失败: " + ex.getMessage(), ex);
        }
    }

    private KeyStore loadKeyStore(String location, @Nullable char[] password, String propertyName)
            throws GeneralSecurityException, IOException {
        byte[] storeBytes = readResourceBytes(location, propertyName);
        String storeType = location.toLowerCase(Locale.ROOT).endsWith(".jks")
                ? "JKS"
                : KeyStore.getDefaultType();
        KeyStore keyStore = KeyStore.getInstance(storeType);
        keyStore.load(new ByteArrayInputStream(storeBytes), password);
        return keyStore;
    }

    /**
     * 统一通过 Spring {@link ResourceLoader} 加载外部文件或 classpath 资源。
     * 若未携带协议前缀且对应本地文件路径存在，则自动按 {@code file:} 资源解析。
     */
    private byte[] readResourceBytes(String location, String propertyName) {
        String trimmed = location.trim();
        Resource resource = resolveResource(trimmed, propertyName);
        if (!resource.exists()) {
            throw new NatsConfigurationException(propertyName + " 指定的资源不存在: " + trimmed);
        }
        try {
            return resource.getContentAsByteArray();
        } catch (IOException ex) {
            throw new NatsConfigurationException(
                    "读取 " + propertyName + " 资源失败 (" + trimmed + "): " + ex.getMessage(), ex);
        }
    }

    private Resource resolveResource(String location, String propertyName) {
        // 使用 ResourceUtils.isUrl 区分 classpath:/file:/http: 等协议前缀，兼容 Windows 盘符路径（如 C:\...）
        if (!ResourceUtils.isUrl(location)) {
            try {
                Path localPath = Path.of(location);
                if (Files.exists(localPath)) {
                    return resourceLoader.getResource(localPath.toUri().toString());
                }
            } catch (InvalidPathException ex) {
                throw new NatsConfigurationException(
                        propertyName + " 指定的本地路径非法 (" + location + "): " + ex.getMessage(), ex);
            }
        }
        return resourceLoader.getResource(location);
    }

    private static List<String> sanitizeServers(List<String> servers) {
        return servers.stream()
                .map(NatsConnectionFactory::sanitizeCredentials)
                .toList();
    }

    @Nullable
    private static String sanitizeCredentials(@Nullable String text) {
        if (text == null || !text.contains("@")) {
            return text;
        }
        return URI_USERINFO_PATTERN.matcher(text).replaceAll("$1***@");
    }

    /**
     * 防止异常链（含 cause 与 suppressed）在完整堆栈打印时泄露 URI 内嵌账密或 Token。
     * 若整条异常链均不含凭据，则直接返回原异常，零开销保留原始类型与上下文。
     */
    @Nullable
    private static Throwable sanitizeCause(@Nullable Throwable ex) {
        if (ex == null || !containsEmbeddedCredentials(ex, Collections.newSetFromMap(new IdentityHashMap<>()))) {
            return ex;
        }
        return cloneSanitizedThrowable(ex, Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    private static boolean containsEmbeddedCredentials(Throwable ex, Set<Throwable> visited) {
        if (!visited.add(ex)) {
            return false;
        }
        String message = ex.getMessage();
        if (message != null && message.contains("@") && URI_USERINFO_PATTERN.matcher(message).find()) {
            return true;
        }
        if (ex.getCause() != null && containsEmbeddedCredentials(ex.getCause(), visited)) {
            return true;
        }
        for (Throwable suppressed : ex.getSuppressed()) {
            if (containsEmbeddedCredentials(suppressed, visited)) {
                return true;
            }
        }
        return false;
    }

    private static Throwable cloneSanitizedThrowable(Throwable ex, Set<Throwable> visited) {
        if (!visited.add(ex)) {
            return new RuntimeException(ex.getClass().getName() + " (cyclic reference)");
        }
        String safeMessage = sanitizeCredentials(ex.getMessage());
        Throwable sanitizedCause = ex.getCause() != null
                ? cloneSanitizedThrowable(ex.getCause(), visited)
                : null;

        Throwable sanitized;
        if (ex instanceof IOException) {
            sanitized = new IOException(safeMessage, sanitizedCause);
        } else if (ex instanceof InterruptedException) {
            InterruptedException interrupted = new InterruptedException(safeMessage);
            if (sanitizedCause != null) {
                interrupted.initCause(sanitizedCause);
            }
            sanitized = interrupted;
        } else {
            String prefixedMessage = safeMessage != null
                    ? ex.getClass().getName() + ": " + safeMessage
                    : ex.getClass().getName();
            sanitized = new RuntimeException(prefixedMessage, sanitizedCause);
        }
        sanitized.setStackTrace(ex.getStackTrace());
        for (Throwable suppressed : ex.getSuppressed()) {
            sanitized.addSuppressed(cloneSanitizedThrowable(suppressed, visited));
        }
        return sanitized;
    }

    @Nullable
    private static char[] toPasswordChars(@Nullable String password) {
        return password != null ? password.toCharArray() : null;
    }
}
