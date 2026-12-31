// SPDX-License-Identifier: LicenseRef-MITNC-1.1
// Rights-Reserved: TDM reserved under EU 2019/790 Art. 4(3), subject to LICENSE

package io.github.codingox.nats.autoconfigure;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import io.github.codingox.nats.annotation.StartPolicy;
import io.github.codingox.nats.jetstream.ProvisioningMode;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.lang.Nullable;

/**
 * NATS Spring Boot 顶层配置属性（前缀 {@code nats}）。
 */
@ConfigurationProperties(prefix = "nats")
public class NatsProperties {

    /** 是否启用 NATS 自动装配 */
    private boolean enabled = true;

    /** NATS 服务器地址列表 */
    private List<String> servers = new ArrayList<>(List.of("nats://localhost:4222"));

    /** 连接名称（为空时默认回退 spring.application.name） */
    @Nullable
    private String connectionName;

    /** 首次建立连接超时时间 */
    private Duration connectionTimeout = Duration.ofSeconds(5);

    /** 断线重连间隔 */
    private Duration reconnectWait = Duration.ofSeconds(2);

    /** 最大重连次数，-1 表示无限重连（Starter 默认策略，覆盖 jnats 默认的 60；仅作用于建连后的断线重连） */
    private int maxReconnects = -1;

    private final Auth auth = new Auth();
    private final Tls tls = new Tls();
    private final Shutdown shutdown = new Shutdown();
    private final Core core = new Core();
    private final JetStream jetstream = new JetStream();
    private final Metrics metrics = new Metrics();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public List<String> getServers() {
        return servers;
    }

    public void setServers(List<String> servers) {
        this.servers = servers;
    }

    @Nullable
    public String getConnectionName() {
        return connectionName;
    }

    public void setConnectionName(@Nullable String connectionName) {
        this.connectionName = connectionName;
    }

    public Duration getConnectionTimeout() {
        return connectionTimeout;
    }

    public void setConnectionTimeout(Duration connectionTimeout) {
        this.connectionTimeout = connectionTimeout;
    }

    public Duration getReconnectWait() {
        return reconnectWait;
    }

    public void setReconnectWait(Duration reconnectWait) {
        this.reconnectWait = reconnectWait;
    }

    public int getMaxReconnects() {
        return maxReconnects;
    }

    public void setMaxReconnects(int maxReconnects) {
        this.maxReconnects = maxReconnects;
    }

    public Auth getAuth() {
        return auth;
    }

    public Tls getTls() {
        return tls;
    }

    public Shutdown getShutdown() {
        return shutdown;
    }

    public Core getCore() {
        return core;
    }

    public JetStream getJetstream() {
        return jetstream;
    }

    public Metrics getMetrics() {
        return metrics;
    }

    /**
     * 认证配置（四种方式互斥，混配多个时启动失败）。
     */
    public static class Auth {
        @Nullable
        private String username;
        @Nullable
        private String password;
        @Nullable
        private String token;
        @Nullable
        private String credentialsFile;
        @Nullable
        private String nkeySeed;

        @Nullable
        public String getUsername() {
            return username;
        }

        public void setUsername(@Nullable String username) {
            this.username = username;
        }

        @Nullable
        public String getPassword() {
            return password;
        }

        public void setPassword(@Nullable String password) {
            this.password = password;
        }

        @Nullable
        public String getToken() {
            return token;
        }

        public void setToken(@Nullable String token) {
            this.token = token;
        }

        @Nullable
        public String getCredentialsFile() {
            return credentialsFile;
        }

        public void setCredentialsFile(@Nullable String credentialsFile) {
            this.credentialsFile = credentialsFile;
        }

        @Nullable
        public String getNkeySeed() {
            return nkeySeed;
        }

        public void setNkeySeed(@Nullable String nkeySeed) {
            this.nkeySeed = nkeySeed;
        }
    }

    /**
     * TLS 安全传输配置。
     */
    public static class Tls {
        private boolean enabled = false;
        @Nullable
        private String trustStore;
        @Nullable
        private String trustStorePassword;
        @Nullable
        private String keyStore;
        @Nullable
        private String keyStorePassword;
        /** 跳过证书校验（仅限本地测试，开启时启动打印 WARN） */
        private boolean insecure = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        @Nullable
        public String getTrustStore() {
            return trustStore;
        }

        public void setTrustStore(@Nullable String trustStore) {
            this.trustStore = trustStore;
        }

        @Nullable
        public String getTrustStorePassword() {
            return trustStorePassword;
        }

        public void setTrustStorePassword(@Nullable String trustStorePassword) {
            this.trustStorePassword = trustStorePassword;
        }

        @Nullable
        public String getKeyStore() {
            return keyStore;
        }

        public void setKeyStore(@Nullable String keyStore) {
            this.keyStore = keyStore;
        }

        @Nullable
        public String getKeyStorePassword() {
            return keyStorePassword;
        }

        public void setKeyStorePassword(@Nullable String keyStorePassword) {
            this.keyStorePassword = keyStorePassword;
        }

        public boolean isInsecure() {
            return insecure;
        }

        public void setInsecure(boolean insecure) {
            this.insecure = insecure;
        }
    }

    /**
     * 优雅停机超时配置。
     */
    public static class Shutdown {
        /** 等待在途业务任务完成的宽限上限 */
        private Duration listenerStopTimeout = Duration.ofSeconds(30);
        /** 仅对 Starter 自建连接执行 drain 的超时上限 */
        private Duration drainTimeout = Duration.ofSeconds(10);

        public Duration getListenerStopTimeout() {
            return listenerStopTimeout;
        }

        public void setListenerStopTimeout(Duration listenerStopTimeout) {
            this.listenerStopTimeout = listenerStopTimeout;
        }

        public Duration getDrainTimeout() {
            return drainTimeout;
        }

        public void setDrainTimeout(Duration drainTimeout) {
            this.drainTimeout = drainTimeout;
        }
    }

    /**
     * Core NATS 相关配置。
     */
    public static class Core {
        /** NatsTemplate.request 默认超时 */
        private Duration requestTimeout = Duration.ofSeconds(5);
        /** Core 监听/响应异步任务（CompletableFuture）可选超时保护；为空表示不启用，不复用 requestTimeout */
        @Nullable
        private Duration asyncTimeout;
        /** Core 监听器/响应端默认单实例并发上限 */
        private int defaultConcurrency = 1;
        /** 单个 Core 监听器/响应端的有界待处理队列上限，防过载 OOM */
        private int maxPendingTasks = 1024;
        /** @NatsResponder 默认队列组（为空时自动回退 spring.application.name） */
        @Nullable
        private String defaultResponderQueueGroup;
        /** 未知异常默认不回传具体 message，防敏感堆栈/路径泄露 */
        private boolean includeErrorMessage = false;

        public Duration getRequestTimeout() {
            return requestTimeout;
        }

        public void setRequestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
        }

        @Nullable
        public Duration getAsyncTimeout() {
            return asyncTimeout;
        }

        public void setAsyncTimeout(@Nullable Duration asyncTimeout) {
            this.asyncTimeout = asyncTimeout;
        }

        public int getDefaultConcurrency() {
            return defaultConcurrency;
        }

        public void setDefaultConcurrency(int defaultConcurrency) {
            this.defaultConcurrency = defaultConcurrency;
        }

        public int getMaxPendingTasks() {
            return maxPendingTasks;
        }

        public void setMaxPendingTasks(int maxPendingTasks) {
            this.maxPendingTasks = maxPendingTasks;
        }

        @Nullable
        public String getDefaultResponderQueueGroup() {
            return defaultResponderQueueGroup;
        }

        public void setDefaultResponderQueueGroup(@Nullable String defaultResponderQueueGroup) {
            this.defaultResponderQueueGroup = defaultResponderQueueGroup;
        }

        public boolean isIncludeErrorMessage() {
            return includeErrorMessage;
        }

        public void setIncludeErrorMessage(boolean includeErrorMessage) {
            this.includeErrorMessage = includeErrorMessage;
        }
    }

    /**
     * JetStream 相关配置。
     */
    public static class JetStream {
        /** 是否启用 JetStream 自动装配（按需触发，纯 Core 应用无需服务端开启 -js） */
        private boolean enabled = true;
        @Nullable
        private String domain;
        @Nullable
        private String prefix;
        /** JetStreamTemplate 单次发布默认超时 */
        private Duration publishTimeout = Duration.ofSeconds(5);
        /** Durable 自动推导前缀（为空时回退 spring.application.name） */
        @Nullable
        private String durablePrefix;
        /** 严格漂移校验模式：为 true 时，显式运行参数与服务端 Consumer 不一致直接启动失败 */
        private boolean strictValidation = false;
        /** Stream 资源策略：默认 BIND_ONLY（仅推荐 DEV 改为 CREATE_IF_ABSENT） */
        private ProvisioningMode streamProvisioning = ProvisioningMode.BIND_ONLY;
        /** Consumer 资源策略：默认 CREATE_IF_ABSENT */
        private ProvisioningMode consumerProvisioning = ProvisioningMode.CREATE_IF_ABSENT;
        /** 全局静态 Stream 映射（兼容生产最小权限，优先于服务端反查） */
        private List<StreamMapping> streams = new ArrayList<>();
        private final Consumer consumer = new Consumer();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        @Nullable
        public String getDomain() {
            return domain;
        }

        public void setDomain(@Nullable String domain) {
            this.domain = domain;
        }

        @Nullable
        public String getPrefix() {
            return prefix;
        }

        public void setPrefix(@Nullable String prefix) {
            this.prefix = prefix;
        }

        public Duration getPublishTimeout() {
            return publishTimeout;
        }

        public void setPublishTimeout(Duration publishTimeout) {
            this.publishTimeout = publishTimeout;
        }

        @Nullable
        public String getDurablePrefix() {
            return durablePrefix;
        }

        public void setDurablePrefix(@Nullable String durablePrefix) {
            this.durablePrefix = durablePrefix;
        }

        public boolean isStrictValidation() {
            return strictValidation;
        }

        public void setStrictValidation(boolean strictValidation) {
            this.strictValidation = strictValidation;
        }

        public ProvisioningMode getStreamProvisioning() {
            return streamProvisioning;
        }

        public void setStreamProvisioning(ProvisioningMode streamProvisioning) {
            this.streamProvisioning = streamProvisioning;
        }

        public ProvisioningMode getConsumerProvisioning() {
            return consumerProvisioning;
        }

        public void setConsumerProvisioning(ProvisioningMode consumerProvisioning) {
            this.consumerProvisioning = consumerProvisioning;
        }

        public List<StreamMapping> getStreams() {
            return streams;
        }

        public void setStreams(List<StreamMapping> streams) {
            this.streams = streams;
        }

        public Consumer getConsumer() {
            return consumer;
        }
    }

    /**
     * 静态 Stream 与 Subject 覆盖映射条目。
     */
    public static class StreamMapping {
        private String name = "";
        private List<String> subjects = new ArrayList<>();

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public List<String> getSubjects() {
            return subjects;
        }

        public void setSubjects(List<String> subjects) {
            this.subjects = subjects;
        }
    }

    /**
     * JetStream Consumer 全局默认值（仅用于新建 Consumer 与本地流控，不触发已有 Consumer 漂移告警）。
     */
    public static class Consumer {
        private int concurrency = 1;
        /** 本地持有未完成消息总量上限；<= 0 表示自动跟随 concurrency */
        private int prefetch = 0;
        private Duration ackWait = Duration.ofSeconds(30);
        private int maxDeliver = 5;
        private StartPolicy startPolicy = StartPolicy.ALL;
        private final AutoInProgress autoInProgress = new AutoInProgress();
        private final Retry retry = new Retry();

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public int getPrefetch() {
            return prefetch;
        }

        public void setPrefetch(int prefetch) {
            this.prefetch = prefetch;
        }

        public Duration getAckWait() {
            return ackWait;
        }

        public void setAckWait(Duration ackWait) {
            this.ackWait = ackWait;
        }

        public int getMaxDeliver() {
            return maxDeliver;
        }

        public void setMaxDeliver(int maxDeliver) {
            this.maxDeliver = maxDeliver;
        }

        public StartPolicy getStartPolicy() {
            return startPolicy;
        }

        public void setStartPolicy(StartPolicy startPolicy) {
            this.startPolicy = startPolicy;
        }

        public AutoInProgress getAutoInProgress() {
            return autoInProgress;
        }

        public Retry getRetry() {
            return retry;
        }
    }

    /**
     * 自动续期（inProgress）配置。
     */
    public static class AutoInProgress {
        private boolean enabled = true;
        /** 单条消息自动续期总时长上限 */
        private Duration maxDuration = Duration.ofMinutes(5);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getMaxDuration() {
            return maxDuration;
        }

        public void setMaxDuration(Duration maxDuration) {
            this.maxDuration = maxDuration;
        }
    }

    /**
     * 本地指数退避重投配置。
     */
    public static class Retry {
        private Duration initialDelay = Duration.ofSeconds(1);
        private double multiplier = 2.0;
        private Duration maxDelay = Duration.ofSeconds(30);

        public Duration getInitialDelay() {
            return initialDelay;
        }

        public void setInitialDelay(Duration initialDelay) {
            this.initialDelay = initialDelay;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
        }
    }

    /**
     * 可观测性指标配置。
     */
    public static class Metrics {
        /** 是否启用 Micrometer 指标采集（仅在类路径存在 MeterRegistry 且容器存在 Bean 时生效） */
        private boolean enabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }
    }
}
