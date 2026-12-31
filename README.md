# NATS Spring Boot

[![License: MITNC-1.1](https://img.shields.io/badge/License-MITNC--1.1-red.svg)](LICENSE)

面向 Spring Boot 3（JDK 21）的 NATS Core 与 JetStream 集成 Starter，直接基于官方 [`io.nats:jnats`](https://github.com/nats-io/nats.java) 构建。无需引入 `spring-web`，即可通过最少配置获得对象收发、注解监听、Request-Reply 跨语言错误回包、JetStream 可靠 Pull 消费、Actuator 健康检查、低基数 Micrometer 指标与优雅停机能力，同时保留随时直达 NATS 原生 API 的逃生舱。

> [!NOTE]
> **当前状态（`0.1.0-SNAPSHOT` 首版发布准备就绪）**：M1–M6 已全部完成，包含 Core NATS、JetStream、优雅停机、可选隔离的 Actuator 健康检查与 Micrometer 指标、真实消费方示例模块 `nats-spring-boot-examples`、测试分层（`test` vs `verify`）以及 `-Prelease` 源码/Javadoc/GPG 签名打包配置；尚未正式发布至 Maven Central。

---

## ✨ 核心特性

- **Core NATS 与 JetStream 双入口并重**：分别提供 `NatsTemplate` / `@NatsListener` / `@NatsResponder`（至多一次实时通信）与 `JetStreamTemplate` / `@JetStreamListener`（至少一次持久化 Pull 消费），语义清晰隔离。
- **轻量依赖与可选组件严格隔离**：`nats-spring-boot-starter` 显式引入 4 个轻量 Jackson 2.x 模块而非 `spring-boot-starter-json`，**零 `spring-web` 传递依赖**（CI 强门禁校验）；Jackson、Spring Boot Actuator、Micrometer 均为可选依赖，缺省类路径下零 `NoClassDefFoundError`。
- **原生逃生舱与连接所有权隔离**：直接复用 `io.nats.client` 原生类型（`Message`、`Headers`、`PublishAck`、`PublishOptions`、`NatsJetStreamMetaData`）；支持外部注入共享 `Connection`，严格遵守「谁创建谁关闭」。
- **面向生产的可靠性与虚拟线程友好**：基于 JDK 21 虚拟线程与 `ReentrantLock`（无 I/O 路径 `synchronized` Pinning）；Core 侧提供独立有界队列与 `SERVICE_UNAVAILABLE` 过载保护及可选 `async-timeout`；JetStream 侧提供 `PullCreditLedger` 有界 `prefetch`、自动续期（`inProgress()`）安全窗口与总时长上限、`AUTO`/`MANUAL` 原子确认守卫及基于 `SmartLifecycle` 的优雅停机。
- **低基数可观测性**：提供零外部依赖的 `NatsMetricsRecorder` 门面（API 签名不接收 `subject` 参数，从根源杜绝高基数标签爆炸）与无阻塞脱敏的 `NatsHealthIndicator`。

---

## 🧱 架构与模块结构

```mermaid
flowchart TD
    subgraph AppLayer ["业务应用层"]
        CoreUsage["Core 入口<br/>NatsTemplate / @NatsListener / @NatsResponder"]
        JsUsage["JetStream 入口<br/>JetStreamTemplate / @JetStreamListener"]
        NativeUsage["原生逃生舱<br/>Connection / JetStream / JetStreamManagement"]
    end

    subgraph StarterLayer ["nats-spring-boot-starter / autoconfigure"]
        Config["配置与校验<br/>NatsProperties (nats.*)"]
        CoreRuntime["Core 容器与模板<br/>DefaultNatsTemplate / CoreNatsListenerContainer"]
        JsRuntime["JetStream 容器与治理<br/>DefaultJetStreamTemplate / JetStreamListenerContainer"]
        Obs["可选可观测性 (Actuator / Micrometer)<br/>NatsHealthIndicator / MicrometerNatsMetricsRecorder"]
        Ext["核心扩展点<br/>Codec / ErrorHandler / FailureHandler / Customizers"]
    end

    subgraph ClientLayer ["官方底层客户端"]
        Jnats["io.nats:jnats (2.27.0)"]
    end

    CoreUsage --> CoreRuntime
    JsUsage --> JsRuntime
    CoreRuntime --> Config
    JsRuntime --> Config
    CoreRuntime --> Ext
    JsRuntime --> Ext
    CoreRuntime -.-> Obs
    JsRuntime -.-> Obs
    CoreRuntime --> Jnats
    JsRuntime --> Jnats
    NativeUsage --> Jnats
```

### 多模块总览

| 模块目录 | Maven 坐标（`groupId: io.github.codingox`） | 职责说明 |
| --- | --- | --- |
| [pom.xml](pom.xml) | `nats-spring-boot-parent` | 父 POM，统一管理 JDK 21、Spring Boot BOM、`jnats`、测试分层（`surefire`/`failsafe`）、Maven Central 元数据与 `-Prelease` profile |
| [nats-spring-boot-autoconfigure](nats-spring-boot-autoconfigure/pom.xml) | `nats-spring-boot-autoconfigure` | 公开 API、注解、`NatsProperties`、异常体系、扩展点、Core/JetStream 容器、可选健康检查与指标及自动装配 |
| [nats-spring-boot-starter](nats-spring-boot-starter/pom.xml) | `nats-spring-boot-starter` | 业务聚合 Starter，整合 `autoconfigure`、`spring-boot-starter`、`jnats` 与 4 个轻量 Jackson 2.x 模块（零 `spring-web`） |
| [nats-spring-boot-examples](nats-spring-boot-examples/pom.xml) | `nats-spring-boot-examples` | 3 组独立可运行的真实消费方示例应用与 `*IT.java`（不发布到 Maven Central） |

### 运行与构建基线

| 维度 | 基线版本（核验自根 `pom.xml`） |
| --- | --- |
| JDK | Java 21（`maven.compiler.release=21`，开启 `-parameters`） |
| Spring Boot | `3.5.16` |
| NATS Java 客户端 | `io.nats:jnats` `2.27.0` |
| 构建工具 | Maven（内置 Maven Wrapper：`mvnw` / `mvnw.cmd`） |

---

## 🚀 快速开始

### 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.codingox</groupId>
    <artifactId>nats-spring-boot-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

### 2. 最简配置

```yaml
spring:
  application:
    name: order-service

nats:
  servers:
    - nats://localhost:4222
```

> 无需任何 `@Enable*` 注解。纯 Core 应用启动时绝不会触发 `connection.jetStream()`，服务端无需开启 `-js`。

### 3. Core NATS：发布订阅与 Request-Reply

```java
// 发布与请求响应（Class<T> 与 ParameterizedTypeReference<T> 同步/异步 2x2 对称）
natsTemplate.publish("device.online", event);
Stock stock = natsTemplate.request("inventory.get", query, Stock.class);
```

```java
// 普通订阅（全实例广播）；指定 queueGroup 可实现组内负载均衡
@NatsListener("device.*")
public void onDeviceEvent(DeviceEvent event, @NatsSubject String subject) {
    dashboard.refresh(subject, event);
}

// 请求响应：默认按 spring.application.name 加入 Queue Group，防止多实例重复执行
@NatsResponder("inventory.get")
public Stock getStock(StockQuery query) {
    return inventory.find(query.productId());
}
```

### 4. JetStream：持久化发布与 Pull 消费

```java
// 持久化发布（快捷传入 messageId 映射 Nats-Msg-Id 启用服务端去重）
PublishAck ack = jetStreamTemplate.publish("order.created", event, event.orderId());
```

```java
// 自动确认模式（默认 AckMode.AUTO）：成功返回自动 ACK，异常交由 JetStreamFailureHandler 退避重投或 TERM
@JetStreamListener(subject = "order.created", stream = "ORDERS", durable = "inventory-deduct")
public void deductStock(OrderCreated event) {
    inventory.deductOnce(event.orderId());
}

// 手动确认模式（AckMode.MANUAL）：注入单次终态语义的 JetStreamAcknowledgment
@JetStreamListener(subject = "order.audit", ackMode = AckMode.MANUAL)
public void auditOrder(OrderCreated event, JetStreamAcknowledgment ack) {
    auditService.record(event);
    ack.ack();
}
```

---

## 📊 可观测性（Actuator & Micrometer）

两项能力均采用**可选依赖隔离**设计：业务按需自行引入 `spring-boot-starter-actuator` 或 `micrometer-core` 即可自动生效；未引入时自动跳过且零报错。

### Actuator 健康检查（`NatsHealthIndicator`）

- Bean 名称：`natsHealthIndicator`，开关：`management.health.nats.enabled`（未显式配置时遵循 `management.health.defaults.enabled`，默认 `true`）。
- 仅执行**无阻塞本地状态读取**（绝不调用 `flush()`、`jetStream()` 等网络 I/O）。
- 状态映射：`Connection.Status.CONNECTED` → `UP`；其他状态（`RECONNECTING` / `CONNECTING` / `DISCONNECTED` / `CLOSED` / `null`）→ `DOWN`。
- 安全脱敏明细（绝不泄露 `nonce`、`clientIp`、凭据或堆栈）：
  - `status`：连接状态枚举名（null 时为 `"UNKNOWN"`）
  - `connectedUrl`：优先读取 `getConnectedUrlRedacted()`，并防御性脱敏 `userinfo@` 为 `***@`
  - `serverInfo`（非 `EMPTY_INFO` 时）：白名单输出非空的 `serverId`、`serverName`、`version`、`cluster`、`jetStreamAvailable`、`maxPayload`，以及仅在开启时写入 `lameDuckMode: true`

### Micrometer 低基数指标清单

开关：`nats.metrics.enabled`（默认 `true`，仅在类路径存在 `MeterRegistry` 且容器存在对应 Bean 时生效）。

| 指标名 | 类型 | 标签（Tags） | 合法取值说明 |
| --- | --- | --- | --- |
| `nats.core.publish` | Timer | `outcome` | `success` / `error` |
| `nats.core.request` | Timer | `outcome` | `success` / `timeout` / `no_responders` / `remote_error` / `cancelled` / `error` |
| `nats.core.consume` | Timer | `listener`, `mode`, `outcome` | `mode`: `listener`/`responder`；`outcome`: `success`/`error`/`timeout`/`aborted` |
| `nats.core.overload` | Counter | `listener`, `mode` | `mode`: `listener`/`responder`（队列满丢弃或回包 `SERVICE_UNAVAILABLE`） |
| `nats.jetstream.publish` | Timer | `outcome` | `success` / `timeout` / `error` |
| `nats.jetstream.consume` | Timer | `listener`, `stream`, `durable`, `ack_mode`, `outcome` | `ack_mode`: `auto`/`manual`；`outcome`: `success`/`error`/`revoked` |
| `nats.jetstream.retry` | Counter | `listener`, `stream`, `durable` | `AUTO`（`nak_delay` 或未耗尽 `nak`）与 `MANUAL`（`nak` / `nak_delay`）触发重试计数 |
| `nats.jetstream.ack` | Counter | `listener`, `stream`, `durable`, `action` | `ack` / `nak` / `nak_delay` / `term` / `revoked` / `unacknowledged` |

> **防高基数护栏**：`NatsMetricsRecorder` 所有接口方法签名均不接受 `subject` 参数，空/空白标签值自动清洗为 `"unknown"`，指标记录异常内部捕获隔离，绝不影响业务主链路。

---

## ⚙️ 完整配置速查（核验自 `NatsProperties`）

### 连接、认证、TLS 与停机

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `nats.enabled` | `true` | 是否启用 NATS 自动装配 |
| `nats.servers` | `["nats://localhost:4222"]` | NATS 服务器地址列表 |
| `nats.connection-name` | 无（回退 `spring.application.name`） | 客户端连接名称 |
| `nats.connection-timeout` | `5s` | 首次建连超时 |
| `nats.reconnect-wait` | `2s` | 断线重连间隔 |
| `nats.max-reconnects` | `-1` | 最大断线重连次数（`-1` 为无限重连，覆盖 `jnats` 默认 `60`） |
| `nats.auth.username` / `password` | 无 | 用户名密码认证（与其他认证方式互斥） |
| `nats.auth.token` | 无 | Token 认证（互斥） |
| `nats.auth.credentials-file` | 无 | `.creds` 凭据文件路径（互斥） |
| `nats.auth.nkey-seed` | 无 | NKey Seed（互斥） |
| `nats.tls.enabled` | `false` | 是否启用 TLS |
| `nats.tls.trust-store` / `trust-store-password` | 无 | TrustStore 路径与密码 |
| `nats.tls.key-store` / `key-store-password` | 无 | KeyStore 路径与密码（mTLS） |
| `nats.tls.insecure` | `false` | 跳过证书校验（仅限本地测试，开启时启动打印 WARN） |
| `nats.shutdown.listener-stop-timeout` | `30s` | 优雅停机等待在途任务宽限上限 |
| `nats.shutdown.drain-timeout` | `10s` | Starter 自建连接停机 `drain` 超时上限 |

### Core NATS 与可观测性

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `nats.core.request-timeout` | `5s` | `NatsTemplate.request` 默认超时 |
| `nats.core.async-timeout` | 无（不启用） | `@NatsListener`/`@NatsResponder` 异步 `CompletableFuture` 可选超时保护（独立于 `request-timeout`） |
| `nats.core.default-concurrency` | `1` | Core 监听器/响应端默认单实例并发上限 |
| `nats.core.max-pending-tasks` | `1024` | 单个 Core 监听器/响应端有界待处理队列上限 |
| `nats.core.default-responder-queue-group` | 无（回退 `spring.application.name`） | `@NatsResponder` 默认队列组 |
| `nats.core.include-error-message` | `false` | 未知异常默认不回传具体 message，防敏感信息泄露 |
| `nats.metrics.enabled` | `true` | 是否启用 Micrometer 指标采集 |
| `management.health.nats.enabled` | 回退 `management.health.defaults.enabled`（`true`） | 是否启用 `NatsHealthIndicator` |

### JetStream 与 Consumer

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `nats.jetstream.enabled` | `true` | 是否启用 JetStream 自动装配（按需惰性触发；设为 `false` 且存在 `@JetStreamListener` 时 Fail-Fast） |
| `nats.jetstream.domain` / `prefix` | 无 | JetStream Domain 或 API Prefix（互斥） |
| `nats.jetstream.publish-timeout` | `5s` | `JetStreamTemplate` 默认发布超时（显式传入原生 `PublishOptions` 时原样尊重） |
| `nats.jetstream.durable-prefix` | 无（回退 `spring.application.name`） | Durable 自动推导前缀 |
| `nats.jetstream.strict-validation` | `false` | 为 `true` 时显式运行参数与服务端 Consumer 漂移直接启动失败 |
| `nats.jetstream.stream-provisioning` | `BIND_ONLY` | Stream 初始化策略（生产推荐默认 `BIND_ONLY`，本地/DEV 可设为 `CREATE_IF_ABSENT`） |
| `nats.jetstream.consumer-provisioning` | `CREATE_IF_ABSENT` | Consumer 初始化策略 |
| `nats.jetstream.streams[].name` / `subjects` | `[]` | 全局静态 Stream 与 Subject 映射（优先于服务端反查） |
| `nats.jetstream.consumer.concurrency` | `1` | 默认单实例消费并发上限 |
| `nats.jetstream.consumer.prefetch` | `0`（跟随 `concurrency`） | 本地持有未完成消息总量上限；显式声明须 `>= concurrency` |
| `nats.jetstream.consumer.ack-wait` | `30s` | 新建 Consumer 默认确认等待时间 |
| `nats.jetstream.consumer.max-deliver` | `5` | 新建 Consumer 默认最大总投递次数 |
| `nats.jetstream.consumer.start-policy` | `ALL` | 新建 Consumer 默认消费起点（已有 Consumer 永不重置） |
| `nats.jetstream.consumer.auto-in-progress.enabled` | `true` | `AUTO` 模式自动续期开关 |
| `nats.jetstream.consumer.auto-in-progress.max-duration` | `5m` | 单条消息自动续期总时长上限 |
| `nats.jetstream.consumer.retry.initial-delay` | `1s` | 指数退避初始延迟 |
| `nats.jetstream.consumer.retry.multiplier` | `2.0` | 指数退避倍率 |
| `nats.jetstream.consumer.retry.max-delay` | `30s` | 指数退避最大延迟 |

### 公开扩展点

| 扩展点接口 | 覆盖策略 | 用途 |
| --- | --- | --- |
| `NatsMessageCodec` | 单例替换 | 自定义载荷编解码（默认内置隔离的 JSON / UTF-8 / `byte[]` 规则） |
| `ResponderErrorHandler` | 单例替换 | 将 `@NatsResponder` 异常映射为安全的跨语言 `ResponderError`（`X-Error-Code` + UTF-8 Body） |
| `JetStreamFailureHandler` | 单例替换 | 接管 `@JetStreamListener(AUTO)` 本地失败决策（`NAK_WITH_DELAY` / `NAK` / `TERM`） |
| `NatsConnectionOptionsCustomizer` | 多 Bean（`@Order`） | 仅在 Starter 自建连接时定制原生 `io.nats.client.Options.Builder` |
| `JetStreamConsumerCustomizer` | 多 Bean（`@Order`） | 仅在新建 Consumer 时定制原生 `ConsumerConfiguration.Builder` |

---

## 💡 常见异常与最佳实践

- **`NatsNoRespondersException`**：Core Request-Reply 目标 Subject 无在线 `@NatsResponder` 监听（服务端返回 503 No Responders）。
- **`NatsRequestTimeoutException`**：Core 请求在 `request-timeout`（或 `RequestOptions.timeout`）内未收到响应。
- **`NatsRemoteException`**：远端 Responder 通过 `X-Error-Code` Header + UTF-8 Body 主动返回业务/服务错误，可通过 `getErrorCode()` 与 `getErrorMessage()` 读取（天然支持中文）。
- **`NatsNonRetryableException`**：在 `@JetStreamListener(AUTO)` 中抛出时，默认 `JetStreamFailureHandler` 直接执行 `TERM` 终止无效重试。
- **最佳实践**：
  1. 生产环境保持 `nats.jetstream.stream-provisioning=BIND_ONLY`，由运维/IaC 提前管理 Stream；
  2. 订单、支付等核心消费者显式指定稳定的 `stream` 与 `durable`；
  3. 对高并发异步 `@NatsResponder` 显式配置 `nats.core.async-timeout` 防止慢任务占满并发许可；
  4. `MANUAL` 模式务必在业务路径显式调用 `ack()` / `nak()` / `nakWithDelay()` / `term()`（框架绝不替业务自动 ACK）。

---

## 🧪 示例模块导航（`nats-spring-boot-examples`）

生产依赖**仅**引入 `io.github.codingox:nats-spring-boot-starter`，完整演示真实消费方用法：

- **非 Web 应用开箱即用**：`io.github.codingox.nats.examples.nonweb`（`NonWebNatsExampleApplication` / `NonWebExampleIT`）— 纯 Core NATS 容器、零 `spring-web`、零 `@Enable*`、`Instant` + `@NatsSubject` 自动绑定。
- **Core Request-Reply 与中文业务错误回包**：`io.github.codingox.nats.examples.requestreply`（`RequestReplyExampleApplication` / `RequestReplyExampleIT`）— 正常 DTO 往返与自定义 `ResponderErrorHandler` 回传 `X-Error-Code: INSUFFICIENT_STOCK` + 中文 UTF-8 描述。
- **JetStream 可靠消费**：`io.github.codingox.nats.examples.jetstream`（`JetStreamExampleApplication` / `JetStreamExampleIT`）— `messageId` 服务端去重、`AUTO` 瞬时失败退避重投最终 ACK、`MANUAL` 显式确认后 `numAckPending == 0`。

---

## 🛠️ 构建、测试分层与发布打包

环境前提：本机安装 **JDK 21**（集成测试需本地可用 Docker）。

### macOS / Linux

```bash
# 1. 纯内存单元测试（不依赖 Docker，surefire 自动排除 *IT / *IntegrationTest）
DOCKER_HOST=unix:///nonexistent ./mvnw -B clean test

# 2. 依赖门禁：校验 starter 与 examples 零 spring-web 传递依赖
./mvnw -B test-compile dependency:tree -pl nats-spring-boot-starter,nats-spring-boot-examples -am -Dincludes=org.springframework:spring-web

# 3. 发布打包校验（生成 sources.jar 与 javadoc.jar；正式发版去掉 -Dgpg.skip=true）
./mvnw -B -Prelease -Dgpg.skip=true package -DskipTests

# 4. 全量验证（单元测试 + failsafe 执行全部 Testcontainers 与示例 *IT.java）
./mvnw -B verify
```

### Windows (PowerShell)

```powershell
# 1. 纯内存单元测试（无 Docker）
$env:DOCKER_HOST='unix:///nonexistent'; .\mvnw.cmd -B clean test; Remove-Item Env:DOCKER_HOST

# 2. 依赖门禁
.\mvnw.cmd -B test-compile dependency:tree -pl nats-spring-boot-starter,nats-spring-boot-examples -am "-Dincludes=org.springframework:spring-web"

# 3. 发布打包校验
.\mvnw.cmd -B -Prelease "-Dgpg.skip=true" package -DskipTests

# 4. 全量验证
.\mvnw.cmd -B verify
```

---

## 📂 目录结构与权威文档

```text
nats-spring-boot/
├── pom.xml                          # 父 POM、BOM、测试分层、Maven Central 元数据与 release profile
├── LICENSE                          # MIT + No Capture License (MITNC-1.1)
├── mvnw / mvnw.cmd                  # Maven Wrapper
├── .github/workflows/ci.yml         # unit-test（无 Docker + 依赖门禁 + release 打包）与 integration-test（verify）
├── GLOSSARY.md                      # 项目领域术语表
├── docs/                            # 架构讨论与正式 API/配置设计文档
├── nats-spring-boot-autoconfigure/  # 公开 API、容器、可选健康检查/指标与自动装配模块
├── nats-spring-boot-starter/        # 业务聚合 Starter 模块
└── nats-spring-boot-examples/       # 真实消费方示例与 Testcontainers IT 模块
```

- [GLOSSARY.md](GLOSSARY.md) — 统一领域术语表
- [docs/api-and-config-design.md](docs/api-and-config-design.md) — 对外 API、配置项、确认权闭环与优雅停机正式设计
- [docs/design-discussion.md](docs/design-discussion.md) — 项目定位与核心设计讨论纪要
- [.github/workflows/ci.yml](.github/workflows/ci.yml) — GitHub Actions CI 工作流定义

---

## 📄 License

本项目采用 [MIT + No Capture License (`MITNC-1.1`)](LICENSE)（`SPDX-License-Identifier: LicenseRef-MITNC-1.1`，Source-Available / 非 OSI 标准开源协议）。

- **普通个人、研究与商业项目**：可按类 MIT 方式免费使用、修改、分发与商用（`NC` 指 *No Capture*，非 Creative Commons 非商用限制）。
- **权利保留**：依据完整 [LICENSE](LICENSE) 文本（含欧盟 TDM 权利保留 EU 2019/790 Art. 4(3)），对触发排除条件的特定 AI 实体不授予使用与数据挖掘权限。
