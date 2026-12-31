# NATS Spring Boot

[![License: MITNC-1.1](https://img.shields.io/badge/License-MITNC--1.1-red.svg)](LICENSE)

面向 Spring Boot 3（JDK 21）的 NATS Core 与 JetStream 集成 Starter，直接基于官方 [`io.nats:jnats`](https://github.com/nats-io/nats.java) 构建。目标是让业务以最少配置完成对象收发、注解监听、请求响应、流控确认与优雅停机，同时保留随时直达 NATS 原生 API 的能力。

> [!NOTE]
> **当前状态（`0.1.0-SNAPSHOT`）**：项目处于分阶段开发期，尚未发布至 Maven Central。当前仓库已完成多模块 Maven 骨架、全部公开 API 契约、配置属性（`NatsProperties`）、统一异常体系、核心工具类（`DurableNameGenerator`、`NatsSubjectMatcher`）单测以及 GitHub Actions 构建门禁；运行时自动装配与消费容器正在按已冻结设计分阶段实现。

---

## ✨ 核心设计特性

- **Core NATS 与 JetStream 双入口并重**：分别提供 `NatsTemplate` / `@NatsListener` / `@NatsResponder`（至多一次实时通信）与 `JetStreamTemplate` / `@JetStreamListener`（至少一次持久化消费），不通过全局持久化开关混淆投递语义。
- **轻量依赖与 Jackson 隔离**：`nats-spring-boot-starter` 显式引入 4 个轻量 Jackson 2.x 模块而非 `spring-boot-starter-json`，**不传递引入 `spring-web`**（由 CI 门禁强制校验）；`NatsMessageCodec` 公开接口零泄露 Jackson 类型，保留向 Spring Boot 4 / Jackson 3.x 演进的清晰边界。
- **原生逃生舱与连接所有权隔离**：直接复用 `io.nats.client` 原生类型（`Message`、`Headers`、`PublishAck`、`PublishOptions`、`NatsJetStreamMetaData`）；支持通过外部 Spring Bean 注入共享 `Connection`，并严格遵守「谁创建谁关闭」。
- **约定优先与确定性资源治理**：支持未显式声明 `durable` 时的确定性短摘要推导（不依赖 Java 类名或方法名）、`注解 → 静态映射 → 服务端反查` 三级 Stream 解析，以及 Stream / Consumer 分离的资源策略（默认 `BIND_ONLY` / `CREATE_IF_ABSENT`）与配置漂移分级校验。
- **面向生产的消费可靠性契约**：基于 Pull Consumer 的有界 `prefetch` 本地流控、自动续期（`inProgress()`）安全窗口与总时长上限、固定跨语言 Request-Reply 错误头协议（`X-Error-Code` + UTF-8 Body），以及基于 `SmartLifecycle` 的优雅停机。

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
        Ext["核心扩展点<br/>Codec / ErrorHandler / FailureHandler / Customizers"]
        Support["确定性解析与契约<br/>DurableNameGenerator / NatsSubjectMatcher / Exceptions"]
    end

    subgraph ClientLayer ["官方底层客户端"]
        Jnats["io.nats:jnats (2.27.0)"]
    end

    CoreUsage --> Config
    JsUsage --> Config
    CoreUsage --> Ext
    JsUsage --> Ext
    JsUsage --> Support
    Config --> Jnats
    Ext --> Jnats
    NativeUsage --> Jnats
```

### 多模块总览

| 模块目录 | Maven 坐标（`groupId: io.github.codingox`） | 职责说明 |
| --- | --- | --- |
| [pom.xml](pom.xml) | `nats-spring-boot-parent` | 父 POM，统一管理 JDK 21 编译参数、Spring Boot 与 `jnats` 版本 BOM |
| [nats-spring-boot-autoconfigure](nats-spring-boot-autoconfigure/pom.xml) | `nats-spring-boot-autoconfigure` | 公开 API、注解、`NatsProperties`、异常体系、扩展点、消费容器与自动装配实现（Jackson / Actuator / Micrometer 均为可选依赖） |
| [nats-spring-boot-starter](nats-spring-boot-starter/pom.xml) | `nats-spring-boot-starter` | 业务聚合 Starter，整合 `autoconfigure`、`spring-boot-starter`、`jnats` 与 4 个轻量 Jackson 2.x 模块（零 `spring-web` 传递依赖） |

### 运行与构建基线

| 维度 | 基线版本（核验自根 `pom.xml`） |
| --- | --- |
| JDK | Java 21（`maven.compiler.release=21`，开启 `-parameters`） |
| Spring Boot | `3.5.16`（面向 Spring Boot 3.x 主线） |
| NATS Java 客户端 | `io.nats:jnats` `2.27.0` |
| 构建工具 | Maven（仓库内置 Maven Wrapper：`mvnw` / `mvnw.cmd`） |

---

## 🚀 编程模型速览（已冻结公开契约）

> [!IMPORTANT]
> 以下代码展示已落盘在 `io.github.codingox.nats` 下的公开接口与注解契约；在运行时自动装配实现合并前，暂不可直接作为开箱即用依赖接入业务服务。

### Core NATS：在线发布订阅与 Request-Reply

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

### JetStream：持久化发布与 Pull 消费

```java
// 持久化发布（支持快捷传入 messageId 映射 Nats-Msg-Id 去重头）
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

完整的方法签名、参数注入规则、返回类型矩阵、确认权闭环与异常层级请查阅 [API 与配置设计文档](docs/api-and-config-design.md)。

---

## ⚙️ 核心配置与扩展点速查

### 最简配置

```yaml
nats:
  servers:
    - nats://localhost:4222
```

### 高频配置项（核验自 `NatsProperties`）

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `nats.enabled` | `true` | 是否启用 NATS 自动装配 |
| `nats.servers` | `["nats://localhost:4222"]` | NATS 服务器地址列表 |
| `nats.connection-timeout` / `reconnect-wait` | `5s` / `2s` | 首次建连超时与断线重连间隔 |
| `nats.max-reconnects` | `-1` | 断线重连次数上限，`-1` 表示无限重连（覆盖 `jnats` 默认 `60`） |
| `nats.auth.*` | 无 | `username`/`password`、`token`、`credentials-file`、`nkey-seed` 四种方式互斥校验 |
| `nats.shutdown.listener-stop-timeout` / `drain-timeout` | `30s` / `10s` | 停机等待在途任务宽限上限 / 自建连接 `drain` 超时 |
| `nats.core.request-timeout` | `5s` | `NatsTemplate.request` 默认超时 |
| `nats.core.default-concurrency` / `max-pending-tasks` | `1` / `1024` | Core 监听器单实例默认并发与有界等待队列上限 |
| `nats.jetstream.publish-timeout` | `5s` | `JetStreamTemplate` 默认发布超时（显式传入原生 `PublishOptions` 时完全尊重调用方） |
| `nats.jetstream.stream-provisioning` / `consumer-provisioning` | `bind_only` / `create_if_absent` | Stream 与 Consumer 初始化治理策略分离 |
| `nats.jetstream.consumer.concurrency` / `prefetch` | `1` / `0` | 单实例并发上限与本地未完成消息持有总量（`<= 0` 自动跟随 `concurrency`） |
| `nats.jetstream.consumer.ack-wait` / `max-deliver` | `30s` / `5` | 新建 Consumer 的默认确认窗口与最大总投递次数 |
| `nats.jetstream.consumer.auto-in-progress.enabled` / `max-duration` | `true` / `5m` | `AUTO` 模式自动续期开关及单条消息最长续期时长 |

> 完整配置参考（含 TLS、`nats.jetstream.streams` 静态映射、指数退避参数等）请见 [API 与配置设计文档 · 第六节](docs/api-and-config-design.md)。

### 公开扩展点

| 扩展点接口 | 覆盖策略 | 用途 |
| --- | --- | --- |
| `NatsMessageCodec` | 单例替换 | 自定义载荷编解码（默认内置隔离的 JSON / UTF-8 / `byte[]` 规则） |
| `ResponderErrorHandler` | 单例替换 | 将 `@NatsResponder` 异常映射为安全的跨语言 `ResponderError`（`X-Error-Code` + UTF-8 Body） |
| `JetStreamFailureHandler` | 单例替换 | 接管 `@JetStreamListener(AUTO)` 本地失败决策（`NAK_WITH_DELAY` / `NAK` / `TERM`） |
| `NatsConnectionOptionsCustomizer` | 多 Bean（`@Order`） | 仅在 Starter 自建连接时定制原生 `io.nats.client.Options.Builder` |
| `JetStreamConsumerCustomizer` | 多 Bean（`@Order`） | 仅在新建 Consumer 时定制原生 `ConsumerConfiguration.Builder` |

---

## 🛠️ 本地构建与验证

环境前提：本机安装 **JDK 21**（仓库内置 Maven Wrapper，无需单独安装 Maven）。

### macOS / Linux

```bash
# 编译并运行全部单元测试（含生成 spring-configuration-metadata.json）
./mvnw -B clean test

# 验证 nats-spring-boot-starter 不传递引入 spring-web（与 CI 门禁一致）
./mvnw -B test-compile dependency:tree -pl nats-spring-boot-starter -am -Dincludes=org.springframework:spring-web

# 安装快照到本地 Maven 仓库（~/.m2/repository）
./mvnw -B clean install
```

### Windows (PowerShell)

```powershell
# 编译并运行全部单元测试
.\mvnw.cmd -B clean test

# 验证 nats-spring-boot-starter 不传递引入 spring-web
.\mvnw.cmd -B test-compile dependency:tree -pl nats-spring-boot-starter -am "-Dincludes=org.springframework:spring-web"

# 安装快照到本地 Maven 仓库
.\mvnw.cmd -B clean install
```

---

## 📂 目录结构与文档导航

```text
nats-spring-boot/
├── pom.xml                          # 父 POM 与版本 BOM
├── LICENSE                          # MIT + No Capture License (MITNC-1.1)
├── mvnw / mvnw.cmd                  # Maven Wrapper
├── .github/workflows/ci.yml         # JDK 21 构建、单测与无 spring-web 依赖门禁
├── GLOSSARY.md                      # 项目领域术语表
├── docs/                            # 架构讨论与正式 API/配置设计文档
├── nats-spring-boot-autoconfigure/  # 公开 API 契约、配置属性、工具类与自动装配模块
└── nats-spring-boot-starter/        # 业务聚合 Starter 模块
```

### 权威文档索引

- [GLOSSARY.md](GLOSSARY.md) — NATS 消息路由（Subject、Core NATS、Queue Group、Request-Reply）与持久化消费（JetStream、Stream、Consumer、Durable、PubAck、ACK）统一术语表
- [docs/api-and-config-design.md](docs/api-and-config-design.md) — 对外 API、配置项、`prefetch` 计数口径、确认权闭环、异常与优雅停机正式设计（v2 收口版）
- [docs/design-discussion.md](docs/design-discussion.md) — 项目定位、核心原则、技术选型与边界讨论纪要
- [.github/workflows/ci.yml](.github/workflows/ci.yml) — GitHub Actions CI 构建与依赖检查定义

---

## 📄 License

本项目采用 [MIT + No Capture License (`MITNC-1.1`)](LICENSE)（`SPDX-License-Identifier: LicenseRef-MITNC-1.1`，Source-Available / 非 OSI 标准开源协议）。

- **普通个人、研究与商业项目**：可按类 MIT 方式免费使用、修改、分发与商用（`NC` 指 *No Capture*，非 Creative Commons 非商用限制）。
- **权利保留**：依据完整 [LICENSE](LICENSE) 文本（含欧盟 TDM 权利保留 EU 2019/790 Art. 4(3)），对触发排除条件的特定 AI 实体不授予使用与数据挖掘权限。
