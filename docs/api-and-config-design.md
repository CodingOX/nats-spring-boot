# NATS Spring Boot 对外 API 与配置设计草案

2026-12-31 · 草案阶段（待评审后进入实现）。背景与原则见[设计讨论纪要](./design-discussion.md)，术语见[项目词汇表](../GLOSSARY.md)。

本文只聚焦**使用者直接接触的表面积**：Template、注解、方法签名、配置项、异常契约、生命周期和极简扩展点。坚持「默认完善、接口克制、复用 NATS 原生机制」，不提前规划内部模块拆分。

---

## 一、核心原则与对外入口总览

| 使用场景 | 推荐入口 | 底层复用的原生类型 |
| --- | --- | --- |
| Core 发布 / 请求响应 | `NatsTemplate` | `Headers` |
| Core 订阅 / 响应请求 | `@NatsListener` / `@NatsResponder` | `Message`、`Headers` |
| JetStream 持久化发布 | `JetStreamTemplate` | `PublishAck`、`Headers` |
| JetStream 持久消费 | `@JetStreamListener` | `Message`、`Headers`、`NatsJetStreamMetaData` |
| 进阶操作（KV、ObjectStore、自定义管理） | 直接注入 `Connection` / `JetStream` / `JetStreamManagement` | 全部 `jnats` 原生 API |

> 注：下文代码中的包名与类名均为草案命名，待确认 Maven 坐标与根包前缀后定稿。

---

## 二、Core NATS API

### 2.1 `NatsTemplate`

聚焦高频同步/异步发布与请求响应，避免排列组合式重载；复用 `io.nats.client.impl.Headers` 和 `org.springframework.core.ParameterizedTypeReference`（来自 `spring-core`，不引入 `spring-web` 也不泄露 Jackson 泛型类型）。

```java
public interface NatsTemplate {

    // --- 发布（payload 为 null 时发送空字节数组） ---
    void publish(String subject, @Nullable Object payload);
    void publish(String subject, @Nullable Object payload, Headers headers);

    // --- 同步请求响应 ---
    <T> T request(String subject, @Nullable Object payload, Class<T> responseType);
    <T> T request(String subject, @Nullable Object payload, Class<T> responseType, Duration timeout);
    <T> T request(String subject, @Nullable Object payload, Class<T> responseType, RequestOptions options);

    <T> T request(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType);
    <T> T request(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType, RequestOptions options);

    // --- 异步请求响应 ---
    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, Class<T> responseType);
    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, Class<T> responseType, RequestOptions options);
    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType, RequestOptions options);
}
```

`RequestOptions` 仅承载单次调用覆盖项：

```java
public record RequestOptions(
    @Nullable Duration timeout,
    @Nullable Headers headers
) {
    public static Builder builder() { ... }
}
```

- 未指定 `timeout` 时使用全局 `nats.core.request-timeout`（默认 `5s`）。
- 请求超时**不默认重试**，防止有副作用的远端操作被重复触发。
- 需要完全操控原始 `Message` 时，直接注入 `Connection` 调用 `connection.request(...)`。

### 2.2 `@NatsListener`

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface NatsListener {

    @AliasFor("subject")
    String value() default "";

    @AliasFor("value")
    String subject() default "";

    /** 为空表示普通订阅（全实例广播）；非空表示加入指定 Queue Group 负载均衡 */
    String queueGroup() default "";

    /** 单实例内并发上限，为空时采用全局默认；支持 ${...} 占位符 */
    String concurrency() default "";

    /** 逻辑标识，仅用于日志、指标与管理，不影响 NATS 协议语义 */
    String id() default "";

    /** 是否随容器自动启动，默认 true；支持 ${...} 占位符 */
    String autoStartup() default "";
}
```

- `subject` 必填（支持 `*`、`>` 通配符与 `${...}` 占位符）；为空时启动失败。
- 仅允许 `void` 或 `CompletableFuture<Void>` 返回值；若声明了非空返回值，启动时 Fail-Fast 拒绝，引导改用 `@NatsResponder`。

### 2.3 `@NatsResponder`

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface NatsResponder {

    String NO_QUEUE_GROUP = "__NONE__";

    @AliasFor("subject")
    String value() default "";

    @AliasFor("value")
    String subject() default "";

    /**
     * 队列组名称。
     * 为空时默认使用 nats.core.default-responder-queue-group（默认绑定 spring.application.name），
     * 避免同服务多实例部署时一个请求被多个实例同时执行。
     * 显式设为 NO_QUEUE_GROUP 时关闭 Queue Group。
     */
    String queueGroup() default "";

    String concurrency() default "";
    String id() default "";
    String autoStartup() default "";
}
```

- **为什么默认开启 Queue Group**：Request-Reply 服务多实例扩缩容时，若不设 Queue Group，同服务 N 个实例会同时收到并执行同一请求，极易引发重复扣减或资源浪费。若既未配置 `spring.application.name` 也未显式指定 `queueGroup`，启动时提示明确错误要求配置。
- **空 `replyTo` 处理**：若收到没有 `replyTo` 的普通发布消息，记录 `WARN` 日志并跳过（不抛未捕获异常）。
- **返回值**：支持 `T`、`void`（存在 `replyTo` 时回复空消息体表示成功确认）、`CompletableFuture<T>`；不支持响应式流或裸 `Future`，启动时拒绝。

---

## 三、JetStream API

### 3.1 `JetStreamTemplate`

直接返回 `io.nats.client.api.PublishAck`，将 `messageId`（`Nats-Msg-Id`）作为一等公民快捷参数暴露。

```java
public interface JetStreamTemplate {

    // --- 同步发布 ---
    PublishAck publish(String subject, @Nullable Object payload);
    PublishAck publish(String subject, @Nullable Object payload, String messageId);
    PublishAck publish(String subject, @Nullable Object payload, JetStreamPublishOptions options);

    // --- 异步发布 ---
    CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload);
    CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload, String messageId);
    CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload, JetStreamPublishOptions options);
}
```

`JetStreamPublishOptions` 直接映射到 `jnats` 原生 `PublishOptions` 能力，不削弱乐观并发与防重语义：

```java
public record JetStreamPublishOptions(
    @Nullable String messageId,                  // 映射 Nats-Msg-Id
    @Nullable Headers headers,                   // 附加自定义 Headers
    @Nullable String expectedStream,             // 校验目标 Stream
    @Nullable String expectedLastMsgId,          // 乐观锁：期望上一条消息 ID
    @Nullable Long expectedLastSequence,         // 乐观锁：期望 Stream 最新序号
    @Nullable Long expectedLastSubjectSequence,  // 乐观锁：期望该 Subject 最新序号
    @Nullable Duration streamTimeout             // 单次等待 PubAck 超时
) {
    public static Builder builder() { ... }
}
```

### 3.2 `@JetStreamListener`

注解属性保持极简；**用空字符串 `""` 和 `StartPolicy.DEFAULT` 作为哨兵值**，在启动期精确区分「业务显式声明」与「Starter 全局默认值」，避免触发无意义的配置漂移告警。

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface JetStreamListener {

    @AliasFor("subject")
    String value() default "";

    @AliasFor("value")
    String subject() default "";

    /** 目标 Stream；为空时按「全局静态映射 → 服务端自动反查」解析 */
    String stream() default "";

    /** 持久消费者名称；为空时按确定性算法推导（关键业务建议显式声明） */
    String durable() default "";

    /** 确认模式：AUTO（默认）或 MANUAL */
    AckMode ackMode() default AckMode.AUTO;

    /** 首次创建 Consumer 时的消费起点；对已存在 Consumer 不生效 */
    StartPolicy startPolicy() default StartPolicy.DEFAULT;

    /** 单实例内并发上限；为空时取全局默认；支持 ${...} 占位符 */
    String concurrency() default "";

    /** 单实例有界预取数；为空时默认与 concurrency 保持一致；支持 ${...} 占位符 */
    String prefetch() default "";

    /** 显式声明 AckWait（如 "30s"）；为空时使用全局默认且不触发已有 Consumer 漂移告警 */
    String ackWait() default "";

    /** 显式声明最大总投递次数（含首次）；为空时使用全局默认且不触发已有 Consumer 漂移告警 */
    String maxDeliver() default "";

    String id() default "";
    String autoStartup() default "";
}

public enum AckMode { AUTO, MANUAL }
public enum StartPolicy { DEFAULT, ALL, NEW }
```

> 诸如 `inactiveThreshold`、`maxAckPending`、`backOff` 阶梯数组等低频高级 Consumer 参数不塞进注解，通过 `JetStreamConsumerCustomizer` 扩展点或运维预建 Consumer 控制。

### 3.3 手动确认接口 `JetStreamAcknowledgment`

仅在 `ackMode = AckMode.MANUAL` 时可注入方法参数，提供清晰的有限操作集合：

```java
public interface JetStreamAcknowledgment {
    void ack();
    void nak();
    void nakWithDelay(Duration delay);
    void term();
    void inProgress();
}
```

---

## 四、监听器方法参数注入与签名校验

`@NatsListener`、`@NatsResponder`、`@JetStreamListener` 共用统一的参数解析器，所有非法签名均在 **Spring 启动期 Fail-Fast 拒绝**。

### 4.1 支持的参数类型（顺序任意）

| 参数声明 | 适用注解 | 解析规则 |
| --- | --- | --- |
| `byte[]` | 全部 | 原始载荷，不经过 JSON 编解码 |
| `String` | 全部 | 按 UTF-8 解码，不经过 JSON 编解码 |
| 任意对象 / Record / 泛型（如 `OrderCreated`、`List<Item>`） | 全部 | 通过 `NatsMessageCodec` 按完整泛型类型反序列化 |
| `io.nats.client.Message` | 全部 | 原生消息对象；**注入 `Message` 不隐式改变 `AckMode`** |
| `io.nats.client.impl.Headers` | 全部 | 消息头；消息无 Header 时注入空 `Headers` 实例（非 null） |
| `@NatsSubject String subject` | 全部 | 当前消息实际命中的具体 Subject（通配符订阅高频需求） |
| `@NatsHeader("X-Trace-Id") String val` | 全部 | 读取单个 Header（支持 `required = false`、`defaultValue`） |
| `io.nats.client.impl.NatsJetStreamMetaData` | 仅 `@JetStreamListener` | JetStream 元数据（序号、投递次数、堆积量、时间戳） |
| `JetStreamAcknowledgment` | 仅 `@JetStreamListener(ackMode = MANUAL)` | 手动确认句柄 |

辅助参数注解（极简）：

```java
@Target(ElementType.PARAMETER)
@Retention(RetentionPolicy.RUNTIME)
public @interface NatsSubject {}

@Target(ElementType.PARAMETER)
@Retention(RetentionPolicy.RUNTIME)
public @interface NatsHeader {
    @AliasFor("name")
    String value() default "";
    @AliasFor("value")
    String name() default "";
    boolean required() default true;
    String defaultValue() default "";
}
```

### 4.2 启动期 Fail-Fast 规则

以下情况直接抛出 `NatsConfigurationException` 阻止应用启动：

1. 方法参数中出现超过 1 个无法归类为元数据/逃生舱的载荷参数。
2. 在 `@NatsListener` / `@NatsResponder` 中声明 `NatsJetStreamMetaData` 或 `JetStreamAcknowledgment`。
3. 在 `@JetStreamListener(ackMode = AUTO)` 中声明 `JetStreamAcknowledgment`（杜绝自动与手动双重确认冲突）。
4. 在 `@JetStreamListener(ackMode = MANUAL)` 中返回非 `void` 类型（手动模式下返回异步 `CompletableFuture` 易造成确认权归属模糊）。
5. 声明了不支持的返回类型（如 `@NatsListener` 返回对象、或任一注解返回 `Flux` / 裸 `Future`）。
6. 同一 `ApplicationContext` 中有两个 `@JetStreamListener` 解析到相同的 `(stream, durable)`。

---

## 五、确定性解析与资源校验规范

### 5.1 Durable 推导算法（发布后锁定兼容）

当 `@JetStreamListener` 未显式指定 `durable` 时：

1. 读取 `rawAppName = spring.application.name`（支持通过 `nats.jetstream.durable-prefix` 覆盖）与占位符解析后的 `rawSubject`。
2. 若 `rawAppName` 为空，直接启动失败，提示配置 `spring.application.name` 或显式指定 `durable`。
3. 计算确定性短摘要：`shortHash = hex(SHA-256(UTF8(rawAppName + "\0" + rawSubject)))[0..8]`（8 位小写十六进制；`\0` 分隔消除拼接歧义）。
4. 构造可读片段（仅保留 `[A-Za-z0-9_-]`，符合 NATS Durable 字符约束）：
   - `appPart`：非法字符替换为 `-`，合并连续 `-`，去除首尾 `-`，最长 32 字符。
   - `subjectPart`：`.` → `-`、`*` → `any`、`>` → `all`，其余非法字符替换为 `-`，合并连续 `-`，去除首尾 `-`，最长 48 字符。
5. 拼接结果：`{appPart}--{subjectPart}--{shortHash}`。

示例：
- `inventory-service` + `order.created` → `inventory-service--order-created--a8f31c92`
- `inventory-service` + `order-created` → `inventory-service--order-created--b721d4ef`
- `inventory-service` + `order.*` → `inventory-service--order-any--3c91e04a`

> 提醒：`spring.application.name` 改名会导致推导结果变化；订单、支付等核心业务仍建议显式声明 `durable`。

### 5.2 Stream 三级解析优先级

1. **注解显式声明 `stream`**：直接使用，跳过映射与反查。
2. **全局静态映射（`nats.jetstream.streams`）**：用 NATS 原生 Subject 通配符语义（`*` / `>`）匹配；命中唯一 Stream 即采用，命中多个时直接启动失败报错（不继续反查猜测）。
3. **JetStream 服务端自动反查**：调用 `JetStreamManagement.getStreamNames(subject)`；唯一命中则采用，0 个匹配、多个匹配或权限不足（No Responders / Authorization Violation）时启动失败，并在异常中明确提示「可通过显式指定 `stream` 或配置 `nats.jetstream.streams` 解决」。

### 5.3 Stream 与 Consumer 配置漂移分级

| 资源 / 差异类别 | 默认策略 | 严格模式（`strict-validation=true`） |
| --- | --- | --- |
| Stream 不存在 | `BIND_ONLY` 启动失败（仅 `CREATE_IF_ABSENT` 时按最小配置创建） | 启动失败 |
| 已存在 Stream 配置不同 | 不修改，静默绑定（按 Subject 校验是否覆盖监听主题） | 启动失败 |
| Consumer 不存在 | `CREATE_IF_ABSENT` 按注解 + 全局默认创建（`BIND_ONLY` 启动失败） | 按 provisioning 策略 |
| 已有 Consumer：**语义不兼容**（Filter Subject、Pull/Push、ACK Policy） | **直接启动失败** | **直接启动失败** |
| 已有 Consumer：**显式运行参数差异**（注解显式声明的 `ackWait` / `maxDeliver` 等与服务端不符） | 打印 `WARN` 并以服务端配置为准 | **启动失败** |
| 已有 Consumer：**Starter 默认值与服务端不符** | 不告警，直接使用服务端配置 | 不告警 |
| 已有 Consumer：**`StartPolicy` 差异** | 仅 `INFO`/`WARN` 提示首次策略不同，绝不重置进度 | 仅提示，不失败 |

---

## 六、`nats.*` 配置项设计

### 6.1 最简起步（零样板）

```yaml
nats:
  servers: nats://localhost:4222
```

### 6.2 完整配置参考（克制版）

```yaml
nats:
  enabled: true
  servers:
    - nats://localhost:4222
  connection-name: ${spring.application.name:nats-spring-app}
  connection-timeout: 5s
  reconnect-wait: 2s
  max-reconnects: -1                         # -1 表示无限重连（沿用 jnats 默认）

  auth:                                      # 认证方式互斥，混配多个时启动失败
    username: ""
    password: ""
    token: ""
    credentials-file: ""                     # 支持 file: / classpath:
    nkey-seed: ""

  tls:
    enabled: false
    trust-store: ""
    trust-store-password: ""
    key-store: ""
    key-store-password: ""
    insecure: false                          # 仅限本地测试，开启时启动打印 WARN

  shutdown:
    listener-stop-timeout: 30s               # 等待在途业务任务完成的上限
    drain-timeout: 10s                       # 仅对 Starter 自建连接执行 drain 的超时

  core:
    request-timeout: 5s                      # NatsTemplate.request 默认超时
    default-concurrency: 1
    default-responder-queue-group: ${spring.application.name:}
    error-header-prefix: "X-Error-"          # 禁止配置为 "Nats-"（启动校验拒绝）
    include-error-message: false             # 未知异常默认不回传 message，防泄露敏感信息

  jetstream:
    enabled: true                            # 按需延迟触发，纯 Core 应用无 JetStream 也能启动
    domain: ""                               # 可选 JetStream Domain
    prefix: ""                               # 可选 API Prefix
    publish-timeout: 5s
    durable-prefix: ${spring.application.name:}
    strict-validation: false
    stream-provisioning: bind_only           # bind_only（默认） | create_if_absent（仅推荐 DEV）
    consumer-provisioning: create_if_absent  # create_if_absent（默认） | bind_only

    streams:                                 # 全局静态映射（兼容最小权限，也可供 DEV 自动建流复用）
      - name: ORDERS
        subjects:
          - order.>
      - name: PAYMENTS
        subjects:
          - payment.>

    consumer:                                # 全局默认值（新建 Consumer & 本地流控）
      concurrency: 1
      prefetch: 0                            # <=0 表示自动跟随 concurrency（避免单并发预取堆积超时）
      ack-wait: 30s
      max-deliver: 5                         # 总投递次数（含首次）
      start-policy: all                      # all（默认） | new
      auto-in-progress:
        enabled: true
        max-duration: 5m                     # 自动续期总时长上限（间隔 = 服务端有效 ackWait / 3）
      retry:
        initial-delay: 1s
        multiplier: 2.0
        max-delay: 30s
```

### 6.3 关于 `prefetch` 默认跟随 `concurrency` 的说明

若 `concurrency = 1` 而本地预取固定为 10，当单条业务处理耗时 5 秒时，第 10 条消息在本地队列干等 45 秒就会超过 `ackWait = 30s` 触发误重投，同时在多实例扩缩容时也会造成「单个实例囤货、新扩容实例空闲」的负载倾斜。

因此默认令 `prefetch = concurrency`（当配置 `prefetch <= 0` 时），确保本地不无谓囤积消息；高吞吐、低耗时场景允许按需调大 `prefetch`。

---

## 七、异常体系与失败处理契约

### 7.1 统一异常层级（非受检）

```text
NatsException (abstract RuntimeException)
├── NatsConnectionException           # 连接不可用、认证失败、断连
├── NatsSerializationException        # 编解码失败（JetStream 下默认不可重试）
├── NatsConfigurationException        # 启动期配置错误、签名非法、Stream/Durable 冲突、严格漂移失败
├── NatsNonRetryableException         # 业务可主动抛出，指示 JetStream 立即 term() 不再重试
├── NatsRequestException              # Request-Reply 调用失败基类
│   ├── NatsRequestTimeoutException   # 请求超时（不代表远端未执行）
│   ├── NatsNoRespondersException     # 无在线 Responder（对应服务端 503 状态）
│   └── NatsRemoteException           # 远端明确返回错误（含 errorCode、errorMessage、headers）
└── JetStreamException                # JetStream API 或操作异常
```

### 7.2 Request-Reply 错误回包协议

- **保留命名空间校验**：禁止使用 `Nats-` 前缀；若用户把 `nats.core.error-header-prefix` 配为 `Nats-`（大小写不敏感），启动时直接报错。
- **默认 Header**：
  - `X-Error-Code`：错误码（如 `ORDER_NOT_FOUND`、`INTERNAL_ERROR`）。
  - `X-Error-Message`：安全可读描述（UTF-8）；未知异常默认固定返回 `"Internal error"`，除非开启 `include-error-message` 或由 `ResponderErrorHandler` 明确放行。
- **请求侧识别**：收到回包后优先检查 `X-Error-Code`；若存在则直接抛出 `NatsRemoteException`，不尝试将错误体反序列化为目标返回类型。

### 7.3 JetStream 本地失败处理与服务端 Advisory 衔接

在 `AUTO` 模式下，当业务或反序列化抛出异常时，交由 `JetStreamFailureHandler` 决策（返回 `FailureAction`：`NAK_WITH_DELAY(Duration)` / `NAK` / `TERM`）：

| 异常场景 | 默认动作 | 触发的 JetStream 服务端行为 |
| --- | --- | --- |
| `NatsSerializationException` 或 `NatsNonRetryableException` | `TERM` + 结构化错误日志 + Metrics | 立即终止投递，服务端发出 `MSG_TERMINATED` Advisory |
| 其他异常且 `deliveredCount < maxDeliver` | `NAK_WITH_DELAY(退避延迟)` + `WARN` 日志 + Metrics | 延迟后重新投递 |
| 其他异常且 `deliveredCount >= maxDeliver` | `NAK` + 结构化最终失败日志 + Metrics | 服务端按 `MaxDeliver` 结算不再重投，发出 `MAX_DELIVERIES` Advisory |

> 边界说明：若最后一次投递发生 JVM 崩溃，客户端无机会执行本地回调，服务端在 `AckWait` 到期后仍会发出 `MAX_DELIVERIES` Advisory。需要可靠死信告警或转存时，应基于服务端 Advisory 单独建设。

---

## 八、消费执行、续期与优雅停机生命周期

### 8.1 线程隔离与虚拟线程

- `jnats` 的回调分发线程绝不直接执行用户业务逻辑。
- 每个监听器容器将消息提交到隔离的业务执行器（JDK 21 下默认使用虚拟线程执行器，允许用户自定义替换），并通过 `Semaphore(concurrency)` 严格限制本实例在途任务数。

### 8.2 自动续期（`inProgress()`）

- 仅在 `ackMode = AUTO` 且 `auto-in-progress.enabled = true` 时启用。
- 续期间隔优先按**服务端 Consumer 实际生效的 `ackWait / 3`** 计算（下限 `1s`），避免本地默认值与服务端实际值不一致导致续期滞后。
- 累计续期达到 `max-duration`（默认 `5m`）后自动停止续期并打印 `WARN`，防止僵死任务永久占住消息。

### 8.3 优雅停机顺序（基于 Spring `SmartLifecycle`）

1. **前置停止阶段**：监听容器设置较晚启动、较早关闭的 lifecycle phase，确保在数据源与其他业务 Bean 销毁前先停消费。
2. **截断新流入**：
   - Core 监听器与 Responder 停止接收新消息（退订/排空订阅）。
   - JetStream 监听器停止 Pull 循环；本地预取队列中**尚未开始执行**的消息立即主动 `nak()`，让同组其他存活实例立即接管，无需干等 `AckWait`。
3. **等待在途任务**：等待当前正在执行的任务完成（含异步 `CompletableFuture`），最长等待 `listener-stop-timeout`（默认 `30s`）；期间正常完成的任务照常 `ack()` 或发送 Responder 回包。
4. **超时保护**：超时仍未结束的任务取消续期、中断执行，**严禁执行 `ack()`**，并打印含未完成任务数的 `WARN` 日志。
5. **按所有权关闭连接**：
   - 若 `Connection` 由 Starter 自动创建：执行 `connection.drain(drainTimeout)`，失败或超时兜底 `connection.close()`。
   - 若 `Connection` 为外部提供 Bean：不执行 `drain()`/`close()`。

---

## 九、极简扩展点清单（共 5 个）

坚持最小公开接口面，所有扩展点均为普通 Spring Bean（或函数式接口），默认开箱即用：

| 扩展点接口 | 作用 | 默认实现 |
| --- | --- | --- |
| `NatsMessageCodec` | 对象与 `byte[]` 互转（支持 `ResolvableType` 泛型） | 复用应用 `ObjectMapper` 的 JSON 编解码器（`byte[]`/`String` 直通） |
| `ResponderErrorHandler` | 将 `@NatsResponder` 异常转为自定义错误头与错误体 | 映射为 `X-Error-Code` / `X-Error-Message`，隐藏未知异常细节 |
| `JetStreamFailureHandler` | 决定 `AUTO` 模式下本地异常走 `NAK_WITH_DELAY` / `NAK` / `TERM` | 指数退避 + 不可重试异常 `TERM` + 结构化日志与 Metrics |
| `NatsConnectionOptionsCustomizer` | 自定义底层 `io.nats.client.Options.Builder` | 无（透出全部原生连接参数） |
| `JetStreamConsumerCustomizer` | 按 `(listenerId, stream, durable)` 自定义 `ConsumerConfiguration.Builder` | 无（透出原生 Consumer 高级配置） |

---

## 十、编码前最终确认项（3 项）

本草案评审通过后，只需拍板以下 3 项即可初始化 Maven 项目并进入阶段一实现：

1. **工程坐标与基线**：目标 Spring Boot 版本（如 `3.4.x` / `3.5.x`）、Maven `groupId` / `artifactId` 与 Java 根包名。
2. **`@NatsResponder` 默认 Queue Group**：是否确认默认绑定 `spring.application.name`（避免多实例重复执行同一请求），并提供 `NO_QUEUE_GROUP` 显式关闭？
3. **JetStream `prefetch` 默认联动策略**：是否确认默认 `prefetch = concurrency`（单并发下默认不囤积多条未执行消息，避免排队超时与负载不均）？
