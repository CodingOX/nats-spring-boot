# NATS Spring Boot 对外 API 与配置设计草案（v2 收口版）

2026-12-31 · v2 定稿版（对外 API 与工程基线已冻结，进入分阶段实现）。背景与原则见[设计讨论纪要](./design-discussion.md)，术语见[项目词汇表](../GLOSSARY.md)。

本文只聚焦**使用者直接接触的表面积与消费可靠性契约**：Template、注解、确认权矩阵、异步生命周期、重投边界、过载与停机、配置项和扩展点契约。坚持「默认完善、接口克制、复用 NATS 原生机制」。

---

## 一、核心原则与对外入口总览

| 使用场景 | 推荐入口 | 底层复用的原生类型 |
| --- | --- | --- |
| Core 发布 / 请求响应 | `NatsTemplate` | `Headers` |
| Core 订阅 / 响应请求 | `@NatsListener` / `@NatsResponder` | `Message`、`Headers` |
| JetStream 持久化发布 | `JetStreamTemplate` | `PublishAck`、`PublishOptions`、`Headers` |
| JetStream 持久消费 | `@JetStreamListener` | `Message`、`Headers`、`NatsJetStreamMetaData` |
| 进阶操作（KV、ObjectStore、自定义管理） | 直接注入 `Connection` / `JetStream` / `JetStreamManagement` | 全部 `jnats` 原生 API |

> 注：下文包名与类名均为草案命名，待确认 Maven 坐标与根包前缀后定稿。

---

## 二、Core NATS API

### 2.1 `NatsTemplate`

保持同步与异步、单类型与泛型 **2 × 2 完全对称**，复用 `io.nats.client.impl.Headers` 和 `org.springframework.core.ParameterizedTypeReference`（来自 `spring-core`，不引入 `spring-web` 也不泄露 Jackson 泛型类型）。

```java
public interface NatsTemplate {

    // --- 发布（payload 为 null 时发送空字节数组） ---
    void publish(String subject, @Nullable Object payload);
    void publish(String subject, @Nullable Object payload, Headers headers);

    // --- 同步请求响应（Class / ParameterizedTypeReference 完全对称） ---
    <T> T request(String subject, @Nullable Object payload, Class<T> responseType);
    <T> T request(String subject, @Nullable Object payload, Class<T> responseType, RequestOptions options);
    <T> T request(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType);
    <T> T request(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType, RequestOptions options);

    // --- 异步请求响应（与同步方法完全对称） ---
    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, Class<T> responseType);
    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, Class<T> responseType, RequestOptions options);
    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType);
    <T> CompletableFuture<T> requestAsync(String subject, @Nullable Object payload, ParameterizedTypeReference<T> responseType, RequestOptions options);
}
```

`RequestOptions` 提供常用快捷工厂方法，无需在 `NatsTemplate` 上堆叠不对称重载：

```java
public record RequestOptions(
    @Nullable Duration timeout,
    @Nullable Headers headers
) {
    public static RequestOptions ofTimeout(Duration timeout) { ... }
    public static RequestOptions ofHeaders(Headers headers) { ... }
    public static Builder builder() { ... }
}
```

- 未指定 `timeout` 时使用全局 `nats.core.request-timeout`（默认 `5s`）。
- 请求超时**不默认重试**，避免重复触发有副作用的远端操作。
- **空响应体与错误响应解析顺序**：

| 响应情况 | 期望行为 |
| --- | --- |
| 携带 `X-Error-Code` 响应头 | **最高优先级**，直接抛出 `NatsRemoteException`（不反序列化响应体） |
| `responseType == Void.class` 且响应体为空 | 成功，返回 `null` |
| `responseType == byte[].class` 且响应体为空 | 返回空数组 `byte[0]` |
| `responseType == String.class` 且响应体为空 | 返回空字符串 `""` |
| 普通 DTO / 泛型类型且响应体为空 | 抛出 `NatsSerializationException` |

- 需要直接操作原始响应 `Message` 时，注入 `Connection` 调用原生 `connection.request(...)`。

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
- 仅允许 `void` 或 `CompletableFuture<Void>` 返回值；声明其他返回值时启动期 Fail-Fast 拒绝，引导改用 `@NatsResponder`。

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
     * 队列组名称（已确认默认策略）。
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

- 若既未配置 `spring.application.name`（及 `default-responder-queue-group`），也未显式指定 `queueGroup`（含 `NO_QUEUE_GROUP`），启动时明确报错提示配置。
- 若收到不含 `replyTo` 的普通发布消息，记录 `WARN` 日志并跳过。
- 返回值支持 `void`（存在 `replyTo` 时回复空消息体表示完成）、任意对象 `T`、`CompletableFuture<T>`；不支持其他返回类型。

---

## 三、JetStream API

### 3.1 `JetStreamTemplate`

直接复用 `io.nats.client.api.PublishAck`、`io.nats.client.impl.Headers` 和原生 `io.nats.client.PublishOptions`，不再维护一份逐字段复制的包装对象，同时将 `messageId`（`Nats-Msg-Id`）作为高频快捷重载暴露。

```java
public interface JetStreamTemplate {

    // --- 同步发布 ---
    PublishAck publish(String subject, @Nullable Object payload);
    PublishAck publish(String subject, @Nullable Object payload, String messageId);
    PublishAck publish(String subject, @Nullable Object payload,
                       @Nullable Headers headers, @Nullable PublishOptions options);

    // --- 异步发布（与同步方法完全对称） ---
    CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload);
    CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload, String messageId);
    CompletableFuture<PublishAck> publishAsync(String subject, @Nullable Object payload,
                                               @Nullable Headers headers, @Nullable PublishOptions options);
}
```

- **超时归属契约**：`publish(subject, payload)`、`publish(subject, payload, messageId)` 及 `options == null`（及其 Async 对称方法）自动应用全局 `nats.jetstream.publish-timeout`（默认 `5s`）；当调用方显式传入原生 `PublishOptions` 时，Starter 完全尊重该 `PublishOptions`（包括 `PublishOptions.builder().build()` 自带的 jnats 原生默认 `2s` `streamTimeout`），不做猜测覆盖。
- 若 `headers` 中已携带 `Nats-Msg-Id` 且 `PublishOptions` 也设置了 `messageId`，由 Starter 明确校验冲突并抛出 `IllegalArgumentException`，避免静默覆盖。

### 3.2 `@JetStreamListener`

注解属性保持极简；用空字符串 `""` 和 `StartPolicy.DEFAULT` 作为哨兵值，在启动期精确区分「业务显式声明」与「Starter 全局默认值」。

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

    /**
     * 本实例未完成消息持有总量上限（执行中 + 已拉取待执行 + 在途 Pull 额度）。
     * 为空时默认等于 concurrency；显式声明时必须 >= concurrency。
     */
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

> 低频高级 Consumer 参数（如 `inactiveThreshold`、`maxAckPending`、`backOff` 阶梯数组等）不塞进注解，通过 `JetStreamConsumerCustomizer` 扩展点（仅新建时生效）或运维预建 Consumer 管理。

### 3.3 手动确认接口 `JetStreamAcknowledgment`

仅在 `ackMode = AckMode.MANUAL` 时可注入方法参数，强制**单次终态语义**（`ack` / `nak` / `nakWithDelay` / `term` 任一成功后进入终态，后续重复调用任一确认或续期方法抛出 `IllegalStateException`）：

```java
public interface JetStreamAcknowledgment {
    void ack();
    void nak();
    void nakWithDelay(Duration delay);
    void term();
    void inProgress();
    boolean isAcknowledged(); // 是否已执行过终态操作（ack / nak / term）
}
```

---

## 四、方法签名、确认权矩阵与启动期校验

### 4.1 支持的参数类型（顺序任意）

| 参数声明 | 适用注解 | 解析规则 |
| --- | --- | --- |
| `byte[]` | 全部 | 原始载荷，不经过 JSON 编解码 |
| `String` | 全部 | 按 UTF-8 解码，不经过 JSON 编解码 |
| 任意对象 / Record / 泛型（如 `OrderCreated`、`List<Item>`） | 全部 | 通过 `NatsMessageCodec` 按完整泛型类型反序列化 |
| `io.nats.client.Message` | 全部 | 原生消息逃生舱；**注入 `Message` 不隐式改变 `AckMode`** |
| `io.nats.client.impl.Headers` | 全部 | 消息头；无 Header 时注入空 `Headers` 实例（非 null） |
| `@NatsSubject String subject` | 全部 | 当前消息实际命中的具体 Subject |
| `@NatsHeader("X-Trace-Id") String val` | 全部 | 读取单个 Header（支持 `required = false`、`defaultValue`） |
| `io.nats.client.impl.NatsJetStreamMetaData` | 仅 `@JetStreamListener` | JetStream 元数据（序号、投递次数、堆积量、时间戳） |
| `JetStreamAcknowledgment` | 仅 `@JetStreamListener(ackMode = MANUAL)` | 托管手动确认句柄 |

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

### 4.2 允许的返回类型矩阵

| 注解 / 模式 | 允许的返回类型 | 其他返回类型 |
| --- | --- | --- |
| `@NatsListener` | `void`、`CompletableFuture<Void>` | 启动失败 |
| `@NatsResponder` | `void`、任意对象 `T`、`CompletableFuture<T>` | 启动失败 |
| `@JetStreamListener(AUTO)` | `void`、`CompletableFuture<Void>` | 启动失败 |
| `@JetStreamListener(MANUAL)` | `void` | 启动失败 |

### 4.3 JetStream 确认权闭环矩阵

| 场景 | 明确行为 |
| --- | --- |
| `MANUAL` 未声明 `JetStreamAcknowledgment` 也未声明原生 `Message` | **启动失败**（业务无任何途径确认消息） |
| `MANUAL` 反序列化失败（尚未进入业务方法） | 由 Starter 按不可重试异常执行 `term()`，记录结构化错误日志与指标 |
| `MANUAL` 正常返回，但未通过 `JetStreamAcknowledgment` 执行终态操作 | 打印 `WARN` 日志，**绝不自动 ACK**（若仅注入原生 `Message`，Starter 无法观测其内部调用，由业务自负） |
| `MANUAL` 已调用 `JetStreamAcknowledgment` 终态操作后，方法再抛异常 | 记录业务异常日志，**绝不重复确认** |
| `MANUAL` 对 `JetStreamAcknowledgment` 重复调用终态操作（如 `ack()` 后再 `nak()` 或二次 `ack()`） | 抛出 `IllegalStateException` 暴露编码错误 |
| `AUTO` 模式下声明 `JetStreamAcknowledgment` | **启动失败** |
| `AUTO` 模式下注入原生 `Message` 并手动调用 `message.ack()`/`nak()`/`term()` | **明确为不受支持行为**：原生 `Message` 是底层逃生舱，绕过 Starter 直接操作将导致重复确认风险；需要手动确认必须显式声明 `ackMode = MANUAL` |

### 4.4 启动期 Fail-Fast 清单

以下配置或签名问题均在 Spring 启动阶段直接抛出 `NatsConfigurationException`：

1. 监听方法存在超过 1 个无法归类为元数据/逃生舱的载荷参数。
2. 在 Core 监听器中声明 `NatsJetStreamMetaData` 或 `JetStreamAcknowledgment`。
3. 违反 4.2 返回类型矩阵或 4.3 确认权矩阵（含 `MANUAL` 缺失确认参数、`AUTO` 注入 `JetStreamAcknowledgment`）。
4. 同一 `ApplicationContext` 内有两个 `@JetStreamListener` 解析到相同的 `(stream, durable)`。
5. 显式配置了 `prefetch > 0` 且 `prefetch < concurrency`（否则并发度无法跑满）。
6. 启用 `auto-in-progress` 时，服务端 Consumer 最小有效确认窗口低于安全可调度阈值（见 8.3）。
7. `nats.auth.*` 同时配置多种互斥认证方式。
8. `@NatsResponder` 既无应用名/默认队列组也未显式指定 `queueGroup`。

---

## 五、确定性解析与资源校验规范

### 5.1 Durable 推导算法与兼容测试向量（发布后锁定兼容）

当 `@JetStreamListener` 未显式指定 `durable` 时：

1. 读取 `rawAppName`（来自 `nats.jetstream.durable-prefix`，默认绑定 `spring.application.name`）与占位符解析后的 `rawSubject`。
2. 若 `rawAppName` 为空，直接启动失败，提示配置应用名或显式指定 `durable`。
3. 计算短摘要：`shortHash = hex(SHA-256(UTF-8(rawAppName + "\0" + rawSubject)))[0..8]`（8 位小写十六进制；`\0` 分隔消除拼接歧义）。
4. 构造可读片段（仅保留 `[A-Za-z0-9_-]`，符合 NATS Durable 命名约束）：
   - `appPart`：非法字符替换为 `-`，合并连续 `-`，去除首尾 `-`，最长 32 字符；**若清洗后为空，回退为 `"app"`**。
   - `subjectPart`：`.` → `-`、`*` → `any`、`>` → `all`，其余非法字符替换为 `-`，合并连续 `-`，去除首尾 `-`，最长 48 字符；**若清洗后为空，回退为 `"sub"`**。
5. 拼接结果：`{appPart}--{subjectPart}--{shortHash}`。

**兼容测试向量（SHA-256 实测值，后续作为单元测试固定断言）：**

| `rawAppName` | `rawSubject` | 期望 Durable 名称 |
| --- | --- | --- |
| `inventory-service` | `order.created` | `inventory-service--order-created--479f51dc` |
| `inventory-service` | `order-created` | `inventory-service--order-created--a789aa24` |
| `inventory-service` | `order.*` | `inventory-service--order-any--5e45e088` |

> 提醒：`spring.application.name` 变更会改变推导出的消费身份；订单、支付等核心业务仍建议显式指定 `durable`。

### 5.2 Stream 三级解析优先级

1. **注解显式声明 `stream`**：直接使用，跳过静态映射与服务端反查。
2. **全局静态映射（`nats.jetstream.streams`）**：按 NATS 原生 Subject 通配符语义（`*` / `>`）匹配；命中唯一 Stream 即采用，命中多个时直接启动失败（不继续猜测）。
3. **JetStream 服务端自动反查**：调用 `JetStreamManagement.getStreamNames(subject)`；唯一命中则采用，0 个匹配、多个匹配或权限不足时启动失败，并提示可通过显式声明 `stream` 或配置 `nats.jetstream.streams` 解决。

### 5.3 Stream 与 Consumer 配置漂移分级

| 资源 / 差异类别 | 默认策略 | 严格模式（`strict-validation=true`） |
| --- | --- | --- |
| Stream 不存在 | `BIND_ONLY` 启动失败（仅 `CREATE_IF_ABSENT` 按最小配置创建） | 启动失败 |
| 已存在 Stream 配置不同 | 不修改，校验 Subject 覆盖关系后绑定 | 启动失败 |
| Consumer 不存在 | `CREATE_IF_ABSENT` 创建（`BIND_ONLY` 启动失败） | 按 provisioning 策略 |
| 已有 Consumer：**语义不兼容**（Filter Subject、Pull/Push、ACK Policy） | **直接启动失败** | **直接启动失败** |
| 已有 Consumer：**显式运行参数差异**（注解显式声明的 `ackWait` / `maxDeliver` 等与服务端不符） | 打印 `WARN`，以服务端实际配置为准 | **启动失败** |
| 已有 Consumer：**Starter 默认值与服务端不符** | 不告警，直接使用服务端实际配置 | 不告警 |
| 已有 Consumer：**`StartPolicy` 差异** | 仅提示首次创建策略不同，绝不重置已有进度 | 仅提示，不失败 |

---

## 六、`nats.*` 配置项设计

### 6.1 最简起步

```yaml
nats:
  servers: nats://localhost:4222
```

### 6.2 完整配置参考

```yaml
nats:
  enabled: true
  servers:
    - nats://localhost:4222
  connection-name: ${spring.application.name:nats-spring-app}
  connection-timeout: 5s
  reconnect-wait: 2s
  max-reconnects: -1                         # -1 表示无限重连（Starter 默认策略，覆盖 jnats 默认的 60；仅作用于断线重连）

  auth:                                      # 互斥校验，混配多个时启动失败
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
    listener-stop-timeout: 30s               # 等待在途业务任务完成的宽限上限
    drain-timeout: 10s                       # 仅对 Starter 自建连接执行 drain 的超时

  core:
    request-timeout: 5s                      # NatsTemplate.request 默认超时
    default-concurrency: 1
    max-pending-tasks: 1024                  # 单 Core 监听器有界等待队列上限（防过载 OOM）
    default-responder-queue-group: ${spring.application.name:}
    include-error-message: false             # 未知异常默认不回传 message，防敏感信息泄露

  jetstream:
    enabled: true                            # 按需延迟触发，纯 Core 应用无 JetStream 也能启动
    domain: ""                               # 可选 JetStream Domain
    prefix: ""                               # 可选 API Prefix
    publish-timeout: 5s
    durable-prefix: ${spring.application.name:}
    strict-validation: false
    stream-provisioning: bind_only           # bind_only（默认） | create_if_absent（仅推荐 DEV）
    consumer-provisioning: create_if_absent  # create_if_absent（默认） | bind_only

    streams:                                 # 全局静态映射（兼容最小权限，也可供 DEV 建流复用）
      - name: ORDERS
        subjects:
          - order.>
      - name: PAYMENTS
        subjects:
          - payment.>

    consumer:                                # 全局默认值（新建 Consumer & 本地流控）
      concurrency: 1
      prefetch: 0                            # <=0 表示跟随 concurrency（本地未完成消息持有总量）
      ack-wait: 30s
      max-deliver: 5                         # 总投递次数（含首次）
      start-policy: all                      # all（默认） | new
      auto-in-progress:
        enabled: true
        max-duration: 5m                     # 自动续期总时长上限
      retry:
        initial-delay: 1s
        multiplier: 2.0
        max-delay: 30s
```

### 6.3 `prefetch` 计数口径（已确认）

`prefetch` 严格定义为**本实例本地持有未完成消息的总量上限**（默认 `prefetch = concurrency`）：

```text
本地已占用额度 = 执行中任务数 + 本地已拉取待执行消息数 + 已发出尚未返回的 Pull 请求额度
可继续拉取量   = max(0, prefetch - 本地已占用额度)
```

只有当「执行中任务释放许可」或「Pull 请求超时/部分返回释放未用额度」后，拉取循环才会按 `可继续拉取量` 补发新的 Pull 请求，从根源避免单并发囤积消息和并行 Pull 超发。

---

## 七、异常体系与失败处理契约

### 7.1 统一异常层级（非受检）

```text
NatsException (abstract RuntimeException)
├── NatsConnectionException           # 连接不可用、认证失败、断连
├── NatsSerializationException        # 编解码失败（JetStream 下默认不可重试）
├── NatsConfigurationException        # 启动期配置错误、签名非法、冲突、严格漂移失败
├── NatsNonRetryableException         # 业务主动抛出，指示 JetStream 立即 term() 不再重试
├── NatsRequestException              # Request-Reply 调用失败基类
│   ├── NatsRequestTimeoutException   # 请求超时（不代表远端未执行）
│   ├── NatsNoRespondersException     # 无在线 Responder（服务端 503 No Responders）
│   └── NatsRemoteException           # 远端返回错误（含 errorCode、errorMessage、headers）
└── JetStreamException                # JetStream API 或操作异常
```

### 7.2 Request-Reply 错误回包协议（首版固定）

为避免各服务独立修改错误协议导致跨服务互操作割裂，且遵循 NATS Header 仅允许可见 ASCII 字符的协议约束（直接写入 UTF-8 中文会触发 `jnats` 抛 `IllegalArgumentException`），首版采用**固定错误头 + UTF-8 错误体**协议（严禁使用 NATS 保留前缀 `Nats-`）：

- **Header `X-Error-Code`**：稳定错误码，严格限定可见 ASCII 非空白字符（内置系统码：`INTERNAL_ERROR`、`INVALID_REQUEST`、`SERVICE_UNAVAILABLE`）。
- **Header `Content-Type`**：默认 `text/plain; charset=utf-8`。
- **Response Body**：安全可读错误描述（UTF-8 文本，客户端按受限长度上限 4KB 读取，存在 `X-Error-Code` 时直接走错误解码，不进入正常 DTO 反序列化）；未显式映射的未知异常默认固定返回 `"Internal error"`，除非开启 `include-error-message` 或由 `ResponderErrorHandler` 显式放行，绝不回传堆栈、SQL 或内部路径。
- **二次异常兜底**：若 `ResponderErrorHandler` 执行失败或 `extraHeaders` 含非法字符导致回包构造异常，Starter 记录 `ERROR` 日志并强制降级回包纯 ASCII 的 `X-Error-Code: INTERNAL_ERROR` + Body `"Internal error"`，绝不让调用方干等超时。

### 7.3 JetStream 重投耗尽判定与服务端 Advisory 衔接

重投上限判定**必须以服务端 Consumer 实际生效的 `effectiveMaxDeliver` 为准**（绝不用 Starter 本地默认值替代），正确处理 NATS 原生默认值 `-1`（无限重投）：

```java
boolean exhausted = effectiveMaxDeliver > 0 && deliveredCount >= effectiveMaxDeliver;
```

| 服务端 `effectiveMaxDeliver` | 语义与默认行为 |
| --- | --- |
| `<= 0`（如 NATS 原生 `-1`） | 无限重投；`exhausted` 恒为 `false`，始终按有上限（`max-delay`）的退避执行 `NAK_WITH_DELAY` |
| `1` | 首次投递即最后一次；失败直接进入最终失败分支 |
| `N > 1`（如 `5`） | 前 `N - 1` 次执行指数退避 `NAK_WITH_DELAY`，第 `N` 次进入最终失败分支 |

`AUTO` 模式下，异常交由 `JetStreamFailureHandler` 决策（返回 `FailureAction`：`NAK_WITH_DELAY(Duration)` / `NAK` / `TERM`）：

| 异常场景 | 默认动作 | 触发的 JetStream 服务端行为 |
| --- | --- | --- |
| `NatsSerializationException` 或 `NatsNonRetryableException` | `TERM` + 结构化错误日志 + Metrics | 立即终止投递，服务端发出 `MSG_TERMINATED` Advisory |
| 其他异常且 `!exhausted` | `NAK_WITH_DELAY(退避延迟)` + `WARN` + Metrics | 延迟后重新投递 |
| 其他异常且 `exhausted` | `NAK` + 结构化最终失败日志 + Metrics | 服务端按 `MaxDeliver` 结算不再重投，发出 `MAX_DELIVERIES` Advisory |

> 边界说明：最后一次投递发生 JVM 崩溃时，本地回调无机会执行，服务端在确认窗口到期后仍会发出 `MAX_DELIVERIES` Advisory。可靠死信告警或转存应基于服务端 Advisory 单独设计。

---

## 八、并发执行、异步生命周期、续期与优雅停机

### 8.1 线程隔离与差异化过载策略

`jnats` 回调分发线程绝不执行业务代码；业务提交至隔离执行器（JDK 21 下默认虚拟线程执行器，可自定义替换）。**Core 与 JetStream 必须采用各自匹配的过载保护**：

| 入口类型 | 过载保护机制 |
| --- | --- |
| `@JetStreamListener` | 严格遵守 `prefetch` 持有总量，槽位满时停止发起 Pull 请求，消息安全留在服务端 Stream |
| `@NatsListener` | 单监听器独立有界等待队列（默认 `nats.core.max-pending-tasks = 1024`）+ `Semaphore(concurrency)`；队列满时不阻塞 `jnats` 分发线程，非阻塞丢弃并输出限流 `WARN` 日志与过载 Metrics |
| `@NatsResponder` | 同上使用有界等待队列；队列满时不静默丢弃让调用方干等超时，而是立即回包 `X-Error-Code: SERVICE_UNAVAILABLE` + Body `"Service overloaded"` 并记录过载 Metrics |

### 8.2 同步与异步（`CompletableFuture`）统一生命周期契约

**核心公理**：一次消费的生命周期，从获取并发/持有许可开始，到最终同步执行结束或异步 `CompletableFuture` 完成并落地最终确认（或确认资格被撤销）后结束，**而非 Java 方法返回时结束**。

1. **许可释放时机**：同步方法在返回并完成确认/回包后释放并发与持有额度；异步方法在 `CompletableFuture` 完成并完成确认/回包（或超时撤销资格）后才释放，**绝不在返回 Future 时提前释放**。
2. **异常解包**：异步异常完成时，自动解包 `CompletionException` / `ExecutionException`，将真实业务异常交由 `ResponderErrorHandler` 或 `JetStreamFailureHandler`。
3. **返回 `null` Future**：声明返回 `CompletableFuture` 的监听/响应方法若返回 `null`，视为非法返回并按业务异常处理，绝不挂起许可。
4. **原子确认资格守卫（防迟到 ACK）**：每条 JetStream `AUTO` 消息绑定独立的原子终态状态机（`ACTIVE → COMPLETED / REVOKED`）。当发生以下任一事件时状态置为 `REVOKED`：
   - 自动续期达到 `auto-in-progress.max-duration` 上限（尝试 `future.cancel(true)` 并打印 `ERROR`）；
   - 优雅停机达到 `listener-stop-timeout` 宽限上限（尝试 `future.cancel(true)` 并打印 `WARN`）。
   一旦进入 `REVOKED`，停止续期且**后续即便迟到的异步任务最终成功完成，也绝不再发送 `ack()`**（仅打印 `WARN` 提示出现停机/超时后迟到完成），避免将已重投的消息错误确认。

### 8.3 自动续期（`inProgress()`）精确窗口规则

- 仅在 `ackMode = AUTO` 且 `auto-in-progress.enabled = true` 时启用。
- **有效确认窗口计算**：按服务端 Consumer 实际配置计算，并考虑 `BackOff` 对 `AckWait` 的覆盖语义——若 Consumer 配置了 `BackOff` 列表，且当前投递次数 `deliveredCount`（1-based）命中 `BackOff` 对应槽位，以该 `BackOff` 时长作为本次投递的有效确认窗口，否则取服务端 `ackWait`（具体服务端版本细节将在真实 NATS 集成测试中核验）。
- **取消硬编码 `1s` 下限**：按 `interval = effectiveAckWindow / 3` 调度。
- **短窗口启动校验**：启动绑定 Consumer 时检查其最小有效确认窗口（`min(ackWait, min(backOff))`）：
  - `< 300ms`（续期间隔 `< 100ms`，受 JVM 调度与网络 RTT 影响无法可靠续期）：直接启动失败，提示关闭该消费者的 `auto-in-progress` 或调大 `ackWait`。
  - `300ms ~ 1s`：允许启动，但打印 `WARN` 提示短窗口下自动续期存在网络竞态风险。
- 累计续期达到 `max-duration`（默认 `5m`）后停止续期并撤销自动确认资格。

### 8.4 优雅停机顺序（基于 Spring `SmartLifecycle`）

1. **前置停止阶段**：监听容器设置较晚启动、较早关闭的 lifecycle phase，确保在数据源与核心业务 Bean 销毁前先停消费。
2. **截断新流入**：
   - Core 监听器与 Responder 退订/停止接收新消息。
   - JetStream 监听器立即停止发起新 Pull 请求。
3. **分类处置本地已预取但尚未开始执行的 JetStream 消息**（不承诺全部预取消息均可被其他实例接管）：
   - **仍有剩余投递机会**（`effectiveMaxDeliver <= 0 || deliveredCount < effectiveMaxDeliver`）：立即主动 `nak()`，让同组其他存活实例秒级接管。
   - **已是最后一次投递机会**（`effectiveMaxDeliver > 0 && deliveredCount >= effectiveMaxDeliver`）：**严禁主动 `nak()`**（避免一次业务未跑就耗尽最后投递次数），优先纳入本实例 `listener-stop-timeout` 宽限期内继续执行；若宽限期耗尽仍未能完成，则放弃执行（不 ACK、不主动 NAK），记录包含 `(stream, durable, streamSequence, deliveredCount)` 的结构化 `ERROR` 日志与指标，由服务端确认窗口超时后触发 Advisory 告警。
4. **等待在途任务**：阻塞等待所有执行中任务（含异步 `CompletableFuture` 与上述进入宽限期的最后投递消息）完成，最长等待 `listener-stop-timeout`（默认 `30s`）；期间正常完成的任务照常 `ack()` 或发送 Responder 回包。
5. **超时收尾**：宽限期耗尽仍未结束的任务，立即撤销其确认资格（`REVOKED`）、停止续期并中断/取消，**严禁将未完成任务 ACK**，输出含未完成任务数的 `WARN` 日志。
6. **按连接所有权关闭**：
   - 若 `Connection` 由 Starter 自动创建：执行 `connection.drain(drainTimeout)`，超时或失败时兜底 `connection.close()`。
   - 若 `Connection` 为外部提供的 Spring Bean：绝不执行 `drain()`/`close()`。

---

## 九、扩展点与执行契约

不预设扩展点数量上限，但保持首版极简；明确每个扩展点的 Bean 数量、执行时机、覆盖规则与异常兜底：

| 扩展点接口 | Bean 数量与覆盖规则 | 执行时机 | 自身抛出异常时的兜底行为 |
| --- | --- | --- | --- |
| `NatsMessageCodec` | 单例（`@ConditionalOnMissingBean` 替换默认实现） | 每次发布编码、请求/响应编解码、监听反序列化 | 包装为 `NatsSerializationException`（JetStream 消费侧触发 `TERM`） |
| `ResponderErrorHandler` | 单例（`@ConditionalOnMissingBean` 替换默认实现） | `@NatsResponder` 业务或反序列化失败需要构建错误回包时 | 记录 `ERROR` 日志，回退发送安全默认回包（`X-Error-Code: INTERNAL_ERROR` + UTF-8 Body `"Internal error"`） |
| `JetStreamFailureHandler` | 单例（`@ConditionalOnMissingBean` 替换默认实现） | `@JetStreamListener(AUTO)` 本地捕获异常时 | 记录 `ERROR` 日志，兜底按默认退避 `NAK_WITH_DELAY`（若已 `exhausted` 则普通 `NAK`） |
| `NatsConnectionOptionsCustomizer` | 允许多个 Bean（按 Spring `@Order` 顺序依次执行） | 仅当 Starter 自行创建 `Connection`、构建 `Options.Builder` 时 | 直接中断应用启动（Fail-Fast） |
| `JetStreamConsumerCustomizer` | 允许多个 Bean（按 Spring `@Order` 顺序依次执行） | **仅在新建 Consumer 时**（`CREATE_IF_ABSENT` 且服务端不存在时）执行；已有 Consumer 不调用 | 直接中断应用启动；且所有 Customizer 执行完毕后，Starter **强制复检关键语义**（必须为 Pull、Explicit ACK、兼容 Filter Subject），违反则启动失败 |

---

## 十、已冻结的工程基线与模块结构

- **Maven 坐标**：`groupId = io.github.codingox`（对应 GitHub 命名空间 CodingOX），版本 `0.1.0-SNAPSHOT`
- **Java 根包名**：`io.github.codingox.nats`
- **多模块结构**：
  - `nats-spring-boot-parent`（父 POM：统一 BOM、编译插件与依赖版本管理）
  - `nats-spring-boot-autoconfigure`（核心公开 API、注解、配置属性、消费容器与自动装配）
  - `nats-spring-boot-starter`（对外聚合 Starter：引入 `autoconfigure`、`spring-boot-starter`、`io.nats:jnats` 以及 4 个轻量 Jackson 2.x 模块 `jackson-databind` / `jackson-datatype-jdk8` / `jackson-datatype-jsr310` / `jackson-module-parameter-names`，不引入会传递带入 `spring-web` 的 `spring-boot-starter-json`；默认 `JacksonNatsMessageCodec` 在容器存在 `ObjectMapper` Bean 时优先复用，在无 `spring-web` 的纯非 Web 应用中内部自建并加载标准模块）
- **运行与兼容基线**：
  - **JDK 21 + Maven**
  - **Spring Boot 3.5.x**（尽可能兼容 Spring Boot 3.x 整个主版本线，核心依赖仅使用 `spring-boot-autoconfigure` / `spring-core` 稳定 API）
  - **Jackson 2.x 严格隔离**：`NatsMessageCodec` 公开接口零泄露 Jackson 类型，Jackson 2.x 仅封装在独立的条件装配实现中（`@ConditionalOnClass`），为后续适配 Spring Boot 4 / Jackson 3.x（`tools.jackson.*`）保留清晰扩展边界。
  - **NATS 客户端**：`io.nats:jnats`（当前基线 `2.27.0`）
