# NATS Spring Boot 设计讨论纪要

2026-12-31 · 方向与核心技术边界已收敛，尚未实现。本文记录选择及理由，不是已发布的 API 或配置手册。术语见[项目词汇表](../GLOSSARY.md)。

目标是让 Java 开发者在 Spring Boot 中以最少的配置收发消息，需要时仍能直接使用 NATS。**省掉连接、编解码和消费循环等重复工作，不替业务决定消息能否丢失、谁应收到消息。**

## 一、已确认的四项原则

| 选择 | 对使用者意味着什么 | 为什么不选另一条路 |
| --- | --- | --- |
| JetStream 约定优先 | 简单场景只写 Subject；有歧义或关键业务显式声明 | 不强制每次填全参数，也不替应用猜测消费身份或改写共享资源 |
| Core NATS 与 JetStream 同等重要 | 实时通信与持久化消息各有清晰入口 | 全局持久化开关会让同一段代码在不同环境具有不同的投递语义 |
| 按开源库标准建设通用 Starter | 内部业务可直接使用，不依赖公司专属框架 | 不把内部基础设施变成其他使用者的必选依赖，也不扩展成 MQ 治理平台 |
| 默认完善、接口克制 | 公开注解与配置项尽可能少，复用 NATS 原生机制 | 避免为了省几行代码演变成维护几十种策略、上百个配置项的重型框架 |

按开源标准建设不等于已经决定公开发布。两种消息能力同等重要，也不意味着所有功能必须同时交付。

## 二、为什么值得做，哪些能力直接复用

NATS 已有 [Java 客户端 jnats](https://github.com/nats-io/nats.java)、[Spring Boot 3 集成](https://github.com/nats-io/spring-nats)和 [Spring Boot 4 集成](https://github.com/nats-io/spring-boot-4-nats)。如果只需要一个可注入的连接，直接使用现有集成即可。Boot 3 项目还提供 Spring Cloud Stream Binder，不能把它简单归为仅支持连接。

自建 Starter 的价值在于把多个业务项目都会重复编写的逻辑集中起来：对象收发、注解监听、请求响应、消费并发、确认时机和停机处理。建议保留三种可混用的入口：

1. **注解**：声明订阅或响应请求，业务方法直接接收对象。
2. **Template**：主动发布、请求、指定超时或消息 ID。
3. **jnats 原生对象**：复用同一连接，读取原始消息、Headers 和元数据，或使用尚未封装的能力。

**技术路线已选定**：直接基于官方 `io.nats:jnats` 实现 Spring Boot 自动装配，不强依赖官方 Spring Starter、Spring Web 或 Spring Cloud，不单独维护纯 Java 独立 SDK（纯 Java 场景直接使用 `jnats` 即可）。不重写协议、心跳和重连，不另造一套跨 MQ 的路由术语。

支持通过 `@ConditionalOnMissingBean` 复用用户或其他 Starter 提供的 `Connection`，但严格遵守**连接生命周期所有权**：Starter 只负责对其自行创建的连接执行 `drain()` 与 `close()`；对于外部提供的共享连接，Starter 仅管理自己创建的订阅与消费任务，不擅自关闭连接。

## 三、期望的开发体验

以下名称与签名都是讨论示例。目标是引入依赖、提供连接信息后即可使用，不另写启用注解、连接 Bean 或订阅注册代码。生产环境仍需提供实际地址和认证信息。

### Core NATS：在线通知和请求响应

```java
natsTemplate.publish("device.online", event);
Stock stock = natsTemplate.request("inventory.get", query, Stock.class);
```

```java
@NatsListener("device.*")
public void onDeviceEvent(DeviceEvent event) {
    dashboard.refresh(event);
}

@NatsResponder("inventory.get")
public Stock getStock(StockQuery query) {
    return inventory.find(query.productId());
}
```

保留 `*`、`>` 通配符和 Queue Group。各实例都要刷新本地缓存时使用普通订阅；多个在线实例只需一个处理时显式指定同一 Queue Group。Core 订阅者离线期间错过的消息不会自动补发。请求超时也不代表对方没有执行，不默认重试有副作用的请求。

### JetStream：离线后仍要处理的业务事件

```java
jetStreamTemplate.publish("order.created", event);
```

```java
@JetStreamListener("order.created")
public void deductStock(OrderCreated event) {
    inventory.deductOnce(event.orderId());
}
```

简写成立的前提是目标 Stream 可唯一确定，且能按稳定约定识别消费者。发布方收到存储确认，不代表库存已经扣减。若扣减成功后、ACK 前进程退出，消息可能重投，业务仍需保证幂等。

**用同一条订单事件检验默认约定：**

| 场景 | 期望行为 |
| --- | --- |
| 库存服务从一个实例扩到三个 | 三个实例共享同一 Durable，分担处理，不各建一份进度 |
| 库存与通知都要收到每条订单事件 | 在允许独立消费的 Stream 上使用不同 Durable，各自跟踪进度 |
| Java 方法改名或实例重启 | 不应因此生成新消费身份或从头回放 |
| 无法确定 Stream 或消费身份 | 明确指出缺失或冲突的配置，要求显式指定，不静默猜测 |

需要消除歧义时，允许显式声明：

```java
@JetStreamListener(subject = "order.created", stream = "ORDERS",
                   durable = "inventory-deduct")
public void deductStock(OrderCreated event) {
    inventory.deductOnce(event.orderId());
}
```

以上两种库存监听写法是替代关系。若采用 `WorkQueuePolicy`，不能为重叠的 Subject 建立两套独立消费进度；需要多方各收一份时，应先确认 Stream 保留策略支持这一需求。

**单参数简写的确定性解析规则：**

- **Durable 推导**：未显式指定 `durable` 时，按 `{application-name}--{readable-subject}--{short-hash}` 确定性生成（短摘要由原始应用名与 Subject 计算，避免仅做字符替换导致 `order.created` 与 `order-created` 碰撞）。不使用 Java 类名、方法名或实例 ID；算法发布后保持向后兼容。缺少应用名且无显式 Durable、或同一应用上下文内多个监听器解析到同一 Stream 与 Durable 时，默认启动失败。**注意应用名变更会改变推导出的消费身份，订单、支付等关键业务仍建议显式指定 `durable`。**
- **Stream 解析优先级**：`注解显式声明 stream` → `全局配置中的静态映射`（如 `nats.jetstream.streams`）→ `JetStream 服务端自动反查` → 无法唯一确定或静态映射冲突时启动失败并给出修复提示。静态映射可在保留单参数注解体验的同时，兼容生产环境最小权限体系（无需为业务账号开放 `$JS.API.STREAM.NAMES` 管理查询权；注：绑定 Consumer、拉取与 ACK 仍需对应业务权限）。

## 四、工程边界与风险收敛

### 连接、消息格式与错误契约

- 默认共享一个长连接，不引入连接池；遵循「谁创建谁关闭」的连接所有权原则。仅用 Core 时不要求服务端启用 JetStream。KV 按 Bucket 获取，不默认创建所有资源。
- 对象使用标准 JSON，字符串使用 UTF-8，字节数组原样传递。复用应用的 Jackson 配置，不在消息中强制嵌入 Java 类名，方便 Go 等客户端互通。
- **Request-Reply 错误响应契约**：响应方抛异常时应快速回包而非令请求方死等超时。遵循 [NATS Headers 规范](https://docs.nats.io/nats-concepts/jetstream/headers)，**不使用保留命名空间 `Nats-`**，改用自定义前缀（如 `X-Error-Code`、`X-Error-Message`），并默认不回传 Java 堆栈、SQL 或内部路径等敏感信息。提供 `ResponderErrorHandler` 扩展点支持自定义跨语言契约。调用侧按失败原因明确区分异常类型（如 `NatsRequestTimeoutException`、`NatsNoRespondersException`、`NatsRemoteException`、`NatsSerializationException`、`NatsConnectionException`）。
- 健康检查、指标和追踪按需集成，复用应用日志与 Micrometer，不绑定特定观测平台。

### 消费、首次起点与停机

- 优先 Pull Consumer。拉取量受本实例可用处理能力和有界预取限制；`MaxAckPending` 是 Consumer 共享上限，不能替代本地并发控制。业务线程与消息分发隔离，使用虚拟线程也要限制在途任务。
- **新 Consumer 首次消费起点**：新建 Consumer 默认采用 `DeliverPolicy.All`（从 Stream 仍保留的匹配消息开始，避免静默跳过未处理业务事件），同时允许注解显式指定 `DeliverPolicy.New`。**首次创建策略与已有消费进度严格区分**：已存在的 Durable 恢复消费时永远沿用原有进度，不因注解参数变化而删除重建；涉及扣款、扣库存等有副作用的业务应显式确认首次策略。
- 自动模式由 Starter 在业务成功后 ACK；手动模式由业务负责。读取原始 `Message` 不隐式改变模式。若支持异步返回，等待异步成功后再确认；不支持的签名应在启动时拒绝。
- 长任务可定期调用 `inProgress()`，但必须设置续期总时长上限。停机先停止接收新任务，给在途任务留出有限完成时间，再按连接所有权决定是否排空并关闭连接；未完成的任务不能当作成功确认。

### 重投、去重与资源治理

- 区分 ACK 超时与主动 NAK：Consumer 的 `BackOff` 不直接作用于普通 NAK。需要延迟重投时使用带延迟的 NAK，明确最大投递次数。
- **失败处理分层**：达到 `MaxDeliver` 或执行 `term()` 时服务端会产生 Advisory，但不会自动搬运消息至死信队列；且最后一次投递若发生进程崩溃，客户端回调根本无法执行。因此第一版明确区分：**本地消费失败处理器**（捕获应用内异常）、**服务端投递耗尽事件**（基于 JetStream Advisory）与**死信转存/回放**（后续独立设计），不给使用者「注册 Java 回调即具备完整死信保障」的错觉。
- `Nats-Msg-Id` 只在去重窗口内帮助抑制重复发布，不能替代消费幂等，也不能保证数据库事务与消息发布原子完成。
- **资源创建与配置漂移分级**：Stream 与 Consumer 策略分离——Stream 默认 `BIND_ONLY`（共享基础设施），Consumer 默认 `CREATE_IF_ABSENT`（贴近业务应用），严格生产环境支持两者均 `BIND_ONLY`；开发环境可显式开启缺失资源创建。已存在的 Stream 和 Consumer 均不自动修改。对已有 Consumer 的配置差异实行分级校验，并区分「业务显式声明」与「Starter 默认值」：
  - **语义不兼容**（Filter Subject、Pull/Push 模式、ACK Policy 冲突）：直接启动失败。
  - **运行参数差异**（业务显式声明的 `AckWait`、`MaxDeliver`、`BackOff` 与服务端不一致）：默认警告，严格模式启动失败；Starter 默认值不强求与运维预建 Consumer 一致。
  - **首次起点差异**（`DeliverPolicy` 不一致）：仅提示首次创建策略不同，不重置已有进度。

### 候选默认值（待真实测试验证）

| 参数 | 候选默认值 |
| --- | --- |
| `concurrency` | 1 |
| `ackWait` | 30 秒 |
| `maxDeliver` | 5 次总投递（含首次） |
| `autoInProgress` | 开启（间隔为有效 `ackWait` 的 1/3，最大总续期 5 分钟） |
| 失败重投与最终失败 | 有限退避；本地最终失败输出结构化错误日志 + Metrics |

## 五、运行基线、范围与下一步

**运行基线**：JDK 21 + Maven；Spring Boot 主版本对齐现有业务主力版本（保留后续兼容 Spring Boot 4 的空间）；核心依赖为官方 `io.nats:jnats`，不强依赖 Spring Web / Spring Cloud，不单独维护纯 Java SDK。

**首版范围**：覆盖 Core NATS 与 JetStream 双入口、原生逃生舱、确认与有限重投、有界消费、分级资源校验、Request-Reply 错误契约和优雅停机。从最初就用真实 NATS 验证断线恢复、实例扩缩、ACK 前崩溃和停机重投。声明式请求客户端、完整死信转存、KV 和 Object Store 便利封装可后置。此处不是排期承诺。

**下一步（暂不初始化项目骨架）**：先产出正式技术设计文档，聚焦使用者直接看到的表面积，敲定：

1. **核心 API 与注解签名**：`NatsTemplate`、`JetStreamTemplate`、`@NatsListener`、`@NatsResponder`、`@JetStreamListener` 的精确方法、参数注入规则与异步返回支持范围。
2. **配置项与优先级模型**：`nats.*` 属性结构、静态 Stream 映射、连接配置与严格校验开关。
3. **异常与生命周期契约**：错误头格式、异常类层级、`ResponderErrorHandler` / 本地失败处理器接口及停机超时细节。

## 参考资料

- [Core NATS：发布订阅、Queue Group 与 Request-Reply](https://docs.nats.io/nats-concepts/core-nats)
- [NATS Headers 规范](https://docs.nats.io/nats-concepts/jetstream/headers)
- [JetStream Streams：保留策略](https://docs.nats.io/nats-concepts/jetstream/streams)
- [JetStream Consumers：Pull、确认、流控和重投](https://docs.nats.io/nats-concepts/jetstream/consumers)
- [JetStream 消费开发指南：Advisory 与死信处理](https://docs.nats.io/using-nats/developer/develop_jetstream/consumers)
