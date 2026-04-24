# 第 03 讲 · 核心概念：Topic / Queue / Tag / Group / Offset

> 阶段一 · 入门与全局观 · 3/10
> 源码基线：`apache/rocketmq`（本仓库）

---

## 🎯 学习目标（学完要能做到的三件事）

1. **能说出 Topic / Queue / Tag / Group / Offset 五个概念的精确定义**，以及它们之间的层级关系（不含糊，不混淆）。
2. **能描述"一条消息的完整一生"**：从 Producer 发出，经 Broker 落盘、索引，到 Consumer 消费确认，每个阶段数据结构的变化。
3. **能跑通 `ConceptsDemo`**，观察 Tag 过滤、Group 隔离、Offset 管理的实际行为，并解释控制台输出的每一行含义。

---

## 🧭 抽象心象：Topic 是频道，Queue 是车道，Tag 是标签，Group 是收件人群体，Offset 是书签

用"直播平台"类比：

| 直播平台概念 | RocketMQ 概念 | 本质 |
|------------|--------------|------|
| 频道（如"科技频道"）| **Topic** | 消息的逻辑分类，生产和消费的基本单位 |
| 频道内的多条视频流（并发分发）| **Queue（MessageQueue）** | Topic 下的并行分区，是并发的最小单位 |
| 视频上的标签（#游戏 #教程）| **Tag** | 消息子类型，Consumer 可按 Tag 过滤 |
| 订阅了这个频道的用户群 | **Consumer Group** | 一组 Consumer 共同消费一个 Topic |
| 用户看到第几集了（书签）| **Offset** | Consumer 在某个 Queue 的消费进度 |

### 把概念关系压缩成数据结构

```
Topic
└── Queue[0..N-1]                    ← N 个并行分区（默认4个）
    └── Message[offset=0..M]         ← 每个 Queue 是有序消息序列

Message
├── topic: String                    ← 所属 Topic
├── tags: String                     ← 子类型标签（可选）
├── keys: String                     ← 业务Key（用于查询，IndexFile）
├── body: byte[]                     ← 消息内容
└── msgId: String                    ← 全局唯一ID（BrokerIP+Port+Offset拼成）

ConsumerGroup
└── 消费进度表: Map<Queue, Offset>    ← 每个 Queue 记一个 Offset
    ← 不同 Group 有独立的 Offset，互不影响
```

**架构师习惯**：概念理解的最高境界是"能用数据结构表达"——每个概念都对应一块数据，找到那块数据就找到了本质。

---

## 🏗️ 架构拆解

### 3.1 概念层级关系图

> 参见 `diagrams/concepts.mmd`

```mermaid
flowchart TD
    subgraph Cluster["RocketMQ 集群"]
        subgraph Topic_A["Topic: order-events"]
            Q0["Queue-0\n(Broker-A Master)"]
            Q1["Queue-1\n(Broker-A Master)"]
            Q2["Queue-2\n(Broker-B Master)"]
            Q3["Queue-3\n(Broker-B Master)"]
        end
    end

    subgraph Messages["消息（含 Tag 过滤）"]
        M1["msg1\ntag=CREATE\noffset=0"]
        M2["msg2\ntag=PAY\noffset=1"]
        M3["msg3\ntag=CREATE\noffset=2"]
        M4["msg4\ntag=CANCEL\noffset=3"]
    end

    subgraph Groups["Consumer Groups（独立游标）"]
        G1["Group A: order-service\n消费 tag=*（全部）\noffset: Q0=3, Q1=2, ..."]
        G2["Group B: audit-service\n消费 tag=PAY（仅支付）\noffset: Q0=1, Q1=0, ..."]
        G3["Group C: cancel-service\n消费 tag=CANCEL\noffset: Q0=0, Q1=0, ..."]
    end

    Q0 --> M1
    Q0 --> M2
    Q0 --> M3
    Q0 --> M4

    M1 --> G1
    M2 --> G1
    M3 --> G1
    M4 --> G1

    M2 --> G2

    M4 --> G3

    style Topic_A fill:#e8f4fd,stroke:#2196F3
    style Groups fill:#e8f5e9,stroke:#4CAF50
    style Messages fill:#fff3e0,stroke:#FF9800
```

### 3.2 Topic 详解

**Topic 是消息的逻辑命名空间**，不与特定 Broker 绑定，可以分布在多个 Broker 上。

```
Topic 创建方式：
  ① 自动创建（开发环境 autoCreateTopicEnable=true）
     → 第一条消息发送时触发，不推荐生产使用（可能路由不均）
  ② 手动创建（生产推荐）
     → mqadmin createTopic -n localhost:9876 -t TopicName -c DefaultCluster -r 8 -w 8

Topic 关键配置：
  readQueueNums:  Consumer 可读的 Queue 数量
  writeQueueNums: Producer 可写的 Queue 数量
  perm:           权限位（6=读写, 4=只读, 2=只写）
```

**Topic 扩缩容注意事项**：
- **扩队列**（writeQueueNums 4→8）：先扩写队列（Producer 立刻用新队列），再扩读队列（Consumer 发现新队列才能消费）
- **缩队列**（writeQueueNums 8→4）：先缩写队列（Producer 不再往旧队列写），等旧队列消费完，再缩读队列，**不能直接缩读队列否则消息丢失**

**源码坐标**：
- `broker/src/main/java/org/apache/rocketmq/broker/topic/TopicConfigManager.java`
- `common/src/main/java/org/apache/rocketmq/common/TopicConfig.java`

---

### 3.3 Queue（MessageQueue）详解

Queue 是 RocketMQ **并行消费的最小单位**。理解 Queue 是理解 RocketMQ 性能模型的关键。

```
物理层面的 Queue：
  CommitLog（物理文件，所有 Topic 共用）
      ↓ 异步构建
  ConsumeQueue（逻辑文件，按 Topic/QueueId 分文件）
      位置：$ROCKETMQ_HOME/store/consumequeue/{topic}/{queueId}/
      每条记录 = 20 字节定长
          ├─ [8字节] CommitLog Offset（此消息在 CommitLog 中的物理偏移量）
          ├─ [4字节] 消息大小
          └─ [8字节] Tag HashCode（用于 Broker 侧快速 Tag 过滤）
```

**Queue 数量与吞吐量的关系**：
```
理论最大消费并发度 = min(Queue数量, Consumer实例数量)
例如：
  8个Queue + 4个Consumer实例 → 每个Consumer消费2个Queue
  8个Queue + 8个Consumer实例 → 每个Consumer消费1个Queue（最优）
  8个Queue + 16个Consumer实例 → 8个Consumer空闲（浪费！Queue数量是上限）
```

**源码坐标**：
- `store/src/main/java/org/apache/rocketmq/store/ConsumeQueue.java`
- `store/src/main/java/org/apache/rocketmq/store/ConsumeQueueExt.java`

---

### 3.4 Tag 详解：两级过滤机制

Tag 是 RocketMQ 的**消息子类型过滤**机制，实现了"一个 Topic 内的消息分类"。

**过滤发生在两个地方**（重要！）：

```
第一级过滤：Broker 侧（ConsumeQueue 层面）
  原理：Consumer 拉取时带上 TagHashCode
        Broker 扫描 ConsumeQueue，只返回 HashCode 匹配的 offset
  特点：基于哈希，有极小概率哈希碰撞（误匹配）
  性能：无需读 CommitLog，极快

第二级过滤：Consumer 侧（SDK层面）
  原理：消息拉到客户端后，SDK 做精确字符串匹配
  特点：100% 准确，消除哈希碰撞误匹配
  性能：网络已传输，但CPU开销极小

两级过滤的配合：Broker粗筛（快）→ Client精筛（准）
```

**Tag 使用规范**：
```java
// 正确：Tag 是枚举值，代表业务子类型
Message msg = new Message("order-events",  // topic
                          "CREATE",         // tag（单个）
                          "ORDER-2024-001", // keys（业务Key，用于查询）
                          body);

// Consumer 订阅：支持 * / 单个 tag / 多个tag用||分隔
consumer.subscribe("order-events", "CREATE || PAY || CANCEL");
consumer.subscribe("order-events", "*");  // 订阅所有 Tag
```

**Tag vs SQL92 过滤的选择**：

| 维度 | Tag 过滤 | SQL92 属性过滤 |
|------|---------|--------------|
| 性能 | 极高（HashCode比较）| 较高（需读用户属性） |
| 灵活性 | 仅支持等值过滤 | 支持 >, <, BETWEEN, IN |
| 配置 | 默认开启 | 需开启 `enablePropertyFilter=true` |
| 场景 | 绝大多数业务分类 | 需要范围查询的复杂场景 |

**源码坐标**：
- `store/src/main/java/org/apache/rocketmq/store/ConsumeQueue.java`（Tag HashCode 存储）
- `broker/src/main/java/org/apache/rocketmq/broker/filter/ExpressionMessageFilter.java`（过滤逻辑）
- `client/src/main/java/org/apache/rocketmq/client/impl/consumer/PullAPIWrapper.java`（客户端二次过滤）

---

### 3.5 Consumer Group 详解

Consumer Group 是 RocketMQ **隔离不同业务消费进度**的核心机制。

```
Consumer Group 核心特性：
  ① 同一 Group 内的多个消费者实例共同消费同一 Topic（负载均衡）
  ② 不同 Group 之间的 Offset 完全独立（互不影响）
  ③ 一条消息可以被多个 Group 各消费一次（广播效果）
  ④ 重试消息隔离：每个 Group 有专属重试 Topic（%RETRY%GroupName）
```

**消费模式**：

| 模式 | 说明 | Offset存储位置 | 适用场景 |
|------|------|--------------|---------|
| **集群消费**（默认）| 同 Group 内消息被分摊，每条消息只被一个实例消费 | Broker 端 | 绝大多数场景 |
| **广播消费** | 同 Group 内每个实例都消费全量消息 | Consumer 本地文件 | 配置推送、缓存刷新 |

**Group 命名规范（生产建议）**：
```
命名格式：{业务}-{服务名}-consumer-group
例如：order-payment-consumer-group
       inventory-deduct-consumer-group

禁止：不同业务复用同一个 Group（Offset 会混乱）
禁止：Group 名随意修改（消费进度会丢失，从头开始消费）
```

**源码坐标**：
- `broker/src/main/java/org/apache/rocketmq/broker/offset/ConsumerOffsetManager.java`（Offset 持久化）
- `client/src/main/java/org/apache/rocketmq/client/impl/consumer/RebalanceImpl.java`（Queue 分配）

---

### 3.6 Offset 详解：消费进度的精确控制

Offset 是 Consumer 在某个 Queue 中**下一条要消费的消息序号**。

```
Offset 类型：
  ① CommitLog Offset（物理偏移量）
     = 消息在 CommitLog 文件中的字节偏移量
     = 全局唯一，用于内部定位消息
     
  ② ConsumeQueue Offset（逻辑偏移量）
     = 消息在 ConsumeQueue 中的条目序号（从0开始）
     = Consumer 实际维护和提交的 Offset
     = ConsumeQueue中每条记录20字节，物理位置 = offset * 20
```

**Offset 存储位置**：
```
集群消费：Offset 存在 Broker 端
  $ROCKETMQ_HOME/store/config/consumerOffset.json
  格式：{ "offsetTable": { "TopicName@GroupName": { "0": 100, "1": 98, ... } } }

广播消费：Offset 存在 Consumer 本地
  $HOME/.rocketmq_offsets/{clientId}/{GroupName}/Offsets.json
```

**Offset 提交时机**（重要！影响消费语义）：
```
自动提交（默认，5秒一次）：
  consumerAutoCommit = true（Push模式）
  可能重复消费：消费成功但提交前崩溃
  可能消息丢失：本不该提交的 offset 被提交了（异步消费时！）

手动提交（精确控制）：
  consumerAutoCommit = false
  consumer.getOffsetStore().updateOffset(mq, offset, true);
  适合需要"至少一次"精确语义的场景
```

**Offset 重置（生产常用操作）**：
```bash
# 重置到最新位点（跳过积压）
mqadmin resetOffsetByTime -n localhost:9876 \
  -t TopicTest -g ConsumerGroup -s now

# 重置到指定时间点（问题回溯）
mqadmin resetOffsetByTime -n localhost:9876 \
  -t TopicTest -g ConsumerGroup -s "2024-01-01 10:00:00"

# 重置到最早（重新消费所有消息）
mqadmin resetOffsetByTime -n localhost:9876 \
  -t TopicTest -g ConsumerGroup -s -1
```

**源码坐标**：
- `broker/src/main/java/org/apache/rocketmq/broker/offset/ConsumerOffsetManager.java`
- `client/src/main/java/org/apache/rocketmq/client/impl/consumer/OffsetStore.java`
- `client/src/main/java/org/apache/rocketmq/client/impl/consumer/RemoteBrokerOffsetStore.java`

---

### 3.7 一条消息的完整一生

> 参见 `diagrams/message-lifecycle.mmd`

```mermaid
sequenceDiagram
    participant App as 业务代码
    participant P as Producer SDK
    participant NS as NameServer
    participant BM as Broker Master
    participant CL as CommitLog
    participant CQ as ConsumeQueue
    participant IF as IndexFile
    participant BS as Broker Slave
    participant C as Consumer SDK
    participant CB as 消费回调

    Note over App,P: ═══ Phase 1: 消息诞生 ═══
    App->>P: send(msg{topic,tag,key,body})
    P->>NS: GET_ROUTEINFO_BY_TOPIC（如缓存未过期则跳过）
    NS-->>P: TopicRouteData{brokers, queues}
    P->>P: 选Queue（轮询/规避故障/自定义）
    P->>BM: SEND_MESSAGE_V2{msg + queueId}

    Note over BM,IF: ═══ Phase 2: 消息落盘 ═══
    BM->>BM: acquirePutLock（串行化写入）
    BM->>CL: appendMessage（顺序写，OS Page Cache）
    Note right of CL: 物理偏移量 = commitLogOffset
    BM->>BM: handleDiskFlush（同步刷盘 or 异步刷盘）
    BM-->>P: SendResult{SEND_OK, msgId, offsetMsgId}
    P-->>App: SendResult

    Note over CL,IF: ═══ Phase 3: 索引构建（异步）═══
    CL-->>CQ: ReputMessageService 异步分发
    CQ->>CQ: 追加20字节条目{commitLogOffset, size, tagHashCode}
    Note right of CQ: ConsumeQueue Offset = 逻辑序号
    CQ-->>IF: 同步构建IndexFile
    IF->>IF: 哈希(msgKey) → 槽位 → 链式条目

    Note over BM,BS: ═══ Phase 4: 主从同步 ═══
    BM->>BS: HAService 传输 CommitLog 数据
    BS->>BS: 写入本地 CommitLog（同步 or 异步，取决于配置）

    Note over C,CB: ═══ Phase 5: 消息消费 ═══
    C->>BM: PULL_MESSAGE{topic, queueId, offset, maxNums, tagCode}
    BM->>CQ: 按offset扫描，TagHashCode过滤
    CQ-->>BM: 匹配的 commitLogOffset 列表
    BM->>CL: 按 commitLogOffset 读取消息体
    BM-->>C: MessageList（可能含哈希碰撞的非目标Tag消息）
    C->>C: 客户端二次Tag精确过滤
    C->>CB: consumeMessage(msgs)
    CB-->>C: ConsumeConcurrentlyStatus.CONSUME_SUCCESS

    Note over C,BM: ═══ Phase 6: Offset 提交 ═══
    C->>BM: UPDATE_CONSUMER_OFFSET{group, topic, queueId, offset+1}
    BM->>BM: ConsumerOffsetManager.commitOffset()
    Note right of BM: 持久化到 consumerOffset.json
```

---

### 3.8 消息失败重试机制

消费失败时，RocketMQ 有完整的重试体系：

```
消费失败处理流程：
  ① 消费回调返回 RECONSUME_LATER（或抛异常）
  ② SDK 把消息发回 Broker 的重试 Topic：%RETRY%{ConsumerGroup}
  ③ 重试 Topic 的消息按延时等级延迟投递（默认18个等级）
     延时：10s → 30s → 1m → 2m → 3m → 4m → 5m → 6m
           → 7m → 8m → 9m → 10m → 20m → 30m → 1h → 2h
  ④ 重试16次后仍失败 → 进入死信 Topic：%DLQ%{ConsumerGroup}
  ⑤ 死信消息需人工介入处理（告警 + 手动重发或丢弃）

关键数据：
  Message.reconsumeTimes 字段记录已重试次数
  Broker 侧 DelayService 负责延时调度
```

**重试设计原则**：
- **幂等性**：消费者必须保证幂等（同一条消息消费多次结果一致），因为网络原因可能导致消息重复投递
- **幂等建议**：用 msgId 或业务主键做去重，Redis SET NX 或数据库唯一索引

---

## 🧪 Demo 演练

### 前置条件

```bash
# 启动 NameServer 和 Broker（参考第02讲）
# 创建 Demo 用的 Topic
docker exec rmqbroker sh mqadmin createTopic \
  -n localhost:9876 -t order-events -c DefaultCluster -r 4 -w 4
```

### 运行 Demo

```bash
cd docs/learning/lesson-03/demo
mvn compile

# 运行概念演示（包含发送和消费）
mvn exec:java -Dexec.mainClass="ConceptsDemo" \
    -Dexec.args="localhost:9876"
```

### 预期输出解读

```
=== RocketMQ 核心概念 Demo ===

--- 1. 发送消息（展示 Topic / Tag / Key）---
[Producer] 发送消息: topic=order-events, tag=CREATE, key=ORDER-001
[Producer] SendResult: msgId=7F0000010000xxxxx0000, queueId=2, queueOffset=15
[Producer] 发送消息: topic=order-events, tag=PAY,    key=ORDER-002
[Producer] SendResult: msgId=7F0000010000xxxxx0001, queueId=3, queueOffset=8
[Producer] 发送消息: topic=order-events, tag=CANCEL, key=ORDER-003
[Producer] SendResult: msgId=7F0000010000xxxxx0002, queueId=0, queueOffset=22

--- 2. 消费消息（展示 Group / Tag 过滤 / Offset）---
[Group: order-service 订阅 *] 收到消息:
  topic=order-events, tag=CREATE, key=ORDER-001, offset=15
[Group: order-service 订阅 *] 收到消息:
  topic=order-events, tag=PAY,    key=ORDER-002, offset=8
[Group: order-service 订阅 *] 收到消息:
  topic=order-events, tag=CANCEL, key=ORDER-003, offset=22

[Group: pay-service 订阅 tag=PAY] 收到消息:
  topic=order-events, tag=PAY, key=ORDER-002, offset=8
  ← 只收到 PAY tag 的消息，其他被过滤

--- 3. Offset 查询 ---
[Offset] order-service  @ order-events Queue-0: 23
[Offset] order-service  @ order-events Queue-1: 19
[Offset] order-service  @ order-events Queue-2: 16  ← ORDER-001 在这里
[Offset] order-service  @ order-events Queue-3: 9   ← ORDER-002 在这里
[Offset] pay-service    @ order-events Queue-3: 9   ← 独立于 order-service

--- 4. 消息重试模拟 ---
[Consumer] 第1次消费 ORDER-003 → 模拟失败，返回 RECONSUME_LATER
[Consumer] 10秒后重试: ORDER-003, reconsumeTimes=1
[Consumer] 第2次消费 ORDER-003 → 成功，返回 CONSUME_SUCCESS
```

**关键观察点**：
1. 不同消息散落在不同 Queue（queueId 不同）—— 这就是并行的基础
2. `pay-service` 只收到 PAY 消息，但其 Offset 仍在推进 —— Tag 过滤是"读了再过滤"，不是"不读"
3. 两个 Group 的 Offset 完全独立 —— 这是多业务共用一个 Topic 的基础
4. 重试时 `reconsumeTimes` 字段递增，可用于重试次数判断

---

## 🧠 架构师 3 问 · 附参考答案

### Q1：Topic 的 Queue 数量应该如何规划？设置过多或过少各有什么问题？

**参考答案**：

**规划原则**：Queue 数量 ≥ 消费者实例数量的峰值预期，且为 Broker 节点数的整数倍。

**设置过少的问题**（如4个Queue但30个Consumer实例）：
- 超出 Queue 数量的 Consumer 实例永远空闲，浪费资源
- 消费并发度上限被限制，无法通过扩容 Consumer 实例提升消费速度
- 出现消息积压时，加机器也没用

**设置过多的问题**（如1000个Queue）：
- NameServer 路由数据膨胀，所有客户端内存和网络开销增加
- Broker 端文件句柄数增加（每个 Queue 至少1个 ConsumeQueue 文件）
- ReBalance 计算量增加，Consumer 扩缩容时 Rebalance 耗时更长

**具体建议**：
```
Queue数量 = max(预期峰值Consumer实例数, Broker节点数 * 4)
例如：
  3个Broker节点 + 最多10个Consumer实例 → Queue设置12（3*4）
  3个Broker节点 + 最多20个Consumer实例 → Queue设置24（3*8）
  确保每个Broker承担相等Queue数（均衡负载）
```

**思维点评**：Queue 是"并发槽位"，槽位不够加再多线程也没用，槽位过多则浪费。这与线程池的 corePoolSize 规划逻辑相同——先确定上游供给，再确定下游处理能力。

---

### Q2：在"一条消息的一生"中，哪个环节最容易丢消息？如何针对性防护？

**参考答案**：

丢消息有**三个高危环节**，各有不同防护手段：

**环节1：Producer 发送阶段（最高发）**
- 风险：网络超时、Broker 返回 FLUSH_DISK_TIMEOUT
- 防护：
  - 同步发送（`send()` 而非 `sendOneway()`）
  - 重试至少2次（默认已配置）
  - 接收 SendResult 后检查 `SEND_OK`，否则记录告警

**环节2：Broker 刷盘阶段**
- 风险：异步刷盘（ASYNC_FLUSH）时 Broker 宕机，Page Cache 中未刷盘的消息丢失
- 防护：
  - 重要消息：`flushDiskType=SYNC_FLUSH`（同步刷盘）
  - 兼顾性能：`flushDiskType=ASYNC_FLUSH` + 主从同步复制（同步复制保证至少写2副本）
  - 推荐组合：**异步刷盘 + 同步复制**（性能与可靠性的平衡）

**环节3：Consumer 消费阶段**
- 风险：消费成功但 ACK 提交失败，或异步消费时 Offset 被提前提交
- 防护：
  - 同步消费（`consumeMessage` 方法同步处理，不要把任务扔线程池后立刻 return CONSUME_SUCCESS）
  - 消费成功后才返回 `CONSUME_SUCCESS`
  - 业务接口做幂等（防止重复消费）

**思维点评**：丢消息问题本质是"分布式事务问题"——Producer 发了但 Broker 没收到，Broker 收了但没刷盘，Consumer 消费了但没确认，任何一个环节的"我以为成功"都可能是陷阱。防护思路：在每个"我以为"处加确认。

---

### Q3：多个业务共用同一个 Topic 用 Tag 区分，和每个业务独立一个 Topic，哪种更好？

**参考答案**：

**这是一个有明确答案的设计决策**，不是"视情况而定"：

**推荐规则**：同一个业务域内的消息子类型用 Tag，不同业务域用独立 Topic。

**用 Tag 的适用场景**（同一 Topic 内）：
- 消息来源相同（同一个微服务产生）
- 消费者大体相同（同一批微服务消费）
- 消息语义上是同一类型的不同状态（如 order-events 的 CREATE/PAY/CANCEL）
- 消息量级相当（不会出现某个 Tag 的消息量是其他 Tag 的 1000 倍）

**必须独立 Topic 的场景**：
- 不同消息的**保存时长**不同（Topic 级别配置 `fileReservedTime`）
- 不同消息的**刷盘策略**不同（重要消息同步刷，日志消息异步刷）
- 不同消息的**权限管控**不同（不同团队有不同的 ACL）
- 消息量级差异极大（大流量 Tag 会导致小流量 Tag 的消费者空跑大量过滤）

**具体规划建议**：
```
同一个微服务的业务事件 → 同一 Topic + Tag 区分
  order-service → topic: order-events, tag: CREATE|PAY|CANCEL|SHIP

跨域消息（不同微服务、不同保留时长）→ 独立 Topic
  order-events（保留3天）
  system-log-events（保留1天）
  payment-events（保留7天）
```

**思维点评**：Tag 是"消息内容的分类"，Topic 是"消息生命周期和治理策略的边界"。当你发现某个 Tag 需要不同的保留时长、刷盘策略、权限时，就是 Topic 拆分的信号。

---

## 💎 架构师思维升华

**口诀 1：Queue 是并发的天花板，不是地板**
> 消费者实例数超过 Queue 数，多出的实例永远空转。扩 Consumer 实例前先看 Queue 数是否够用。

**口诀 2：Tag 是两级漏斗，先粗后精**
> Broker 用 HashCode 粗筛（快但有碰撞），Client 用字符串精筛（慢但准）。Tag 过滤不是"不传输"，是"传过来再丢掉"。Tag 量大时仍有网络开销。

**口诀 3：同一 Group 竞争消费，不同 Group 独立消费**
> 同一 Group：一条消息只被一个实例消费（竞争）。不同 Group：一条消息被每个 Group 各消费一次（广播）。这是"订阅-分发"模型的核心。

**口诀 4：Offset 是合同，不是建议**
> Offset 一旦提交就意味着"我已消费"。提前提交 = 消息丢失，重复提交 = 消息重复。幂等消费不是可选项，是必须项。

**口诀 5：消息生命周期的本质是三次"所有权转移"**
> Producer → Broker（发送确认）→ Consumer（投递）→ /dev/null（ACK提交）。每次转移都要有确认机制，否则所有权"悬空"就是丢消息。

---

## 📚 延伸阅读

| 资源 | 内容 | 链接/路径 |
|------|------|---------|
| RocketMQ 官方文档 | 消息模型 | https://rocketmq.apache.org/docs/domainModel/02message |
| RocketMQ 官方文档 | 消费者组 | https://rocketmq.apache.org/docs/domainModel/07consumergroup |
| 源码 | ConsumeQueue（20字节条目结构）| `store/src/main/java/org/apache/rocketmq/store/ConsumeQueue.java` |
| 源码 | ConsumerOffsetManager（Offset持久化）| `broker/src/main/java/org/apache/rocketmq/broker/offset/ConsumerOffsetManager.java` |
| 源码 | RebalanceImpl（Queue分配算法）| `client/src/main/java/org/apache/rocketmq/client/impl/consumer/RebalanceImpl.java` |
| 源码 | ExpressionMessageFilter（Tag过滤）| `broker/src/main/java/org/apache/rocketmq/broker/filter/ExpressionMessageFilter.java` |
| 上一讲 | RocketMQ 全景图 | `docs/learning/lesson-02/README.md` |
| 下一讲 | NameServer 深度解析 | `docs/learning/lesson-04/README.md` |

---

> **本讲小结**：Topic/Queue/Tag/Group/Offset 五个概念构成了 RocketMQ 的"消息坐标系"。一条消息从诞生到消亡，经历发送→落盘→索引→主从同步→消费→确认六个阶段。每个阶段的失败都有对应的防护手段。掌握这套坐标系，才能在生产排障时直接定位到"消息在哪里、为什么在那里"。
