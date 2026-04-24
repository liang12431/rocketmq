# 第 08 讲：第一个 Consumer：Push / Pull / Lite Pull

> **系列**：Apache RocketMQ 100讲  
> **难度**：★★★☆☆（中级）  
> **预计学习时长**：90 分钟  
> **源码版本**：RocketMQ 5.3.0

---

## 🎯 学习目标

完成本讲后，你应当能够：

1. **能用代码演示 3 种消费模式的区别**  
   — 写出 PushConsumer、PullConsumer、LitePullConsumer 的最小可运行示例，并解释每种模式的 API 风格差异。

2. **能解释长轮询机制**  
   — 描述 Push Consumer 底层的长轮询（Long-Polling）工作原理：PullMessageService 如何向 Broker 发起请求，Broker 在无消息时如何挂起请求，以及 15 秒超时后的返回逻辑。

3. **能根据场景选择合适的消费模式**  
   — 给定具体业务场景（高吞吐普通消费 / 流处理精确控制 / 历史数据回放），能说明选择哪种 Consumer 以及理由。

---

## 🧭 抽象心象

在写代码之前，先建立直觉模型。

### 生活类比

| 消费模式 | 生活类比 | 核心特征 |
|----------|----------|----------|
| **Push Consumer** | 🛵 外卖员送餐（平台主动推送） | 你注册地址（Listener），平台（框架）负责配送到门，你只管吃（消费逻辑） |
| **DefaultMQPullConsumer** | 🍽️ 自助餐（客户主动取） | 你拿着盘子（offset）去取餐台（Broker）自己夹菜，取多取少、什么时候去完全自己决定 |
| **LitePull Consumer** | 📅 预约取餐（类 Kafka 的 poll 模型） | 你约好时间（poll interval）去取，店家（框架）提前备好一批，你按时去取走，不用管备货逻辑 |

**关键认知**：Push Consumer 的"Push"是 **API 语义上的 Push**，不是协议上的 Push。  
底层网络层，三种模式都是 Consumer 主动向 Broker 发起 Pull 请求（HTTP 类比：都是 GET，不是 Webhook）。  
区别在于：**谁来驱动拉取循环、谁来决定拉取时机、谁来管理 Offset**。

### 核心数据结构心象

**Push Consumer 的消息飞行窗口**：

```
ProcessQueueTable (ConcurrentHashMap)
┌─────────────────────────────────────────────────────────┐
│  MessageQueue(broker-a, topic, queueId=0)               │
│    └─► ProcessQueue {                                   │
│           msgTreeMap: TreeMap<Long offset, MessageExt>  │ ← 有序，key是offset
│           msgCount: AtomicLong  ← 飞行中消息数           │
│           msgSize: AtomicLong   ← 飞行中消息字节数        │
│           consuming: boolean    ← 是否正在消费            │
│        }                                                │
│  MessageQueue(broker-a, topic, queueId=1)               │
│    └─► ProcessQueue { ... }                             │
│  MessageQueue(broker-b, topic, queueId=0)               │
│    └─► ProcessQueue { ... }                             │
└─────────────────────────────────────────────────────────┘
```

**为什么用 TreeMap？**  
因为消费可能乱序完成（线程池并发），但提交 Offset 必须是连续的（不能跳空）。  
TreeMap 按 offset 排序，框架找到最小的已消费 offset 作为提交点，避免消息丢失。

**ProcessQueue 的背压作用**：

```
当 processQueue.getMsgCount() > consumeConcurrentlyMaxSpan (1000)
或 processQueue.getMsgSize() > pullThresholdSizeForQueue (100MB)
→ PullMessageService 暂停拉取该 Queue（实现背压）
```

这就是 Push Consumer 自动背压的核心机制——不是真正意义上的流控，而是通过飞行窗口大小来节流。

---

## 🏗️ 架构拆解

### 三种消费模式全景图

> 详见 [diagrams/consumer-modes.mmd](diagrams/consumer-modes.mmd)

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Broker CommitLog                            │
│  Queue0: [msg0][msg1][msg2][msg3][msg4]...                          │
│  Queue1: [msg5][msg6][msg7]...                                      │
└──────────┬────────────────────┬───────────────────────┬────────────┘
           │                    │                        │
           ▼                    ▼                        ▼
   ┌───────────────┐  ┌─────────────────┐  ┌─────────────────────┐
   │ Push Consumer │  │ Pull Consumer   │  │ LitePull Consumer   │
   │               │  │   (废弃)        │  │                     │
   │ 长轮询拉取     │  │ 用户手动 pull() │  │ 后台拉取+poll() API │
   │    ↓          │  │    ↓           │  │    ↓                │
   │ ProcessQueue  │  │ 用户管 Offset   │  │ 内部 Buffer         │
   │    ↓          │  │               │  │    ↓                │
   │ 线程池投递     │  │               │  │  consumer.poll()    │
   │    ↓          │  │               │  │    ↓                │
   │ Listener回调  │  │               │  │ 用户代码处理         │
   └───────────────┘  └─────────────────┘  └─────────────────────┘
```

### Push Consumer 内部时序

> 详见 [diagrams/push-internals.mmd](diagrams/push-internals.mmd)

Push Consumer 启动后的核心工作流：

```
启动序列：
  DefaultMQPushConsumerImpl.start()
    ├─ rebalanceImpl.doRebalance()        # 1. 与其他 Consumer 协商，分配 Queue
    ├─ pullMessageService.start()         # 2. 启动拉取线程（单线程循环）
    └─ consumeMessageService.start()      # 3. 启动消费线程池

拉取循环（单线程，串行处理 PullRequest 队列）：
  while(true) {
    PullRequest req = pullRequestQueue.take();  # 阻塞等待
    pullMessage(req);                           # 向 Broker 发起拉取
  }

Broker 侧长轮询（PullMessageProcessor）：
  if (无消息) {
    PullRequest 放入 HoldRequestQueue（挂起）
    15秒超时 or 新消息到达时唤醒
    返回 PULL_NOT_FOUND
  }
  if (有消息) {
    直接返回消息列表
  }
```

### Push Consumer 源码骨架伪代码

```java
// Push Consumer骨架 (~DefaultMQPushConsumerImpl)
class PushConsumerImpl {
    Map<MQ, ProcessQueue> processQueueTable;  // 消费状态

    void start() {
        rebalanceImpl.doRebalance();  // 1. 负载均衡，分配队列
        pullMessageService.start();   // 2. 启动拉取线程
    }

    void pullMessage(PullRequest req) {
        broker.pull(req.mq, req.offset, batchSize);  // 3. 向Broker拉取
        // Broker侧：没消息时挂起 holdTimeoutMillis=15s (长轮询)
        onSuccess(msgs) {
            processQueue.put(msgs);         // 4. 放入ProcessQueue
            consumeExecutor.submit(task);   // 5. 提交消费任务
            schedulePull(nextRequest);      // 6. 递归拉取
        }
    }

    void consumeTask() {
        listener.consumeMessage(msgs);   // 7. 用户回调
        updateOffset(msgs.last.offset);  // 8. 提交位点
    }
}
```

### 关键参数速查表

| 参数 | 默认值 | 作用 |
|------|--------|------|
| `consumeThreadMin` | 20 | 消费线程池最小线程数 |
| `consumeThreadMax` | 20 | 消费线程池最大线程数 |
| `pullBatchSize` | 32 | 每次 Pull 最多拉取消息数 |
| `consumeMessageBatchMaxSize` | 1 | 每次回调 Listener 的消息数（并发模式） |
| `pullThresholdForQueue` | 1000 | ProcessQueue 中最大飞行消息数（背压阈值） |
| `pullThresholdSizeForQueue` | 100 MB | ProcessQueue 最大飞行字节数 |
| `consumeConcurrentlyMaxSpan` | 2000 | 并发消费最大 Offset 跨度（防止位点空洞） |
| `brokerSuspendMaxTimeMillis` | 20000 ms | Broker 挂起 Pull 请求的最长时间 |
| `consumerTimeoutMillisWhenSuspend` | 30000 ms | Consumer 等待 Broker 挂起响应的超时 |

### 源码坐标

深入学习可直接阅读以下源码文件：

| 文件 | 说明 |
|------|------|
| `client/src/main/java/org/apache/rocketmq/client/consumer/DefaultMQPushConsumer.java` | Push Consumer 用户 API 入口，门面类 |
| `client/src/main/java/org/apache/rocketmq/client/impl/consumer/DefaultMQPushConsumerImpl.java` | Push Consumer 核心实现，含 start/shutdown/rebalance 逻辑 |
| `client/src/main/java/org/apache/rocketmq/client/consumer/DefaultLitePullConsumer.java` | LitePull Consumer 用户 API 入口 |
| `client/src/main/java/org/apache/rocketmq/client/impl/consumer/PullMessageService.java` | 拉取线程，维护 PullRequest 队列，核心拉取循环 |
| `broker/src/main/java/org/apache/rocketmq/broker/processor/PullMessageProcessor.java` | Broker 侧处理 Pull 请求，实现长轮询挂起逻辑 |

**阅读路线建议**：

```
PullMessageService.run()                        # 拉取循环入口
  → DefaultMQPushConsumerImpl.pullMessage()     # 触发具体 Pull
    → PullAPIWrapper.pullKernelImpl()           # 构造网络请求
      → PullMessageProcessor.processRequest()  # Broker 侧处理
        → PullRequestHoldService.suspendPullRequest()  # 长轮询挂起
```

### Rebalance 机制简述

Rebalance（负载均衡）是 Consumer 客户端自治的核心机制：

```
触发时机：
  1. Consumer 启动时
  2. Consumer 下线时（心跳超时）
  3. Topic Queue 数量变化时
  4. 定时触发（默认每 20s）

分配算法（默认 AllocateMessageQueueAveragely）：
  所有 Consumer 实例排序，Queue 排序
  按 round-robin 平均分配

示例（4 Queue，3 Consumer）：
  Consumer-0: Queue-0, Queue-3
  Consumer-1: Queue-1
  Consumer-2: Queue-2
```

---

## 🧪 Demo 演练

### 环境准备

```bash
# 确认 RocketMQ 已启动
curl -s http://localhost:9876 || echo "NameServer 未启动"

# 查看 Broker 状态
$ROCKETMQ_HOME/bin/mqadmin clusterList -n localhost:9876
```

### 步骤 1：编译 Demo

```bash
cd /Users/yuliang/Documents/rocketmq/docs/learning/lesson-08/demo
mvn compile -q
```

### 步骤 2：运行 PushConsumerDemo

```bash
mvn exec:java -Dexec.mainClass="demo.PushConsumerDemo"
```

**观察点**：
- 消息发送的 `msgId` 和 `offset` 输出
- 并发消费中不同 `Thread-ConsumeMessageThread_N` 交替出现（多线程无序）
- 顺序消费中同一 `Queue` 的消息严格按 offset 递增

**预期输出片段**：

```
Sent: msgId=7F000001... offset=0
Sent: msgId=7F000001... offset=1
...
=== 演示1: 并发消费(MessageListenerConcurrently) ===
Push Consumer (Concurrent) 已启动，等待消费...
[Thread-ConsumeMessageThread_1] 消费消息: msgId=... body=Hello RocketMQ #3 queueId=0 offset=3
[Thread-ConsumeMessageThread_3] 消费消息: msgId=... body=Hello RocketMQ #0 queueId=0 offset=0
[Thread-ConsumeMessageThread_2] 消费消息: msgId=... body=Hello RocketMQ #5 queueId=1 offset=1
共消费 10 条消息
=== 演示2: 顺序消费(MessageListenerOrderly) ===
[顺序消费-Queue0] body=Hello RocketMQ #0 offset=0
[顺序消费-Queue0] body=Hello RocketMQ #4 offset=4
[顺序消费-Queue1] body=Hello RocketMQ #1 offset=1
```

### 步骤 3：运行 PullConsumerDemo（对比学习）

```bash
mvn exec:java -Dexec.mainClass="demo.PullConsumerDemo"
```

**观察点**：
- 代码中手动维护 `offsetTable`
- 需要显式调用 `updateConsumeOffset` 持久化
- 第 2、3 轮 Status=`NO_NEW_MSG`，返回空

**预期输出片段**：

```
Topic LessonTopic 的Queue列表: [MessageQueue [topic=LessonTopic, brokerName=broker-a, queueId=0], ...]
Queue: ..., 起始Offset: 0
=== 第 1 轮拉取 ===
Queue=0 Status=FOUND 消息数=10 nextOffset=10
  消息: body=Hello RocketMQ #0 offset=0
  ...
=== 第 2 轮拉取 ===
Queue=0 Status=NO_NEW_MSG 消息数=0 nextOffset=10
[总结] Pull Consumer需要手动管理Offset，代码复杂
```

### 步骤 4：运行 LitePullConsumerDemo

```bash
mvn exec:java -Dexec.mainClass="demo.LitePullConsumerDemo"
```

**观察点**：
- Subscribe 模式：框架自动分配 Queue，poll() 返回消息列表
- Assign 模式：`seekToBegin()` 后从 offset=0 重新消费同一 Queue
- 自动提交 Offset（默认 autoCommit=true）

**预期输出片段**：

```
=== 演示1: Subscribe模式 (自动负载均衡) ===
LitePull Consumer (Subscribe) 已启动
[Subscribe] 消费: body=Hello RocketMQ #0 queueId=0 offset=0
[Subscribe] 消费: body=Hello RocketMQ #4 queueId=0 offset=4
...
Subscribe模式共消费: 10 条

=== 演示2: Assign模式 (手动指定Queue) ===
可用Queue: [MessageQueue [topic=LessonTopic, brokerName=broker-a, queueId=0], ...]
已Assign Queue: MessageQueue [topic=LessonTopic, brokerName=broker-a, queueId=0]，从头开始消费
[Assign] Queue=0 offset=0 body=Hello RocketMQ #0
[Assign] Queue=0 offset=4 body=Hello RocketMQ #4
Assign模式共消费: 3 条
```

### 步骤 5：观察 Broker 端长轮询（进阶）

```bash
# 修改 PushConsumerDemo 中 TOPIC 为一个没有消息的 Topic
# 观察 Broker 日志中的 HoldRequestThread 活动

tail -f $ROCKETMQ_HOME/logs/rocketmqlogs/broker.log | grep -i "hold\|suspend\|long"
```

---

## 🧠 架构师 3 问 · 附参考答案

### Q1：Push Consumer 和 LitePull Consumer 底层都是"拉"，为什么还叫 Push？它们的核心区别是什么？

<details>
<summary>点击展开参考答案</summary>

**为什么叫 Push？**

Push 是 **API 语义**（用户视角），不是**传输协议**（网络视角）。

从用户代码角度看：
- Push Consumer：你注册一个 `MessageListener`，消息"推"进你的回调方法，你没有主动权
- LitePull Consumer：你主动调用 `consumer.poll()`，你决定何时取、取多少

从网络传输角度看：
- 两者都是 Consumer 向 Broker 发起 TCP 连接并发送 Pull 请求
- Broker 不会主动建立连接推送消息（因为 Broker 无法穿越 NAT/防火墙）

**核心区别**：

| 维度 | Push Consumer | LitePull Consumer |
|------|-------------|-------------------|
| 拉取驱动者 | 框架内部 PullMessageService（用户无感知） | 用户代码调用 poll() |
| 消费驱动者 | 框架线程池自动投递到 Listener | 用户代码处理 poll() 返回值 |
| 背压控制 | 框架通过 ProcessQueue 大小自动节流 | 用户完全控制（poll 多快就消费多快） |
| Offset 管理 | 框架自动（可配置提交间隔） | 框架自动，但用户可手动 commitSync() |
| 适用场景 | 高吞吐普通业务消费 | 流处理、精确 offset 管理、历史数据回放 |

**选择标准**：
- 需要背压控制、流处理或精确 offset 管理时 → **LitePull**
- 需要简单高效的业务消费，不关心细节 → **Push**

</details>

---

### Q2：Push Consumer 的消费位点（Offset）是如何保证不丢不重的？如果消费中途 JVM 崩溃会怎样？

<details>
<summary>点击展开参考答案</summary>

**Offset 提交机制**：

```
消费完成
  ↓
consumeMessage() 返回 CONSUME_SUCCESS
  ↓
ConsumeMessageConcurrentlyService.processConsumeResult()
  ↓
更新本地 offsetStore（内存中的 ConcurrentHashMap）
  ↓
定时任务（默认每 5s）→ 持久化到 Broker
  OR
Consumer.shutdown() → 立即持久化到 Broker
```

**关键点**：位点**不是实时持久化**的，有最多 5 秒的窗口期。

**JVM 崩溃场景分析**：

```
时间线：
t=0s  消费第 1 条消息（offset=100）成功
t=1s  消费第 2 条消息（offset=101）成功
t=3s  消费第 3 条消息（offset=102）成功
t=4s  JVM OOM，进程崩溃
t=5s  （原定此时持久化 Offset=103 到 Broker，但崩溃了）
      Broker 上记录的 Offset 仍为上次持久化的值，假设为 offset=100

t=10s 重启 Consumer
      从 Broker 拉取 Offset = 100 开始消费
      → 消息 offset=100, 101, 102 被重复消费 ✗
```

**结论**：
1. 正常情况：崩溃后最多重复消费最近 5 秒内的消息
2. 消费次数保证：**至少一次（At-Least-Once）**，不保证恰好一次
3. 业务侧必须做**幂等处理**（如：数据库唯一索引、Redis 去重）

**如何趋近精确一次（Exactly-Once）**：
- 方案 1：消费成功后立即调用 `consumer.getOffsetStore().persist(mq)` 同步刷盘（性能损耗）
- 方案 2：使用**事务消息** + 本地事务表，将消费和业务操作合并为原子操作
- 方案 3：LitePull Consumer 关闭 autoCommit，业务处理成功后调用 `consumer.commitSync()`

</details>

---

### Q3：一个 Consumer Group 有 10 个实例，Topic 有 8 个 Queue，如何分配？新增一个实例到 11 个时会发生什么？

<details>
<summary>点击展开参考答案</summary>

**初始状态（10 实例 vs 8 Queue）**：

默认分配策略：`AllocateMessageQueueAveragely`（平均分配）

```
Queue 排序：[Q0, Q1, Q2, Q3, Q4, Q5, Q6, Q7]
Consumer 排序（按 clientId 字典序）：[C0, C1, C2, C3, C4, C5, C6, C7, C8, C9]

分配结果：
  C0 → Q0    C1 → Q1    C2 → Q2    C3 → Q3
  C4 → Q4    C5 → Q5    C6 → Q6    C7 → Q7
  C8 → 空闲  C9 → 空闲
```

**结论 1**：Queue 数（8）< Consumer 数（10），有 2 个 Consumer 永远空闲，是资源浪费。

**新增到 11 个实例时**：

```
触发时机：C10 加入，向 Broker 发送心跳，Broker 通知所有 Consumer 进行 Rebalance
触发时长：默认 30s 内完成 Rebalance（Rebalance 定时任务间隔 20s + 网络延迟）

新分配结果：
  C0 → Q0    C1 → Q1    C2 → Q2    C3 → Q3
  C4 → Q4    C5 → Q5    C6 → Q6    C7 → Q7
  C8 → 空闲  C9 → 空闲  C10 → 空闲
```

**结论 2**：
- Queue 数是**消费并发度的天花板**，超过 Queue 数的 Consumer 实例永远空闲
- 扩容 Consumer 实例时必须**同步扩 Queue 数**才能获得真正的并行度提升
- Queue 数需要在 Topic 创建时规划好（修改现有 Topic 的 Queue 数需要重启才生效）

**实战建议**：
```bash
# 创建 Topic 时预留足够的 Queue 数
$ROCKETMQ_HOME/bin/mqadmin updateTopic \
  -n localhost:9876 \
  -b localhost:10911 \
  -t LessonTopic \
  -r 16 \   # 读队列数
  -w 16     # 写队列数（=读队列数，避免消息路由问题）
```

</details>

---

## 💎 架构师思维升华

在理解技术细节之后，将其升华为可以指导设计决策的思维定律：

---

### 定律 1：Push 是 Push API，不是 Push 协议——底层永远是 Broker 应答式长轮询

**含义**：任何时候看到"消息推送"，要问：是谁建立的连接？谁发起的请求？  
RocketMQ 的 Push Consumer 是 Consumer 侧发起 HTTP-like 的长轮询，Broker 在有消息时"应答"，而不是 Broker 主动推。  
这解释了为什么 Broker 重启后 Consumer 能自动恢复消费——因为连接由 Consumer 持有，Consumer 会重连。

**设计影响**：在评估消息中间件时，区分"Push API"和"Push Protocol"，前者底层仍是 Pull，后者（如 MQTT）才是真正的服务器推。

---

### 定律 2：ProcessQueue 是消费的飞行窗口，窗口满了自动背压

**含义**：Push Consumer 的背压不是靠 TCP 流控，而是靠 ProcessQueue 的消息数上限（默认 1000 条）。  
当 ProcessQueue 积压过多，PullMessageService 会暂停拉取该 Queue，等消费线程消化后再继续。

**设计影响**：消费变慢不会导致内存无限增长，但会导致 Broker 端该 Consumer 的消费进度（ConsumerOffset）停滞。  
如果积压超过 Broker 消息保留时间，旧消息会被删除，导致**消息丢失**——这是消费积压最严重的后果。

---

### 定律 3：Queue 数量是消费并发度的天花板，提前规划

**含义**：无论启动多少个 Consumer 实例，实际并发消费线程数受 Queue 数限制。  
Queue 是消息的物理分区，比 Consumer 实例更底层。

**设计影响**：高峰期 QPS 目标 / 单机消费 TPS = 最少需要的 Queue 数。  
例如：目标 10000 QPS，单机消费 TPS = 500，最少需要 20 个 Queue。  
**Queue 数不足是比 Consumer 实例不足更根本的瓶颈**，且扩 Queue 比扩实例更麻烦。

---

### 定律 4：位点提交 ≠ 消费完成，5s 提交窗口内崩溃必然重复

**含义**：`ConsumeConcurrentlyStatus.CONSUME_SUCCESS` 返回后，消息已"逻辑消费"，但 Offset 尚未持久化到 Broker。  
5 秒内的崩溃会导致这批消息被重新消费。

**设计影响**：消费幂等不是可选的最佳实践，而是**必选的架构约束**。  
任何写操作型消费（扣减库存、转账）必须有幂等保障（唯一键、乐观锁、状态机）。

---

### 定律 5：LitePull = Kafka Consumer 的 RocketMQ 版，流处理场景首选

**含义**：如果你的团队有 Kafka 使用经验，LitePull Consumer 的 poll() + assign() + seek() API 几乎是直接迁移的。  
且 LitePull 支持更细粒度的 Offset 控制和手动提交，适合流处理框架集成（如 Flink、自研流框架）。

**设计影响**：
- 数据分析/ETL 管道 → LitePull + Assign 模式
- 微服务事件消费 → Push Consumer
- 需要 Exactly-Once → LitePull + 手动 commitSync + 本地事务

---

### 一张图总结决策树

```
需要消费 RocketMQ 消息
         │
         ▼
是否需要精确控制消费时机/Offset？
   │              │
  否              是
   │              │
   ▼              ▼
Push Consumer  LitePull Consumer
（注册Listener  │
 简单高效）    是否需要指定特定Queue？
                │              │
               否              是
                │              │
                ▼              ▼
           Subscribe模式   Assign模式
           （自动分配      （手动指定Queue，
            类似Push）      可seekToBegin回放）
```

---

## 📚 延伸阅读

### 官方文档

| 资源 | 链接 | 说明 |
|------|------|------|
| RocketMQ 消费者文档 | https://rocketmq.apache.org/zh/docs/4.x/consumer/01concept1 | 消费者基础概念 |
| LitePullConsumer 设计文档 | https://github.com/apache/rocketmq/wiki | 官方 Wiki |
| RocketMQ 最佳实践 | https://rocketmq.apache.org/zh/docs/bestPractice/06FAQ | FAQ 和最佳实践 |

### 核心源码文件（推荐阅读顺序）

```
1. DefaultMQPushConsumer.java          # API 入口，了解可配置参数
2. DefaultMQPushConsumerImpl.java      # 核心实现，重点看 start() 和 pullMessage()
3. PullMessageService.java             # 拉取循环，理解长轮询发起侧
4. ProcessQueue.java                   # 飞行窗口，理解背压和位点提交
5. RebalanceImpl.java                  # 负载均衡，理解 Queue 分配算法
6. PullMessageProcessor.java           # Broker 侧，理解长轮询挂起和唤醒
7. DefaultLitePullConsumer.java        # LitePull API，对比 Push 的差异
```

### 相关 RIP（RocketMQ Improvement Proposal）

| RIP | 主题 | 状态 |
|-----|------|------|
| RIP-5 | LitePull Consumer | 已合并（4.6.0） |
| RIP-28 | Consumer Client Refactoring | 已合并（5.0） |
| RIP-62 | SimpleConsumer API | 已合并（5.0） |

### 进阶主题（本系列后续讲次）

| 讲次 | 主题 | 关联知识点 |
|------|------|-----------|
| 第 09 讲 | 消费幂等设计 | Q2 答案的深度实现 |
| 第 10 讲 | 消费积压监控与治理 | ProcessQueue 背压的运维视角 |
| 第 11 讲 | 顺序消息原理 | MessageListenerOrderly 的锁机制 |
| 第 15 讲 | Rebalance 原理与优化 | Q3 答案的深度实现 |
| 第 20 讲 | 消息轨迹与消费追踪 | 消费链路全貌 |

### 思考练习

完成本讲后，尝试回答以下思考题（无标准答案，用于深化理解）：

1. **并发消费 vs 顺序消费的性能差距**：在同等硬件上，并发消费和顺序消费的 TPS 相差多少？主要瓶颈在哪里？

2. **消费线程数该怎么配置**：如果消费逻辑包含 100ms 的数据库写入，消费线程数配置为多少合适？（提示：Little's Law）

3. **Rebalance 期间会丢消息吗**：Rebalance 触发时，正在消费中的消息会怎样？已拉取但未消费的消息会怎样？

4. **LitePull 的 autoCommit 和 Kafka 的区别**：两者都有 autoCommit，机制是否一样？在消费失败时行为有何不同？

5. **跨 DC 消费方案**：如果 Broker 部署在上海，Consumer 部署在北京，长轮询的延迟如何影响消费 TPS？应该怎么优化？

---

*本讲到此结束。如有疑问，欢迎在 [RocketMQ 社区](https://github.com/apache/rocketmq/discussions) 提问。*

*下一讲：第 09 讲 - 消费幂等：如何优雅地处理重复消息*
