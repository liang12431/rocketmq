# 第 01 讲 · 为什么需要消息中间件：从单体到异步解耦

> 阶段一 · 入门与全局观 · 1/10
> 源码基线：`apache/rocketmq`（本仓库）

---

## 🎯 学习目标（学完要能做到的三件事）

1. 能用一句话向非技术同事解释"MQ 解决什么问题"。
2. 能说出 MQ 带来的三大价值：**解耦 / 异步 / 削峰**，各举一个生产场景，并**同时说出三大代价**。
3. 能跑通 Demo，观察到"同步强耦合 vs MQ 异步"的行为差异。

---

## 🧭 抽象心象：MQ 是"快递驿站"

想象你要寄 100 个包裹：

- **没有驿站（同步调用）**：你必须亲手把每个包裹交到每个收件人手上。收件人不在家你就得等。一个收件人出事，整条路全堵。
- **有了驿站（MQ）**：你把包裹全扔进驿站就走，驿站按收件人分拣、通知、重试。你（生产者）和收件人（消费者）从此**时间解耦、空间解耦、故障解耦**。

### 把 MQ 抽象成一个数据结构

> 一句话定义：**MQ 是一个"持久化的、可重放的、可多订阅的分布式队列"**。

```
MQ ≈ 分布式版的 BlockingQueue
     + 持久化（断电不丢）
     + 多消费者独立游标（一条消息可以被多个组各消费一次）
     + 可重放（只要没过期，可以从任意 offset 再读）
     + 可扩容（队列能水平切分到多台机器）
```

**架构师习惯**：遇到复杂系统，先把它抽象成一个你最熟悉的数据结构，再一层层往上加特性。这招在后续讲 CommitLog、ConsumeQueue 时会反复用。

### 三大价值 vs 三大代价（一枚硬币的两面）

| 价值 | 本质 | 代价 |
| --- | --- | --- |
| 解耦 | 发送方不感知接收方 | 调用链不再显式，排障靠 trace |
| 异步 | 发送方不等处理完 | 结果由"强一致"变"最终一致" |
| 削峰 | Broker 吸收突发 | 业务要容忍消费延迟，系统新增一个关键依赖 |

> **架构师口诀**：任何架构收益，必定以另一种代价偿还。引入 MQ 前先问："我能接受最终一致吗？我的监控能看见消息吗？"

---

## 🏗️ 架构拆解

### 同步 vs 异步对比图

```mermaid
flowchart LR
    subgraph 同步调用[同步调用 - 强耦合]
        A1[下单服务] -->|HTTP| B1[库存服务]
        A1 -->|HTTP| C1[积分服务]
        A1 -->|HTTP| D1[短信服务]
    end

    subgraph 异步解耦[引入 MQ - 弱耦合]
        A2[下单服务] -->|send| MQ[(RocketMQ Broker)]
        MQ -->|subscribe| B2[库存服务]
        MQ -->|subscribe| C2[积分服务]
        MQ -->|subscribe| D2[短信服务]
    end
```

### 一条消息的全景位置

```mermaid
flowchart LR
    P[Producer] -->|1.send| B[Broker]
    B -->|2.persist| Disk[(CommitLog)]
    NS[NameServer] <-.route.-> P
    NS <-.register.-> B
    NS <-.route.-> C
    B -->|3.deliver| C[Consumer]
```

### 源码本质：把几千行代码"抽象成 30 行伪代码"

> 学开源项目**不是逐行读源码**，而是先把它**压缩成一段你能背下来的伪代码**，再去对照真实代码看它多做了什么。下面是 RocketMQ "发送一条消息"的本质骨架：

```java
// Producer 侧
SendResult send(Message msg) {
    // 1. 从本地缓存拿 topic 的路由；没有就问 NameServer
    TopicRouteData route = routeCache.getOrLoad(msg.topic, () -> nameServer.query(msg.topic));

    // 2. 选一个队列（轮询 / 规避故障 Broker / 自定义策略）
    MessageQueue mq = queueSelector.pick(route.queues);

    // 3. 通过 Netty 把 RemotingCommand 发到对应 Broker
    return remotingClient.invokeSync(mq.broker, buildSendCmd(msg));
}

// Broker 侧
PutMessageResult putMessage(Message msg) {
    acquirePutLock();                       // 写入串行化（自旋锁或 ReentrantLock）
    try {
        MappedFile file = commitLog.getLastMappedFile();   // mmap 的文件
        file.appendMessage(encode(msg));                   // 顺序追加
        flushService.wakeup();                             // 异步/同步刷盘
        haService.notify();                                // 主从复制
    } finally { releasePutLock(); }
    return SUCCESS;
}

// 后台异步：CommitLog → ConsumeQueue / IndexFile 分发
loop {
    entry = commitLog.readNext();
    consumeQueue.append(entry.topic, entry.queueId, entry.offset);
    indexFile.put(entry.key, entry.offset);
}

// Consumer 侧（长轮询）
loop {
    PullResult r = broker.pull(topic, queueId, offset, timeout=30s);
    listener.consume(r.messages);
    offsetStore.update(r.nextOffset);    // 本地先存，定时上报 Broker
}
```

**抽象出来看本质**：RocketMQ = **顺序写 mmap 文件** + **后台建索引** + **长轮询拉取** + **轻量路由中心**。
后面 100 讲做的所有事，都是在给这 30 行加细节：选队列算法、刷盘策略、复制协议、索引结构、过滤器、事务、定时、分层存储……

### 源码坐标（本讲先建立"地图感"）

| 概念 | 对应源码位置 |
| --- | --- |
| Producer API | `client/.../producer/DefaultMQProducer.java` |
| Consumer API | `client/.../consumer/DefaultMQPushConsumer.java` |
| Broker 启动 | `broker/.../BrokerStartup.java` |
| NameServer 启动 | `namesrv/.../NamesrvStartup.java` |
| 存储入口 | `store/.../DefaultMessageStore.java` |
| 官方示例 | `example/src/main/java/org/apache/rocketmq/example/` |

---

## 🧪 Demo 演练

### 场景

"用户下单"触发：**扣库存 + 加积分 + 发短信**。两个版本对比：

- `SyncOrderDemo`：同步串行，总耗时 = 三者之和，任一失败全盘失败
- `AsyncOrderDemo`：通过 RocketMQ 异步，下单只管发消息

### 运行前提

```bash
nohup sh bin/mqnamesrv &
nohup sh bin/mqbroker -n localhost:9876 autoCreateTopicEnable=true &
sh bin/mqadmin clusterList -n localhost:9876
```

### 代码清单

见 `demo/` 目录：`SyncOrderDemo` / `AsyncOrderDemo` / `InventoryConsumer` / `PointsConsumer` / `SmsConsumer`，运行步骤见 `demo/README.md`。

### 预期观察

| 指标 | 同步版 | 异步版 |
| --- | --- | --- |
| 下单接口耗时 | ≈ 库存 + 积分 + 短信 | ≈ 一次 send RTT |
| 短信服务宕机 | 下单直接失败 | 下单成功，短信堆积待恢复 |
| 新增"风控服务" | 改下单代码 | 新增订阅者即可 |

---

## 🧠 架构师 3 问 · 附参考答案

### Q1：什么时候**不该**用 MQ？

**答**：下面任一条成立，就要重新审视是否引入 MQ。

1. **要求强一致 / 同步返回结果**：比如扣款后必须立刻告诉用户成功失败。MQ 天然是最终一致，硬套会把简单问题复杂化。
2. **超低延迟（P99 < 1ms 级）**：MQ 至少两跳（Producer→Broker→Consumer），刷盘、网络、调度都在增加延迟。
3. **调用链短、耦合弱、下游稳定**：本来一次 RPC 就能搞定，加 MQ 是过度设计。
4. **团队没有配套能力**：没有消息轨迹、没有堆积告警、没有死信处理流程，MQ 上线当天就是"黑盒"。
5. **消息语义极其复杂**（跨系统分布式事务、严格全局顺序）：此时要么用支持这些能力的 MQ（RocketMQ 事务消息/顺序消息），要么考虑 Saga/TCC 等方案，**而不是** 在应用层自己硬写。

**架构师思维**：**新组件的引入成本 = 学习成本 + 运维成本 + 故障半径**，三项之和常常超过它带来的收益。宁可先上"本地事件表 + 定时扫描"这类土办法，等真跑不动了再换 MQ。

---

### Q2：引入 MQ 后，数据一致性怎么保证？

**答**：把问题拆成三段，每段用一种模式兜底。

```mermaid
flowchart LR
    A[1. 生产端：不丢消息] --> B[2. Broker：不丢消息]
    B --> C[3. 消费端：不重不漏]
```

| 环节 | 风险 | 标准方案 |
| --- | --- | --- |
| **生产端** | 本地事务提交了，消息没发出去；或消息发了，本地事务回滚了 | **事务消息**（half → commit/rollback，73 讲详解）或**本地事件表**（业务库同事务写一张 events 表，后台扫表投递） |
| **Broker** | 机器宕机、磁盘损坏 | 同步刷盘 + 同步双写（或 DLedger/Controller 多副本，61-68 讲） |
| **消费端** | 消息至少一次投递，可能重复；消费失败怎么办 | **幂等消费**（业务主键 + 去重表 / Redis setnx）+ **重试队列 + 死信队列**（38 讲） |

**金句**：**MQ 只能保证 "at-least-once"**，"exactly-once" 是**生产端事务 + 消费端幂等**合力演出来的幻觉。任何宣称原生 exactly-once 的 MQ，看文档细则都会告诉你有约束条件。

---

### Q3：公司同时有 Kafka 和 RocketMQ，怎么划分使用边界？

**答**：用一个四维决策框架。

| 维度 | 更适合 Kafka | 更适合 RocketMQ |
| --- | --- | --- |
| 吞吐模式 | 超高吞吐、顺序写大批量（日志、埋点、CDC） | 中高吞吐 + 复杂业务语义 |
| 语义复杂度 | 简单"写—读"，消费者自己管 offset/重试 | 事务消息、定时消息、顺序消息、重试/死信内建 |
| 下游生态 | 大数据栈（Flink/Spark/Hive/ClickHouse） | 业务系统（订单/支付/履约） |
| 运维体感 | Broker 和 partition 强绑定，扩缩容要 reassign | Topic-Queue 模型更灵活，mqadmin 偏业务视角 |

**落地切分建议**：

- **Kafka 管"数据流"**：用户行为日志、MySQL binlog、指标流、AI 特征流。
- **RocketMQ 管"业务事件"**：订单创建、支付回调、履约状态、营销触达。
- **边界规则**：需要"定时/事务/顺序/死信"任意一条，走 RocketMQ；只追求吞吐、下游是计算引擎，走 Kafka。

**架构师思维**：**不要做"技术战争"**，要做"职责切分"。让同事清楚"**这种场景走这条路**"，比争哪个更好有用 100 倍。

---

## 💎 本讲的架构师思维升华

学完这一讲，请把下面 5 条放进你的"思维卡片盒"：

1. **抽象先行**：任何中间件先压缩成 30 行伪代码，再读源码。
2. **价值 = 代价**：每一个好处都在别处还利息，上线前先列代价清单。
3. **最终一致是常态**：分布式系统里"强一致"是特例，接受它才能走远。
4. **at-least-once + 幂等 = 工程上的 exactly-once**：这是分布式 MQ 的铁律。
5. **技术选型用"职责切分"代替"谁更强"**：让团队的认知负荷降下来。

---

## 📚 延伸阅读

- 官方文档：<https://rocketmq.apache.org/docs/>
- Jay Kreps · *The Log: What every software engineer should know about real-time data's unifying abstraction*
- 本仓库 `README.md` 顶部的架构总览
- 下一讲：**02 · RocketMQ 全景图**

> ✍️ 记录你的"顿悟时刻"：写在 `NOTES.md`。
