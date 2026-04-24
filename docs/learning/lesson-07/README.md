# 第 07 讲 · 第一个 Producer：同步 / 异步 / 单向发送

> 阶段一 · 入门与全局观 · 7/10
> 源码基线：`apache/rocketmq`（本仓库）

---

## 🎯 学习目标（学完要能做到的三件事）

1. 能用一句话说清楚同步、异步、单向三种发送模式的本质区别，并给出**具体的吞吐量数字参考**（不是"异步比同步快"，而是"单线程同步 ~1000 msg/s，异步可达 10 万+ msg/s，差距约 100 倍"）。
2. 能阅读 `DefaultMQProducerImpl.sendDefaultImpl()` 的源码，说出它调用链上每一步的职责：路由查询 → 队列选择 → 内核发送 → 网络层分发。
3. 能跑通三个 Demo，观察 SendResult 的各字段含义，并能回答"异步发送的回调在哪个线程执行"和"单向发送为什么没有 SendResult"。

---

## 🧭 抽象心象：Producer 是"分拣员 + 快递员"

### 生活类比

想象你是一家电商仓库的发货员，要把包裹交给快递公司（Broker）：

- **同步发送**：你亲手把包裹递给快递员，**等他在面单上签字确认**后才去取下一个包裹。确认度最高，但你每次都得等。
- **异步发送**：你把包裹放在传送带上就走，快递员签完字后**打电话（回调）通知你**。你可以同时处理很多包裹，但得有个电话（SendCallback）。
- **单向发送**：你把包裹扔进邮筒就走，**不期待任何回执**。适合不重要的信件（日志、埋点），偶尔丢一封无所谓。

### 把 Producer 发送流程抽象成已知数据结构

```
Producer.send(msg, mode) ≈

    1. 路由缓存查询（本地 HashMap<Topic, TopicPublishInfo>）
       └─ 缓存未命中 → 远程查 NameServer（HTTP-like RPC）→ 写缓存

    2. 队列选择（round-robin index % queueCount，可定制）
       └─ sendLatencyFaultEnable=true 时跳过近期超时的 Broker

    3. 发送分发（switch-case on CommunicationMode）
       ├─ SYNC   → 阻塞等待  ResponseFuture.waitResponse(timeout)
       ├─ ASYNC  → 注册      ResponseFuture + callback，立即返回
       └─ ONEWAY → channel.writeAndFlush()，不注册任何 Future

    4. 重试（仅 SYNC 和 ASYNC）
       └─ 选下一个队列（绕开上次失败的 Broker）重试
```

**架构师习惯**：永远先问"这个组件对外暴露了几个操作？每个操作的语义是什么？"三种发送模式就是 Producer 对外暴露的三种"确认语义"，而不只是三个方法调用。

---

## 🏗️ 架构拆解

### 三种发送模式时序图

参见 [`diagrams/send-modes.mmd`](diagrams/send-modes.mmd)

```mermaid
sequenceDiagram
    autonumber
    participant P1 as Producer
    participant B1 as Broker

    Note over P1,B1: 同步发送 Sync — 阻塞等待 ACK
    P1->>+B1: SendMessage (SYNC)
    Note right of B1: 写入 CommitLog
    B1-->>-P1: SendResult (ACK)
    Note left of P1: ✅ 阻塞返回，latency ≈ RTT + 刷盘

    Note over P1,B1: 异步发送 Async — 立即返回，回调通知
    P1->>B1: SendMessage (ASYNC)
    Note left of P1: 🚀 立即返回，主线程继续
    B1-->>P1: 回调 onSuccess / onException

    Note over P1,B1: 单向发送 Oneway — fire-and-forget
    P1-)B1: SendMessage (ONEWAY)
    Note left of P1: 🔥 不等任何响应
```

### Producer 内部调用链图

参见 [`diagrams/producer-internals.mmd`](diagrams/producer-internals.mmd)

```
DefaultMQProducer.send(msg)
  → DefaultMQProducerImpl.sendDefaultImpl(msg, mode, callback, timeout)
    → tryToFindTopicPublishInfo(topic)      // 路由：本地缓存 or NameServer
    → selectOneMessageQueue(topicInfo, ...)  // 队列选择：轮询 + 故障规避
    → sendKernelImpl(msg, mq, mode, ...)    // 内核发送
      → MQClientAPIImpl.sendMessage(...)    // 组装请求
        → NettyRemotingClient              // 网络层
            .invokeSync()                  // SYNC
            .invokeAsync()                 // ASYNC
            .invokeOneway()               // ONEWAY
```

### 源码本质：把几千行代码"压缩成 30 行伪代码"

```java
// ① DefaultMQProducerImpl.sendDefaultImpl() 核心骨架
// 源码坐标: client/src/main/java/org/apache/rocketmq/client/impl/producer/DefaultMQProducerImpl.java
SendResult sendDefaultImpl(Message msg, CommunicationMode mode, SendCallback callback, long timeout) {
    // 最外层重试循环（SYNC 重试 retryTimesWhenSendFailed 次，默认 2）
    for (int times = 0; times < timesTotal; times++) {
        TopicPublishInfo topicPublishInfo = tryToFindTopicPublishInfo(msg.getTopic());
        // 选队列：ThreadLocal 轮询 index，可规避上次超时的 Broker
        MessageQueue mq = selectOneMessageQueue(topicPublishInfo, lastBrokerName);
        // 实际发送
        sendResult = sendKernelImpl(msg, mq, mode, callback, topicPublishInfo, timeout);
        if (sendResult.getSendStatus() == SendStatus.SEND_OK) break;
    }
    return sendResult;
}

// ② sendKernelImpl() 骨架
// 源码坐标: client/src/main/java/org/apache/rocketmq/client/impl/producer/DefaultMQProducerImpl.java
SendResult sendKernelImpl(Message msg, MessageQueue mq, CommunicationMode mode, SendCallback callback, ...) {
    String brokerAddr = mQClientFactory.findBrokerAddressInPublish(mq.getBrokerName());
    // 压缩（body > 4KB 时 ZLIB），构造 Header
    SendMessageRequestHeader header = buildSendMessageRequestHeader(msg, mq, context);
    switch (mode) {
        case SYNC:   return mQClientAPIImpl.sendMessage(brokerAddr, ..., SYNC,   null,         timeout);
        case ASYNC:  mQClientAPIImpl.sendMessage(brokerAddr, ...,         ASYNC,  sendCallback, timeout); break;
        case ONEWAY: mQClientAPIImpl.sendMessage(brokerAddr, ...,         ONEWAY, null,         timeout); break;
    }
    return null;
}

// ③ MQClientAPIImpl.sendMessage() 骨架
// 源码坐标: client/src/main/java/org/apache/rocketmq/client/impl/MQClientAPIImpl.java
SendResult sendMessage(String addr, RemotingCommand request, CommunicationMode mode, SendCallback callback, ...) {
    switch (mode) {
        case SYNC:   RemotingCommand resp = remotingClient.invokeSync(addr, request, timeout);
                     return processSendResponse(addr, msg, resp, addr);
        case ASYNC:  remotingClient.invokeAsync(addr, request, timeout, new InvokeCallback() {
                         public void operationComplete(ResponseFuture future) {
                             SendResult result = processSendResponse(..., future.getResponseCommand(), ...);
                             callback.onSuccess(result);  // 用户回调，在 I/O 线程！
                         }
                     }); break;
        case ONEWAY: remotingClient.invokeOneway(addr, request, timeout); break;
    }
}

// ④ NettyRemotingClient 底层骨架
// 源码坐标: remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyRemotingClient.java
invokeSync(addr, request, timeout):
    ResponseFuture future = new ResponseFuture(channel, opaque, timeout, null, null);
    channel.writeAndFlush(request);
    RemotingCommand response = future.waitResponse(timeout);  // ← 阻塞点
    return response;

invokeAsync(addr, request, timeout, callback):
    ResponseFuture future = new ResponseFuture(channel, opaque, timeout, callback, semaphore);
    channel.writeAndFlush(request);
    // 立即返回。Netty I/O 线程收到响应后调用 future.executeInvokeCallback()

invokeOneway(addr, request, timeout):
    request.markOnewayRPC();       // 设置标志位，Broker 收到后不发响应
    channel.writeAndFlush(request); // 不创建 ResponseFuture，不等待任何结果
```

**核心洞察**：三种模式的区别本质上只在一行代码：
- SYNC → `future.waitResponse(timeout)` 有阻塞
- ASYNC → `channel.writeAndFlush()` 后注册 callback
- ONEWAY → `channel.writeAndFlush()` 后什么都不做

### 源码坐标

| 概念 | 源码位置 |
|------|----------|
| Producer 门面 API | `client/src/main/java/org/apache/rocketmq/client/producer/DefaultMQProducer.java` |
| Producer 实现（核心） | `client/src/main/java/org/apache/rocketmq/client/impl/producer/DefaultMQProducerImpl.java` |
| 重点方法 | `sendDefaultImpl()` 约 L400 / `sendKernelImpl()` 约 L700 |
| 网络层 API | `client/src/main/java/org/apache/rocketmq/client/impl/MQClientAPIImpl.java` |
| Netty 客户端 | `remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyRemotingClient.java` |
| 官方示例 | `example/src/main/java/org/apache/rocketmq/example/simple/Producer.java` |
| SendResult 定义 | `client/src/main/java/org/apache/rocketmq/client/producer/SendResult.java` |
| CommunicationMode 枚举 | `client/src/main/java/org/apache/rocketmq/client/impl/CommunicationMode.java` |

---

## 🔍 深度解析

### 1. SendResult 的每个字段含义

```java
public class SendResult {
    private SendStatus sendStatus;   // 写入结果枚举
    private String msgId;            // 客户端生成，格式: IP + PID + 时间戳 + 计数器
    private MessageQueue messageQueue; // 实际写入的队列（brokerName + queueId）
    private long queueOffset;        // 在 ConsumeQueue 中的逻辑偏移（第几条消息）
    private String offsetMsgId;      // Broker 生成：BrokerIP:Port + CommitLog 物理偏移
    // ...
}
```

**SendStatus 枚举的四种值：**

| 状态 | 含义 | 建议处理方式 |
|------|------|-------------|
| `SEND_OK` | 写入成功（是否刷盘看 Broker 配置） | 正常流程 |
| `FLUSH_DISK_TIMEOUT` | 消息写入内存但刷盘超时 | 消息可能丢失，建议重发（幂等） |
| `FLUSH_SLAVE_TIMEOUT` | 主写入但从复制超时 | 主宕机可能丢失，建议重发 |
| `SLAVE_NOT_AVAILABLE` | 没有可用的从节点 | 运维告警，消息已在主节点 |

**msgId vs offsetMsgId 的关键区别：**

```
msgId       = ClientIP(4B) + PID(2B) + 时间戳(4B) + 计数器(4B) = 14B → hex 28位
            由 MessageClientIDSetter.setUniqID() 在 Producer 侧生成
            用途：消息轨迹查询（mqadmin queryMsgByKey -i msgId）

offsetMsgId = BrokerIP(4B) + BrokerPort(4B) + CommitLog物理偏移(8B) = 16B → hex 32位
            由 Broker 写入 CommitLog 时生成
            用途：精确定位消息在磁盘的位置（通过偏移量直接 mmap 读取）
```

### 2. 路由发现：Producer 如何知道往哪个 Broker 发？

```
第一次发送某个 Topic 时：
  1. tryToFindTopicPublishInfo() 发现本地 topicPublishInfoTable 无缓存
  2. 触发 updateTopicRouteInfoFromNameServer(topic)
  3. 向 NameServer 发送 GET_ROUTEINFO_BY_TOPIC 请求
  4. NameServer 返回 TopicRouteData（包含所有 Broker 地址和队列分布）
  5. Producer 将其转换为 TopicPublishInfo 缓存到 topicPublishInfoTable

后续发送：
  - 直接读缓存（ConcurrentHashMap 无锁读，极快）
  - 后台定时任务每 30 秒刷新一次路由（即使 Broker 下线，最多 30 秒发现）
  - 发送失败时立即触发路由刷新（不等 30 秒）
```

**关键配置**：`MQClientInstance.scheduledExecutorService` 中的定时路由刷新任务，间隔由 `pollNameServerInterval`（默认 30000ms）控制。

### 3. 队列选择：Producer 如何实现负载均衡？

```java
// selectOneMessageQueue() 的默认实现
// 源码: DefaultMQProducerImpl.java
public MessageQueue selectOneMessageQueue(TopicPublishInfo tpInfo, String lastBrokerName) {
    if (sendLatencyFaultEnable) {
        // 故障规避模式：跳过最近超时的 Broker
        // 使用 LatencyFaultToleranceImpl 记录每个 Broker 的最近延迟
        // 如果 Broker 最近有超时，将其从候选列表中排除一段时间
        return selectOneMessageQueueByFault(tpInfo, lastBrokerName);
    }
    // 默认：简单轮询（ThreadLocal AtomicInteger index % queueCount）
    return tpInfo.selectOneMessageQueue(lastBrokerName);
}
```

默认情况下（`sendLatencyFaultEnable=false`），选队列就是一个 `AtomicInteger` 递增然后取模，极其简单。

开启故障规避（推荐生产开启）：
```java
producer.setSendLatencyFaultEnable(true);
```

### 4. 重试机制详解

| 发送模式 | 重试配置 | 默认值 | 重试发生在 | 能否感知 |
|----------|----------|--------|----------|---------|
| 同步 SYNC | `retryTimesWhenSendFailed` | 2（共发 3 次） | 同一线程内循环 | ✅ 能（抛异常前已重试） |
| 异步 ASYNC | `retryTimesWhenSendAsyncFailed` | 2 | 回调线程中递归 | ✅ onException 前已重试 |
| 单向 ONEWAY | 无 | 0 | 不重试 | ❌ 不能 |

**重试带来的重复消息问题（面试高频）：**

```
场景：同步发送
Producer → Broker: 写入 CommitLog 成功
Broker   → Producer: 准备回 ACK，但网络超时
Producer: 以为发送失败 → 触发重试
Producer → Broker: 再次发送同一条消息
结果: Broker 有两条相同的消息！

解决方案（三选一，推荐第一种）：
  1. 消费端幂等（推荐）: 以 msgId 或业务唯一键作为去重键
     Redis: SET dedup:{msgId} 1 EX 86400 NX
     DB:    INSERT IGNORE / ON CONFLICT DO NOTHING
  2. 生产端设置 retryTimesWhenSendFailed=0，业务自己处理失败
  3. 事务消息（适合本地事务 + 消息发送需要原子性的场景）
```

### 5. Producer.start() 详解：为什么不能多次调用？

```java
// 源码: DefaultMQProducerImpl.start()
public void start() throws MQClientException {
    switch (this.serviceState) {
        case CREATE_JUST:
            this.serviceState = ServiceState.START_FAILED;
            // 1. 校验配置（producerGroup 不能是 "DEFAULT_PRODUCER"，会覆盖系统内部 Producer）
            this.checkConfig();
            // 2. 获取或创建 MQClientInstance（同一 JVM 内 clientId 相同则复用单例）
            //    clientId = IP + "@" + PID（同机器同进程共享一个 MQClientInstance）
            this.mQClientFactory = MQClientManager.getInstance()
                .getOrCreateMQClientInstance(this.defaultMQProducer, rpcHook);
            // 3. 注册当前 Producer 到 MQClientInstance
            boolean registerOK = mQClientFactory.registerProducer(this.producerGroup, this);
            // 4. 启动 MQClientInstance（包含启动 Netty 客户端、定时任务、心跳等）
            mQClientFactory.start();
            // 5. 向所有已知 Broker 发送心跳（包含 producerGroup 信息）
            this.mQClientFactory.sendHeartbeatToAllBrokerWithLock();
            this.serviceState = ServiceState.RUNNING;
            break;
        case RUNNING:
        case START_FAILED:
        case SHUTDOWN_ALREADY:
            // 已经启动或失败，抛出异常
            throw new MQClientException("The producer service state not OK, ...", null);
    }
}
```

**为什么 clientId 相同就复用 MQClientInstance？**

```
MQClientManager 内部有一个 ConcurrentHashMap<clientId, MQClientInstance>
同一台机器的同一个进程（相同 IP + PID），无论创建多少个 DefaultMQProducer，
底层都共享一个 Netty 连接池、一个路由缓存、一个心跳线程。
这是"减少对 Broker 连接压力"的设计决策。
```

---

## 🧪 Demo 演练

### 前提：启动 RocketMQ

```bash
# NameServer
nohup sh bin/mqnamesrv &
# Broker（开启自动创建 Topic）
nohup sh bin/mqbroker -n localhost:9876 autoCreateTopicEnable=true &
# 验证
sh bin/mqadmin clusterList -n localhost:9876
```

### Demo 1：同步发送

```bash
cd docs/learning/lesson-07/demo/
mvn compile -q
mvn exec:java -Dexec.mainClass="demo.SyncProducerDemo" -Dexec.classpathScope="compile"
```

**预期输出**（核心字段）：

```
✅ [ 1] 发送成功 | 耗时: 8,432 μs
     sendStatus  : SEND_OK
     msgId       : 7F00000148F418B4AAC25B8D00000000  ← 客户端生成
     offsetMsgId : C0A801640000000000000000000001A4  ← Broker 生成，含 CommitLog 偏移
     queueOffset : 0
     brokerName  : broker-a | queueId: 0

📊 发送统计: 成功 10/10 条
   总耗时: 24 ms | 平均延迟: 2.4 ms/条 | 吞吐量: 416.7 msg/s
```

**关键观察**：第 1 条耗时较长（包含路由查询），后续消息耗时大幅下降（路由已缓存）。

### Demo 2：异步发送

```bash
mvn exec:java -Dexec.mainClass="demo.AsyncProducerDemo" -Dexec.classpathScope="compile"
```

**预期输出**（核心字段）：

```
🚀 [ 1] 已投递（主线程），投递耗时: 523 μs（不含 Broker ACK）
🚀 [ 2] 已投递（主线程），投递耗时: 38 μs
...
🚀 [10] 已投递（主线程），投递耗时: 19 μs

⚡ 所有 10 条消息已投递完毕，耗时: 3 ms（注意：Broker 尚未全部确认）

✅ [ 3] 回调成功 | 回调线程: NettyClientWorkerThread_2 | 端到端延迟: 6,912 μs
✅ [ 1] 回调成功 | 回调线程: NettyClientWorkerThread_1 | 端到端延迟: 7,014 μs
```

**关键观察**：
1. 主线程投递 10 条只用 3ms（vs 同步的 24ms）
2. 回调在 `NettyClientWorkerThread` 线程中，非主线程
3. 回调顺序不保证（第 3 条可能比第 1 条先回）

### Demo 3：单向发送

```bash
mvn exec:java -Dexec.mainClass="demo.OnewayProducerDemo" -Dexec.classpathScope="compile"
```

**预期输出**：

```
📤 已发送 100/100 条（无 SendResult，Broker 不回 ACK）
📊 单向发送统计: 共 100 条 | 总耗时: 8 ms | 吞吐量: 12,500 msg/s
```

### 预期观察总结

| 指标 | 同步 (10条) | 异步 (10条) | 单向 (100条) |
|------|------------|------------|-------------|
| 主线程总耗时 | ~20-50ms | ~3-10ms | ~5-20ms |
| 有无 SendResult | ✅ | ✅（在回调中） | ❌ |
| 回调线程 | 主线程 | NettyClientWorkerThread | 无 |
| 能否感知失败 | ✅ 同步抛异常 | ✅ onException 回调 | ❌ 静默丢失 |

---

## 🧠 架构师 3 问 · 附参考答案

### Q1：同步发送和异步发送在吞吐量上差距是多少？如何选择？

**答**：差距约 50-200 倍，具体取决于 RTT 和消息大小。

**数字量化**（局域网，单线程，RTT ≈ 1ms）：

```
同步发送吞吐量上限 = 1 / RTT = 1 / 0.001s = 1,000 msg/s
（单线程串行，每条消息必须等上一条 ACK）

异步发送吞吐量 = min(网卡带宽 / 消息大小, Broker处理能力)
单消息 1KB，千兆网卡 = 1Gbps / 8 / 1KB ≈ 125,000 msg/s
（pipeline，多条 in-flight 同时在网络上传输）
```

**选择标准（不能说"视情况而定"，要给出具体条件）**：

| 条件 | 选择 | 理由 |
|------|------|------|
| 需要同步等待结果（如支付回调、库存扣减） | **同步 SYNC** | 调用方需要知道发送是否成功 |
| 高吞吐 + 可以接受回调复杂度（如用户行为事件） | **异步 ASYNC** | pipeline 消除 RTT 等待 |
| 允许丢失 + 极简代码（如日志、监控指标） | **单向 ONEWAY** | 最低 CPU 开销，无 ResponseFuture 创建 |
| 跨机房（RTT 5-20ms），同步吞吐下降明显 | **异步 ASYNC** | RTT 越大，同步吞吐越低，异步优势越大 |

**生产实践**：85% 的业务用同步（简单可靠），15% 的高吞吐场景用异步，单向几乎只用于日志收集。

---

### Q2：Producer 发送失败重试会不会导致消息重复？如何处理？

**答**：**会**，而且这是 RocketMQ at-least-once 语义的必然结果。

**重复产生的时序（网络超时场景）**：

```
步骤 1: Producer  → Broker:  发送消息（seq=1）
步骤 2: Broker:   写入 CommitLog 成功（offset=100）
步骤 3: Broker    → Producer: 准备发送 ACK
步骤 4: 网络超时！ACK 丢失，Producer 等待 3000ms 后超时
步骤 5: Producer  → Broker:  重试发送（仍是 seq=1）← 第 2 次写入！
步骤 6: Broker:   再次写入 CommitLog（offset=200）
结果:   CommitLog 中存在两条内容相同的消息
```

**生产级解决方案（按推荐优先级排序）**：

```
方案 1（必选）: 消费端幂等 — 推荐使用 msgId 或业务唯一键
  // Redis 去重（推荐，简单高效）
  String dedupeKey = "rocketmq:dedup:" + msgId;
  boolean isNew = redis.setnx(dedupeKey, "1", 86400, TimeUnit.SECONDS);
  if (!isNew) { return ConsumeConcurrentlyStatus.CONSUME_SUCCESS; }  // 重复，跳过
  // 处理业务逻辑...

  // 数据库去重（需要业务唯一键）
  INSERT INTO order_event (order_id, event_type) VALUES (?, ?)
  ON CONFLICT (order_id, event_type) DO NOTHING

方案 2: 关闭 Producer 重试，业务自己处理
  producer.setRetryTimesWhenSendFailed(0);
  // 捕获异常后，写入本地失败队列，异步补偿

方案 3: 使用 RocketMQ 事务消息（适合本地事务与消息发送需要原子性）
  // 详见第 XX 讲：事务消息原理
```

**核心原则**：**消费端幂等是必选项，无论是否开启重试**。只要网络不完全可靠，at-least-once 就无法避免重复投递。

---

### Q3：Producer start() 做了什么，为什么不能多次 start()？

**答**：`start()` 的工作分三个阶段，并通过状态机防止重复启动。

**start() 的完整流程**：

```
① 状态检查：serviceState 必须是 CREATE_JUST
② 配置校验：
   - producerGroup 不能为空，不能是 "DEFAULT_PRODUCER"
   - sendMsgTimeout > 0
   - maxMessageSize > 0 && maxMessageSize ≤ 4MB
③ 获取 MQClientInstance（关键！）:
   - clientId = InetAddress.getLocalHost() + "@" + PID
   - MQClientManager 以 clientId 为 key 的 ConcurrentHashMap 中查找
   - 存在则复用（同一进程内所有 Producer/Consumer 共享同一个 Netty 连接池）
   - 不存在则新建（包含 Netty 客户端、定时器线程池、路由缓存）
④ 注册 producerGroup 到 MQClientInstance 的 producerTable
⑤ MQClientInstance.start()（仅第一次注册时真正启动，后续复用已跳过）:
   - 启动 Netty 客户端（建立到 NameServer 的长连接）
   - 启动定时任务 1: 每 2 分钟更新 NameServer 地址
   - 启动定时任务 2: 每 30 秒刷新 Topic 路由信息
   - 启动定时任务 3: 每 30 秒向所有 Broker 发送心跳
   - 启动定时任务 4: 每 5 秒持久化消费 offset（Consumer 用）
⑥ 向所有已知 Broker 发送心跳（注册 producerGroup）
⑦ 将 serviceState 改为 RUNNING
```

**为什么不能多次 start()？**

```java
// 状态机保护
switch (this.serviceState) {
    case CREATE_JUST:      // 正常启动路径
        // ... 启动逻辑 ...
        this.serviceState = ServiceState.RUNNING;
        break;
    case RUNNING:          // 已经在运行 → 抛异常
    case START_FAILED:     // 启动失败 → 抛异常
    case SHUTDOWN_ALREADY: // 已关闭 → 抛异常
        throw new MQClientException("The producer service state not OK", null);
}
```

一旦进入 RUNNING 状态，再次调用 `start()` 会立即抛出 `MQClientException`。
这是**"状态机"设计模式**的典型应用，防止组件生命周期混乱。

**生产注意事项**：
- 同一个进程内，尽量复用一个 Producer 实例（线程安全）
- 不同业务的 Producer 使用不同 producerGroup（便于监控和排障）
- shutdown() 后不能再 start()（状态已变为 SHUTDOWN_ALREADY）

---

## 💎 架构师思维升华

学完这一讲，请把下面 5 条放进你的"思维卡片盒"：

1. **确认语义决定选型，而非"性能"**  
   "用同步还是异步"的核心问题是"调用方是否需要等待结果"，而不是"哪个快"。先问清楚业务需求，再选技术。

2. **at-least-once + 幂等 = 工程上的 exactly-once**  
   任何声称"原生 exactly-once"的消息系统，都在文档细则里藏着条件。RocketMQ 明确告诉你是 at-least-once，是诚实的系统，你的工作是在消费端补上幂等这一层。

3. **RTT 是同步的天花板，pipeline 是异步的武器**  
   单线程同步的吞吐 = 1 / RTT，这是数学事实，无法通过任何代码优化突破。异步通过 in-flight 并发消除等待，本质是用"内存中的 ResponseFuture"换"网络等待时间"。

4. **共享 MQClientInstance 是降低连接压力的架构决策**  
   同一进程内的所有 Producer/Consumer 共享 Netty 连接池，减少了对 Broker 的 TCP 连接数。这是 RocketMQ 在"易用性"和"资源利用率"之间的权衡。

5. **重试是可靠性的保障，也是幂等性的压力来源**  
   没有重试的系统在网络抖动面前脆弱，有了重试的系统必然带来重复消息。接受这个不可能三角（可靠性、幂等性、简单性），然后在消费端把幂等做好。

---

## 📚 延伸阅读

- 官方文档 · Producer 发送消息：<https://rocketmq.apache.org/docs/4.x/producer/01message1>
- 官方 FAQ · 消息重复处理：<https://rocketmq.apache.org/docs/4.x/bestPractice/06FAQ>
- 源码入口（推荐阅读顺序）：
  1. `DefaultMQProducer.java` — 了解 API 全貌
  2. `DefaultMQProducerImpl.sendDefaultImpl()` — 核心发送逻辑
  3. `NettyRemotingClient.java` — 三种 invoke 的网络层实现
  4. `ResponseFuture.java` — 理解 SYNC 阻塞的原理
- 本讲 Demo：`docs/learning/lesson-07/demo/`
- 下一讲：**08 · 第一个 Consumer：Push vs Pull 消费模式**

> ✍️ 思考题：如果你来设计 Producer，你会如何设计"发送超时"机制？超时后是直接报错还是静默丢弃？为什么 RocketMQ 选择超时报错但 Oneway 模式选择不报错？写在 `NOTES.md`。
