# Lesson-08 Demo 快速启动指南

## 前置条件

1. **Java 8+**
2. **Maven 3.6+**
3. **RocketMQ 5.3.0** 本地运行中（NameServer:9876，Broker 已注册）

### 快速启动 RocketMQ（若尚未运行）

```bash
# 启动 NameServer
nohup sh $ROCKETMQ_HOME/bin/mqnamesrv &

# 启动 Broker（单机模式）
nohup sh $ROCKETMQ_HOME/bin/mqbroker -n localhost:9876 autoCreateTopicEnable=true &

# 验证
sh $ROCKETMQ_HOME/bin/mqadmin clusterList -n localhost:9876
```

## 编译

```bash
cd /Users/yuliang/Documents/rocketmq/docs/learning/lesson-08/demo
mvn compile
```

## 运行 Demo

### Demo 1 — PushConsumerDemo（推荐首先运行）

```bash
mvn exec:java -Dexec.mainClass="demo.PushConsumerDemo"
```

**预期输出**

```
Sent: msgId=... offset=0
Sent: msgId=... offset=1
...
=== 演示1: 并发消费(MessageListenerConcurrently) ===
Push Consumer (Concurrent) 已启动，等待消费...
[Thread-ConsumeMessageThread_1] 消费消息: msgId=... body=Hello RocketMQ #0 queueId=0 offset=0
[Thread-ConsumeMessageThread_2] 消费消息: msgId=... body=Hello RocketMQ #1 queueId=1 offset=0
...
共消费 10 条消息

=== 演示2: 顺序消费(MessageListenerOrderly) ===
Push Consumer (Orderly) 已启动，等待消费...
[顺序消费-Queue0] body=Hello RocketMQ #0 offset=0
[顺序消费-Queue1] body=Hello RocketMQ #1 offset=0
...
```

> **关键观察**：并发消费中不同消息可能由不同线程消费，顺序不保证；顺序消费中同一 Queue 的消息严格有序。

---

### Demo 2 — PullConsumerDemo（遗留 API，仅供对比）

```bash
mvn exec:java -Dexec.mainClass="demo.PullConsumerDemo"
```

**预期输出**

```
Topic LessonTopic 的Queue列表: [MessageQueue [topic=LessonTopic, brokerName=broker-a, queueId=0], ...]
Queue: ..., 起始Offset: 0
...
=== 第 1 轮拉取 ===
Queue=0 Status=FOUND 消息数=10 nextOffset=10
  消息: body=Hello RocketMQ #0 offset=0
  消息: body=Hello RocketMQ #1 offset=1
...
=== 第 2 轮拉取 ===
Queue=0 Status=NO_NEW_MSG 消息数=0 nextOffset=10
...
[总结] Pull Consumer需要手动管理Offset，代码复杂
[建议] 请使用 LitePullConsumerDemo.java 替代
```

> **关键观察**：必须手动维护 offsetTable，必须手动调用 updateConsumeOffset，重启后若未持久化则重头消费。

---

### Demo 3 — LitePullConsumerDemo（推荐生产使用）

```bash
mvn exec:java -Dexec.mainClass="demo.LitePullConsumerDemo"
```

**预期输出**

```
=== 演示1: Subscribe模式 (自动负载均衡) ===
LitePull Consumer (Subscribe) 已启动
[Subscribe] 消费: body=Hello RocketMQ #0 queueId=0 offset=0
[Subscribe] 消费: body=Hello RocketMQ #1 queueId=1 offset=0
...
Subscribe模式共消费: 10 条

=== 演示2: Assign模式 (手动指定Queue) ===
可用Queue: [MessageQueue [topic=LessonTopic, brokerName=broker-a, queueId=0], ...]
已Assign Queue: MessageQueue [topic=LessonTopic, brokerName=broker-a, queueId=0]，从头开始消费
[Assign] Queue=0 offset=0 body=Hello RocketMQ #0
[Assign] Queue=0 offset=4 body=Hello RocketMQ #4
...
Assign模式共消费: X 条
```

> **关键观察**：Subscribe 模式自动分配 Queue，Assign 模式只消费指定 Queue 从头开始的数据（seekToBegin）。

## 三种模式对比总结

| 特性 | PushConsumer | PullConsumer (废弃) | LitePullConsumer |
|------|-------------|---------------------|------------------|
| API 风格 | Listener 回调 | 手动 pull() | poll() 轮询 |
| Offset 管理 | 自动 | 手动 | 自动（可手动） |
| Rebalance | 自动 | 手动 | 自动 |
| 背压控制 | 有限（ProcessQueue大小） | 完全手动 | 完全手动 |
| 适用场景 | 普通业务消费 | 不推荐 | 流处理/精确控制 |
| 推荐程度 | ⭐⭐⭐⭐⭐ | ❌ 已废弃 | ⭐⭐⭐⭐⭐ |
