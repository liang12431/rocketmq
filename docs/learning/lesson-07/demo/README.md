# 第07讲 Demo 运行指南

> 本目录包含三个可独立运行的 Java Demo，演示 RocketMQ Producer 的三种发送模式。

---

## 前提条件

### 1. 启动 RocketMQ（参考第06讲）

```bash
# 进入 RocketMQ 安装目录（如 ~/rocketmq/）
cd ~/rocketmq/

# 启动 NameServer（默认端口 9876）
nohup sh bin/mqnamesrv > ~/rocketmq-namesrv.log 2>&1 &
echo "NameServer 已启动，查看日志: tail -f ~/rocketmq-namesrv.log"

# 启动 Broker（连接到 NameServer，开启自动创建 Topic）
nohup sh bin/mqbroker \
  -n localhost:9876 \
  autoCreateTopicEnable=true \
  > ~/rocketmq-broker.log 2>&1 &
echo "Broker 已启动，查看日志: tail -f ~/rocketmq-broker.log"

# 验证集群状态
sh bin/mqadmin clusterList -n localhost:9876
```

### 2. 确认 TopicTest 可用（或让 Broker 自动创建）

```bash
# 手动创建 Topic（也可以让 autoCreateTopicEnable=true 自动创建）
sh bin/mqadmin updateTopic \
  -n localhost:9876 \
  -b localhost:10911 \
  -t TopicTest
```

### 3. 编译 Demo

```bash
cd docs/learning/lesson-07/demo/

# 使用 Maven 编译（需要 JDK 8+ 和 Maven 3.6+）
mvn compile -q
```

---

## Demo 1：同步发送（SyncProducerDemo）

### 运行

```bash
mvn exec:java -Dexec.mainClass="demo.SyncProducerDemo" -Dexec.classpathScope="compile"
```

### 预期输出

```
✅ Producer 已启动，NameServer: localhost:9876
   发送模式: 同步（SYNC）
   重试次数: 2
──────────────────────────────────────────────────────────────────────
✅ [ 1] 发送成功 | 耗时: 8,432 μs
     sendStatus  : SEND_OK
     msgId       : 7F00000148F418B4AAC25B8D00000000  ← 客户端生成，用于查询轨迹
     offsetMsgId : C0A801640000000000000000000001A4  ← Broker生成，含CommitLog偏移
     queueOffset : 0
     brokerName  : broker-a | queueId: 0

✅ [ 2] 发送成功 | 耗时: 1,204 μs
     ...
──────────────────────────────────────────────────────────────────────
📊 发送统计: 成功 10/10 条
   总耗时: 24 ms
   平均延迟: 2.4 ms/条
   吞吐量: 416.7 msg/s（单线程同步受 RTT 限制）
✅ Producer 已关闭
```

### 核心观察点

| 字段 | 说明 | 实际用途 |
|------|------|----------|
| `sendStatus` | 写入状态（SEND_OK / FLUSH_DISK_TIMEOUT / ...） | 判断是否需要重发 |
| `msgId` | 客户端生成（IP+PID+时间戳+计数器） | 消息轨迹查询 |
| `offsetMsgId` | Broker 生成（Broker地址 + CommitLog物理偏移） | 精确定位消息在磁盘位置 |
| `queueOffset` | 该消息在 ConsumeQueue 中的逻辑位置 | 消费进度管理 |

### 实验：观察重试行为

1. **模拟 Broker 超时**：将 `setSendMsgTimeout(50)` 改为 50ms，观察超时重试日志
2. **关闭 Broker** 后发送：观察 `MQClientException: No route info of this topic` 异常
3. **降低重试次数**：`setRetryTimesWhenSendFailed(0)` 观察第一次失败即抛异常

---

## Demo 2：异步发送（AsyncProducerDemo）

### 运行

```bash
mvn exec:java -Dexec.mainClass="demo.AsyncProducerDemo" -Dexec.classpathScope="compile"
```

### 预期输出

```
✅ Producer 已启动，NameServer: localhost:9876
   发送模式: 异步（ASYNC）
   异步重试: 0 次
──────────────────────────────────────────────────────────────────────
🚀 [ 1] 已投递（主线程），投递耗时: 523 μs（不含 Broker ACK）
🚀 [ 2] 已投递（主线程），投递耗时: 38 μs（不含 Broker ACK）
🚀 [ 3] 已投递（主线程），投递耗时: 22 μs（不含 Broker ACK）
...
🚀 [10] 已投递（主线程），投递耗时: 19 μs（不含 Broker ACK）
──────────────────────────────────────────────────────────────────────
⚡ 所有 10 条消息已投递完毕，耗时: 3 ms（注意：Broker 尚未全部确认）
   等待所有回调...
──────────────────────────────────────────────────────────────────────
✅ [ 1] 回调成功 | 回调线程: NettyClientWorkerThread_1        | 端到端延迟: 6,832 μs
     msgId: 7F000001... | queueId: 0 | queueOffset: 10
✅ [ 3] 回调成功 | 回调线程: NettyClientWorkerThread_2        | 端到端延迟: 6,912 μs
✅ [ 2] 回调成功 | 回调线程: NettyClientWorkerThread_1        | 端到端延迟: 7,014 μs
...
──────────────────────────────────────────────────────────────────────
📊 发送统计: 成功 10 | 失败 0 | 共 10 条
   全程耗时: 15 ms（含等待回调）
   有效吞吐: 666.7 msg/s
```

### 核心观察点

1. **主线程投递极快**：每条消息仅需 20-500 μs（只是写入 Netty 发送缓冲区）
2. **回调线程名包含 "NettyClientWorkerThread"**：证明回调在 I/O 线程中执行
3. **回调顺序不保证**：第 3 条可能比第 2 条先回调（网络乱序）
4. **全部 10 条投递仅需 3ms**：对比同步的 24ms，快了约 8 倍（消息少时差距不明显，消息多时差距成百倍）

### 实验建议

```java
// 实验 1：在 onSuccess 中做耗时操作，观察 I/O 线程阻塞对吞吐的影响
onSuccess(SendResult result) {
    Thread.sleep(100);  // ← 不要在生产中这样做！会阻塞 I/O 线程
}

// 实验 2：增大消息数量到 1000，对比同步 vs 异步总耗时
// 实验 3：使用 Semaphore 限制 in-flight 数量，避免打爆 Broker
Semaphore semaphore = new Semaphore(100);  // 最多 100 条 in-flight
semaphore.acquire();
producer.send(msg, callback -> { semaphore.release(); ... });
```

---

## Demo 3：单向发送（OnewayProducerDemo）

### 运行

```bash
mvn exec:java -Dexec.mainClass="demo.OnewayProducerDemo" -Dexec.classpathScope="compile"
```

### 预期输出

```
✅ Producer 已启动，NameServer: localhost:9876
   发送模式: 单向（ONEWAY）— fire-and-forget
   消息数量: 100
──────────────────────────────────────────────────────────────────────
📤 已发送  10/100 条（无 SendResult，Broker 不回 ACK）
📤 已发送  20/100 条（无 SendResult，Broker 不回 ACK）
...
📤 已发送 100/100 条（无 SendResult，Broker 不回 ACK）
──────────────────────────────────────────────────────────────────────
📊 单向发送统计: 共 100 条
   总耗时: 8 ms
   吞吐量: 12,500 msg/s

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
📈 三种发送模式吞吐量对比（单线程，局域网参考值）：
┌─────────────┬────────────────┬────────────────┬──────────────────────────┐
│ 模式        │ 吞吐量         │ 是否有 ACK     │ 适用场景                 │
├─────────────┼────────────────┼────────────────┼──────────────────────────┤
│ 同步 Sync   │  500-2,000/s   │ ✅ 有 SendResult│ 订单、支付（强确认）     │
│ 异步 Async  │ 10万+ msg/s    │ ✅ 有 Callback  │ 高吞吐事件（可接受回调） │
│ 单向 Oneway │ 10万+ msg/s    │ ❌ 无任何响应   │ 日志、埋点（允许丢失）   │
└─────────────┴────────────────┴────────────────┴──────────────────────────┘
✅ Producer 已关闭
```

### 注意事项

- 单向发送 **没有任何确认机制**，Broker 宕机、网络抖动时消息静默丢失
- Demo 中的吞吐量受测试机器性能和网络影响，实际生产中并发多线程可达更高
- Broker 设置了 `sendThreadPoolQueueCapacity` 限制队列深度，超限时单向发送也可能在 Broker 侧丢弃

---

## 三种模式横向对比实验

将三个 Demo 分别运行，记录发送相同数量消息的时间：

```bash
# 建议：修改消息数量都设置为 1000 条，然后分别运行并记录耗时

# 同步 1000 条
time mvn exec:java -Dexec.mainClass="demo.SyncProducerDemo" -Dexec.classpathScope="compile"

# 异步 1000 条
time mvn exec:java -Dexec.mainClass="demo.AsyncProducerDemo" -Dexec.classpathScope="compile"

# 单向 1000 条
time mvn exec:java -Dexec.mainClass="demo.OnewayProducerDemo" -Dexec.classpathScope="compile"
```

预期结果（局域网，100 条消息）：

| 模式 | 预计耗时 | 说明 |
|------|----------|------|
| 同步 | ~200-500ms | RTT 串行累加 |
| 异步 | ~10-30ms   | pipeline 并发 |
| 单向 | ~5-15ms    | 更少开销      |

---

## 常见问题

### Q: `No route info of this topic` 错误

**原因**：NameServer 没有该 Topic 的路由，或 Broker 未启动  
**解决**：确认 Broker 已启动，且 `autoCreateTopicEnable=true`，或手动创建 Topic

### Q: `Send [3] times, still failed` 错误

**原因**：同步发送重试 3 次（1次+2次重试）仍失败  
**解决**：检查 Broker 是否可达，`ping Broker_IP`；检查端口 10911 是否开放

### Q: 异步发送程序在回调打印前就 shutdown 了

**原因**：没有等待 `latch.await()` 就调用了 `shutdown()`  
**解决**：务必在 latch 等待完成后再 shutdown（参见 Demo 代码）

### Q: 单向发送后 Consumer 没收到消息

**原因**：Broker 端队列满（`sendThreadPoolQueueCapacity` 限制）或 Broker 宕机  
**说明**：这是单向发送的预期行为，无法得知丢失
