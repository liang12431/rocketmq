# Lesson-03 Demo：核心概念实战演示

## 功能说明

本 Demo 完整演示 Topic / Queue / Tag / Group / Offset 五大概念的实际行为：

1. **发送阶段**：向同一 Topic 发送不同 Tag 的消息，观察消息分散到不同 Queue
2. **消费阶段**：两个不同 Consumer Group 用不同 Tag 过滤订阅，验证 Group 隔离
3. **Offset 阶段**：查询两个 Group 的消费进度，验证 Offset 独立
4. **重试阶段**：模拟消费失败，观察重试 Topic 和 reconsumeTimes 字段

## 核心知识点

- 同一 Topic 的消息按 queueId 分散（并发基础）
- Tag 过滤是"两级漏斗"：Broker HashCode 粗筛 + Client 字符串精筛
- 不同 Consumer Group 的 Offset 完全独立
- `RECONSUME_LATER` 触发重试，`reconsumeTimes` 字段记录次数

## 前置条件

```bash
# 启动 NameServer 和 Broker（参考 lesson-02 demo README）

# 创建演示用 Topic
docker exec rmqbroker sh mqadmin createTopic \
  -n host.docker.internal:9876 -t order-events -c DefaultCluster -r 4 -w 4
```

## 运行方式

```bash
# 使用默认参数（localhost:9876）
mvn compile exec:java

# 指定 NameServer 地址
mvn compile exec:java -Dexec.args="localhost:9876"

# 只运行发送部分（-send-only 参数）
mvn compile exec:java -Dexec.args="localhost:9876 send-only"
```

## 文件说明

| 文件 | 说明 |
|------|------|
| `ConceptsDemo.java` | 主程序：发送多 Tag 消息 + 两 Group 消费 + Offset 查询 + 重试演示 |

## 观察重点

运行后重点观察：
1. 三条消息的 `queueId` 是否不同（体现 Queue 是并发单位）
2. `pay-group` 是否只收到 `tag=PAY` 的消息（Tag 过滤效果）
3. 两个 Group 的 Offset 数字是否各自独立（Group 隔离）
4. 消费失败后的消息 Topic 变为 `%RETRY%order-group`（重试体系）
