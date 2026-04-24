# Lesson-02 Demo：查询 Topic 路由信息

## 功能说明

本 Demo 演示如何通过 RocketMQ 客户端 API 查询 NameServer 返回的 Topic 路由数据结构（`TopicRouteData`），帮助理解全景架构中各模块的实际数据交换格式。

## 核心知识点

- `MQClientInstance` 如何从 NameServer 拉取路由
- `TopicRouteData` 的字段含义（`brokerDatas` / `queueDatas`）
- `readQueueNums` vs `writeQueueNums` 的区别
- `BrokerId=0` 是 Master，`BrokerId>0` 是 Slave

## 前置条件

```bash
# 启动 NameServer
docker run -d --name rmqnamesrv -p 9876:9876 apache/rocketmq:5.3.0 sh mqnamesrv

# 启动 Broker
docker run -d --name rmqbroker \
  -p 10911:10911 -p 10909:10909 \
  -e "NAMESRV_ADDR=host.docker.internal:9876" \
  apache/rocketmq:5.3.0 sh mqbroker -c /home/rocketmq/rocketmq-5.3.0/conf/broker.conf

# 创建测试 Topic（或等 Broker 自动创建）
docker exec rmqbroker sh mqadmin createTopic \
  -n host.docker.internal:9876 -t TopicTest -c DefaultCluster
```

## 运行方式

```bash
# 使用默认参数（localhost:9876，查询 TopicTest）
mvn compile exec:java

# 指定 NameServer 和 Topic
mvn compile exec:java -Dexec.args="localhost:9876 TopicTest"

# 查询系统 Topic（观察重试 Topic 的路由）
mvn compile exec:java -Dexec.args="localhost:9876 TBW102"
```

## 文件说明

| 文件 | 说明 |
|------|------|
| `TopicRouteDemo.java` | 主程序：连接 NameServer，查询路由，格式化输出 |

## 关键输出字段解读

```
BrokerId=0  → Master（Producer 默认发到 Master，Consumer 正常读 Master）
BrokerId=1  → Slave（Slave 可配置为消费时分担读压力）

readQueueNums ≠ writeQueueNums → 正在扩容或缩容
perm=6 → 读写权限（二进制 110 = 读+写）
perm=4 → 只读（缩容后的旧队列状态）
perm=2 → 只写（罕见）
```
