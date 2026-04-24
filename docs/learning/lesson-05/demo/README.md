# 第05讲 Demo · 使用说明

## 环境要求

| 依赖 | 版本 |
|------|------|
| JDK | 8 或 11+ |
| Maven | 3.6+ |
| 网络 | 首次构建需下载 Maven 依赖（约 50MB） |

> ✅ 本 Demo **不需要**运行中的 RocketMQ 集群！通过反射探索 Jar 包内部结构即可运行。

---

## 快速运行

```bash
cd lesson-05/demo
mvn clean package -DskipTests -q

# 全量探索（依次运行所有分析）
java -jar target/lesson-05-demo-1.0.0.jar

# 仅查看模块说明（24 个模块速查表）
java -jar target/lesson-05-demo-1.0.0.jar modules

# 仅查看 RequestCode（Broker 处理哪些类型的请求）
java -jar target/lesson-05-demo-1.0.0.jar requestcodes

# 仅查看 MessageExt 字段结构
java -jar target/lesson-05-demo-1.0.0.jar messagefields

# 仅查看 MixAll 系统常量
java -jar target/lesson-05-demo-1.0.0.jar constants

# 仅查看 Producer API 方法列表
java -jar target/lesson-05-demo-1.0.0.jar producerapi
```

---

## 示例输出

### `modules` 模式

```
╔══════════════════════════════════════════════════════════════════════╗
║   RocketMQ 100讲 · 第05讲：源码工程结构探索工具                      ║
╚══════════════════════════════════════════════════════════════════════╝

  【基础层】
  common          公共工具类、消息定义、配置
  ...
  【核心服务】
  broker          Broker 核心：请求处理 + HA + 事务消息
  store           CommitLog / ConsumeQueue / IndexFile / MappedFile
  ...
  【5.x新模块】
  proxy           gRPC + Remoting 双协议代理；PopCK 管理
  controller      自动主从切换控制器；SyncStateSet 动态副本集管理
  ...

  📊 统计：
    5.x新模块    4 个模块
    公共层       4 个模块
    ...
    合计         24 个模块
```

### `requestcodes` 模式

```
  【消息发送/消费】
  SEND_MESSAGE                                      = 10
  PULL_MESSAGE                                      = 11
  POP_MESSAGE                                       = 50
  ACK_MESSAGE                                       = 51
  ...
  【HA 同步】
  PUSH_REPLY_MESSAGE_TO_CLIENT                      = 30
  ...
  📌 合计 RequestCode 数量：68
  💡 每个 RequestCode 对应 Broker 中的一个 Processor.processRequest() 分支
```

---

## 源码导读建议（配合 reading-path.mmd）

按照以下顺序阅读，可以在 7~10 天内建立完整的 RocketMQ 源码心智模型：

### 第一阶段（1~2天）：消息发送主链路

| 序号 | 类/文件 | 模块 | 核心问题 |
|------|---------|------|---------|
| 1 | `MessageExt.java` | common | 消息对象长什么样？有哪些字段？ |
| 2 | `RemotingCommand.java` | remoting | 网络报文的格式是什么？ |
| 3 | `RouteInfoManager.java` | namesrv | 路由表存在哪里？怎么更新？ |
| 4 | `CommitLog.putMessage()` | store | 消息怎么写入磁盘？mmap 如何工作？ |
| 5 | `SendMessageProcessor.java` | broker | Broker 收到消息后做了什么？ |
| 6 | `DefaultMQProducer.send()` | client | 客户端发送的完整链路是什么？ |

### 第二阶段（2~3天）：消息消费链路

| 序号 | 类/文件 | 模块 | 核心问题 |
|------|---------|------|---------|
| 7 | `PullMessageProcessor.java` | broker | Broker 如何处理 Pull 请求？长轮询怎么实现？ |
| 8 | `RebalanceImpl.java` | client | Queue 如何在消费者之间分配？ |
| 9 | `ConsumeMessageService.java` | client | 消息如何并发消费？线程池模型？ |
| 10 | `ConsumeQueue.java` | store | ConsumeQueue 和 CommitLog 的关系是什么？ |

### 第三阶段（2天）：高可用

| 序号 | 类/文件 | 模块 | 核心问题 |
|------|---------|------|---------|
| 11 | `HAService.java` | store/ha | 主从同步的心跳和数据推送如何工作？ |
| 12 | `ReplicasManager.java` | broker | Controller 模式下 Broker 如何向 Controller 注册？ |
| 13 | `DLedgerCommitLog.java` | store/dledger | DLedger 模式下写入路径有何不同？ |

---

## 关键文件速查

```
# 模块根目录（在 rocketmq 仓库中）
├── common/src/main/java/org/apache/rocketmq/common/
│   ├── message/MessageExt.java          ← 消息数据结构
│   ├── MixAll.java                      ← 系统常量
│   └── BrokerConfig.java               ← Broker 配置
│
├── remoting/src/main/java/org/apache/rocketmq/remoting/
│   ├── protocol/RequestCode.java        ← 所有请求类型枚举
│   └── netty/NettyRemotingServer.java   ← 网络服务器
│
├── store/src/main/java/org/apache/rocketmq/store/
│   ├── CommitLog.java                   ← 存储核心（约 4000 行）
│   ├── ConsumeQueue.java               ← 消费队列索引
│   ├── DefaultMessageStore.java        ← 存储引擎入口
│   └── ha/HAService.java               ← 主从同步
│
├── broker/src/main/java/org/apache/rocketmq/broker/
│   ├── BrokerController.java           ← Broker 启动入口
│   ├── processor/SendMessageProcessor.java
│   └── controller/ReplicasManager.java ← Controller 模式
│
└── proxy/src/main/java/org/apache/rocketmq/proxy/
    ├── ProxyStartup.java               ← Proxy 启动入口
    └── grpc/activity/                  ← gRPC 消息处理
```
