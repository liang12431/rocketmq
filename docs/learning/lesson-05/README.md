# 第05讲：源码工程结构——24 个模块都在干什么

> **Apache RocketMQ 100讲** · 第 05 讲 / 共 100 讲  
> 难度：⭐⭐☆☆☆ · 建议学习时长：120 分钟

---

## 🎯 学习目标

学完本讲，你能够：

1. **说出** 24 个模块各自的职责和核心类，对任意模块名能给出"它解决什么问题"的一句话回答（时间 ≤ 10 秒）
2. **画出** 模块间的主要依赖关系，并解释为什么 `common` 和 `remoting` 处于依赖树的底层
3. **规划** 一条 7~10 天的源码阅读路径，说明每天应当精读哪个模块的哪几个核心类

---

## 🧭 抽象心象

### 生活类比：一家工厂的组织架构

把 RocketMQ 的源码工程想象成一家制造业公司：

```
公司（RocketMQ 工程）
├── 行政后勤部（common / logging / srvutil）  ← 每个部门都用，改动影响全局
├── 通信部（remoting）                         ← 内外沟通的总机
├── 生产车间（store / broker）                 ← 核心产能，代码量最大
├── 销售部（client）                           ← 对外的窗口
├── 安保部（acl / auth）                       ← 门禁和审计
├── 客服前台（proxy）                          ← 5.x 新增，多语言接入
├── 仓库规划部（tieredstore）                  ← 5.x 新增，冷热分层
├── 人事部（controller）                       ← 5.x 新增，谁当 Master 它说了算
└── 工会/行政（tools / example / distribution）← 支撑性模块
```

### 压缩成一个已知数据结构

```
RocketMQ 24 模块 ≈ Linux 内核的子系统树

common/remoting  → kernel/lib（最底层，无处不在）
store            → fs/（文件系统，核心数据路径）
broker           → kernel/（内核核心，调度一切）
namesrv          → net/dns/（路由解析服务）
client           → usr/（用户态应用程序）
proxy            → systemd/（服务管理，抽象层）
controller       → init/（系统初始化与角色管理）
```

---

## 🏗️ 架构拆解

### 模块全景图

```
┌──────────────────────────────────────────────────────────────────┐
│                    客户端 / 工具层                                │
│   client    tools    example    openmessaging                    │
├──────────────────────────────────────────────────────────────────┤
│                    5.x 新模块层                                   │
│   proxy    controller    tieredstore    container                │
├──────────────────────────────────────────────────────────────────┤
│                    核心服务层                                     │
│   broker    namesrv    store    filter                           │
├──────────────────────────────────────────────────────────────────┤
│                    安全层                                         │
│   acl    auth                                                    │
├──────────────────────────────────────────────────────────────────┤
│                    基础层（被几乎所有模块依赖）                   │
│   common    remoting    logging    srvutil                       │
├──────────────────────────────────────────────────────────────────┤
│              构建/发布（无运行时依赖）                            │
│   distribution  test  dev  style  bazel  docs                   │
└──────────────────────────────────────────────────────────────────┘
```

---

### 逐模块解析

#### 📦 `common` — 公共基础层（最重要）

**职责**：所有模块共享的消息定义、配置类、工具方法、系统常量。

**关键类清单**：

| 类名 | 作用 | 源码坐标 |
|------|------|---------|
| `MessageExt` | 消息完整数据结构（含存储元信息） | `common/src/main/.../message/MessageExt.java` |
| `Message` | 用户可见的消息基类（topic/body/properties） | `common/src/main/.../message/Message.java` |
| `BrokerConfig` | Broker 配置类（约 200 个配置项） | `common/src/main/.../BrokerConfig.java` |
| `MixAll` | 系统常量（RETRY_PREFIX / DLQ_PREFIX / MASTER_ID）| `common/src/main/.../MixAll.java` |
| `ServiceThread` | 后台线程基类（Broker 内约 30 个子类） | `common/src/main/.../ServiceThread.java` |
| `TopicConfig` | Topic 配置（readQueueNums/writeQueueNums）| `common/src/main/.../TopicConfig.java` |

**伪代码骨架**（消息对象继承链）：

```java
// 用户看到的：Message → MessageExt（Broker 内部）→ MessageExtBrokerInner（存储前）

class Message {
    String topic;
    byte[] body;              // 最大 4MB
    Map<String, String> properties;  // TAG / KEY / DELAY_LEVEL / UNIQ_KEY
}

class MessageExt extends Message {
    String msgId;             // 全局唯一 ID（Broker IP + offset 编码）
    long commitLogOffset;     // 在 CommitLog 的物理位置
    int queueId;              // 所在队列编号
    long queueOffset;         // 在 ConsumeQueue 的逻辑位置
    long storeTimestamp;      // Broker 存储时间
    int reconsumeTimes;       // 重试次数（超限进死信）
    // ... 约 20 个字段
}
```

---

#### 📡 `remoting` — 网络通信层

**职责**：基于 Netty 的二进制通信框架。定义了 RequestCode 分发机制、编解码器、连接池。

**关键类清单**：

| 类名 | 作用 | 源码坐标 |
|------|------|---------|
| `RemotingCommand` | 网络报文（requestCode + header + body） | `remoting/src/main/.../protocol/RemotingCommand.java` |
| `RequestCode` | 所有请求类型的数字编码（约 68 个） | `remoting/src/main/.../protocol/RequestCode.java` |
| `NettyRemotingServer` | 服务端（Broker / NameServer 使用） | `remoting/src/main/.../netty/NettyRemotingServer.java` |
| `NettyRemotingClient` | 客户端（Producer / Consumer 使用） | `remoting/src/main/.../netty/NettyRemotingClient.java` |
| `NettyDecoder` | 4 字节 length-prefix 解码 + 反序列化 | `remoting/src/main/.../netty/NettyDecoder.java` |

**伪代码骨架**（请求处理分发）：

```java
// 源码坐标：remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyRemotingAbstract.java

class NettyRemotingAbstract {
    Map<Integer, NettyRequestProcessor> processorTable;  // requestCode → processor

    void processRequestCommand(ChannelHandlerContext ctx, RemotingCommand cmd) {
        NettyRequestProcessor processor = processorTable.get(cmd.getCode());
        // 投入线程池异步处理（每个 requestCode 可独立配置线程池）
        executor.submit(() -> {
            RemotingCommand response = processor.processRequest(ctx, cmd);
            ctx.writeAndFlush(response);
        });
    }
}
```

**报文结构**（4个字段）：

```
┌───────────┬───────────┬────────────────┬───────────┐
│ length(4B)│ header len│ header(JSON)   │ body(raw) │
│ 总长度    │ (4B)      │ requestCode等  │ 消息体    │
└───────────┴───────────┴────────────────┴───────────┘
```

---

#### 🗺 `namesrv` — NameServer 注册中心

**职责**：无状态的路由注册服务。Broker 定期心跳注册，Producer/Consumer 查询路由。

**关键类清单**：

| 类名 | 作用 | 源码坐标 |
|------|------|---------|
| `NamesrvController` | 启动入口，聚合各组件 | `namesrv/src/main/.../NamesrvController.java` |
| `RouteInfoManager` | **核心**：路由表内存数据结构（HashMap × 5）| `namesrv/src/main/.../routeinfo/RouteInfoManager.java` |
| `DefaultRequestProcessor` | 处理 Broker 注册 / 客户端路由查询 | `namesrv/src/main/.../processor/DefaultRequestProcessor.java` |

**伪代码骨架**（路由表）：

```java
// 源码坐标：namesrv/src/main/java/org/apache/rocketmq/namesrv/routeinfo/RouteInfoManager.java

class RouteInfoManager {
    // 5 张核心内存表（读写锁保护）
    HashMap<String, List<QueueData>>  topicQueueTable;   // topic → [queue配置]
    HashMap<String, BrokerData>       brokerAddrTable;   // brokerName → {master:addr, slave:addr}
    HashMap<String, Set<String>>      clusterAddrTable;  // cluster → [brokerName]
    HashMap<String, BrokerLiveInfo>   brokerLiveTable;   // brokerAddr → {lastUpdateTimestamp}
    HashMap<String, List<String>>     filterServerTable; // brokerAddr → [filterServer]

    // Broker 心跳注册（每 30s 一次）
    void registerBroker(String brokerAddr, String brokerName, long brokerId, ...) {
        brokerLiveTable.put(brokerAddr, new BrokerLiveInfo(System.currentTimeMillis()));
        brokerAddrTable.computeIfAbsent(brokerName, ...).getBrokerAddrs().put(brokerId, brokerAddr);
    }

    // 定时扫描（每 10s）：移除 120s 未心跳的 Broker
    void scanNotActiveBroker() {
        brokerLiveTable.entrySet().removeIf(entry ->
            System.currentTimeMillis() - entry.getValue().getLastUpdateTimestamp() > 120_000);
    }
}
```

---

#### 💾 `store` — 存储引擎（代码量最大）

**职责**：CommitLog + ConsumeQueue + IndexFile 三层存储结构，基于 mmap（MappedFile）实现顺序写。

**关键类清单**：

| 类名 | 作用 | 源码坐标 |
|------|------|---------|
| `DefaultMessageStore` | 存储引擎总入口 | `store/src/main/.../DefaultMessageStore.java` |
| `CommitLog` | 所有 Topic 混合顺序写（约 4000 行）| `store/src/main/.../CommitLog.java` |
| `ConsumeQueue` | 消费队列索引文件（每条 20 字节）| `store/src/main/.../ConsumeQueue.java` |
| `IndexFile` | 按 MsgKey 哈希索引（类 HashMap 结构）| `store/src/main/.../index/IndexFile.java` |
| `MappedFile` | mmap 文件抽象（核心 IO 原语）| `store/src/main/.../MappedFile.java` |
| `HAService` | 主从数据同步服务 | `store/src/main/.../ha/HAService.java` |
| `AllocateMappedFileService` | 预分配下一个 CommitLog 文件 | `store/src/main/.../AllocateMappedFileService.java` |

**伪代码骨架**（写消息核心路径）：

```java
// 源码坐标：store/src/main/java/org/apache/rocketmq/store/CommitLog.java

class CommitLog {
    MappedFileQueue mappedFileQueue;   // 管理 1GB 的 CommitLog 文件序列
    FlushCommitLogService flushService;  // 异步/同步刷盘线程

    PutMessageResult putMessage(MessageExtBrokerInner msg) {
        // 1. 获取最后一个可写的 MappedFile（满则创建新文件）
        MappedFile mf = mappedFileQueue.getLastMappedFile();

        // 2. 加锁（spin lock 或 reentrant lock，可配置）
        putMessageLock.lock();
        try {
            // 3. 序列化消息 → 写入 MappedByteBuffer（mmap，OS PageCache）
            mf.appendMessage(msg, appendMessageCallback);
        } finally {
            putMessageLock.unlock();
        }

        // 4. 触发 ConsumeQueue / IndexFile 分发（异步 ReputMessageService）
        // 5. 刷盘（ASYNC_FLUSH: 定时 500ms；SYNC_FLUSH: 等待 GroupCommitService 刷完）
        handleDiskFlush(result, putMessageResult, msg);

        // 6. HA 同步（SYNC_MASTER: 等待 Slave ACK；ASYNC_MASTER: 直接返回）
        handleHA(putMessageResult, result, msg);

        return putMessageResult;
    }
}
```

**三层存储结构关系**：

```
写入时：
  Producer → CommitLog（顺序写，物理位置 = commitLogOffset）
                ↓ 异步分发（ReputMessageService）
            ConsumeQueue（每条 20B：offset + size + tagsCode）
            IndexFile（按 key 建哈希索引）

消费时：
  Consumer → ConsumeQueue（用 queueOffset 找到 commitLogOffset）
                ↓
            CommitLog（用 commitLogOffset 读取完整消息）
```

---

#### ⚙️ `broker` — Broker 核心（第二大模块）

**职责**：聚合 store / filter / acl / HA 等，提供消息发送/消费/事务/延迟消息等完整能力。

**关键类清单**：

| 类名 | 作用 | 源码坐标 |
|------|------|---------|
| `BrokerController` | 启动入口，聚合所有子服务（约 2000 行）| `broker/src/main/.../BrokerController.java` |
| `SendMessageProcessor` | 处理 SEND_MESSAGE 请求 | `broker/src/main/.../processor/SendMessageProcessor.java` |
| `PullMessageProcessor` | 处理 PULL_MESSAGE + 长轮询 | `broker/src/main/.../processor/PullMessageProcessor.java` |
| `PopMessageProcessor` | 5.x Pop 消费模型（无需 Rebalance）| `broker/src/main/.../processor/PopMessageProcessor.java` |
| `TransactionalMessageService` | 事务消息的半消息管理 + 回查 | `broker/src/main/.../transaction/` |
| `ScheduleMessageService` | 延迟消息的定时投递 | `broker/src/main/.../schedule/ScheduleMessageService.java` |
| `ReplicasManager` | Controller 模式主从选举 | `broker/src/main/.../controller/ReplicasManager.java` |

**伪代码骨架**（Broker 启动序列）：

```java
// 源码坐标：broker/src/main/java/org/apache/rocketmq/broker/BrokerController.java

class BrokerController {
    MessageStore messageStore;          // store 模块
    NettyRemotingServer remotingServer; // remoting 模块
    BrokerConfig brokerConfig;          // 配置

    boolean initialize() {
        messageStore = new DefaultMessageStore(storeConfig, ...);
        remotingServer = new NettyRemotingServer(nettyServerConfig, ...);

        // 注册所有 Processor（RequestCode → Processor 的映射）
        registerProcessor();
        // 含：SendMsg / PullMsg / PopMsg / EndTransaction / AdminBroker 等

        return true;
    }

    void start() {
        messageStore.start();       // 加载 CommitLog + ConsumeQueue
        remotingServer.start();     // 监听 :10911
        registerBrokerAll();        // 向 NameServer 注册路由
        startScheduledTask();       // 启动定时任务（心跳/清理/统计）
    }
}
```

---

#### 🌐 `proxy` — 协议代理层（5.x 核心新模块）

**职责**：在 Broker 前增加 gRPC（8081）和 Remoting（8080）双协议接入层，实现多语言支持和 Pop 消费模型。

**关键类清单**：

| 类名 | 作用 | 源码坐标 |
|------|------|---------|
| `ProxyStartup` | 独立 Proxy 进程入口 | `proxy/src/main/.../ProxyStartup.java` |
| `GrpcMessagingActivity` | gRPC 消息收发核心 | `proxy/src/main/.../grpc/activity/` |
| `PopMessageActivity` | Pop 消费逻辑（Proxy 侧管理 PopCK）| `proxy/src/main/.../grpc/activity/PopMessageActivity.java` |
| `LocalMessageService` | 与后端 Broker 通信（Remoting 协议）| `proxy/src/main/.../service/message/LocalMessageService.java` |
| `ReceiptHandleProcessor` | PopCK 超时扫描 + 自动续期 | `proxy/src/main/.../processor/ReceiptHandleProcessor.java` |

**PopCK 机制核心**（是理解 Proxy 的关键）：

```
传统 Push 消费（客户端 Rebalance）：
  Consumer ← RebalanceImpl 分配 Queue ← 客户端轮询
  问题：客户端有状态，扩缩容时有 Rebalance 抖动

Pop 消费（Proxy 侧管理 CheckPoint）：
  Consumer → Pop(topic, group) → Proxy → Broker
  Proxy 持有 PopCK = {receiptHandle, deadline}
  ├── 若在 deadline 前 Ack → 正常消费完成
  └── 若超过 deadline → Proxy 向 Broker 发送 ChangeInvisibleTime / 重新投递
  优点：客户端完全无状态，随时扩缩容无抖动
```

---

#### 🎛 `controller` — 自动选主控制器（5.x 推荐）

**职责**：维护 SyncStateSet（同步副本集），在 Master 宕机时从集合中选出新 Master，通知 Broker 角色切换。

**关键类清单**：

| 类名 | 作用 | 源码坐标 |
|------|------|---------|
| `ControllerManager` | 控制器启动管理 | `controller/src/main/.../ControllerManager.java` |
| `DLedgerController` | 基于 DLedger Raft 保证 Controller 高可用 | `controller/src/main/.../impl/DLedgerController.java` |
| `ReplicasInfoManager` | 管理每个 Broker 组的 SyncStateSet | `controller/src/main/.../impl/ReplicasInfoManager.java` |

**SyncStateSet 状态机**：

```
SyncStateSet = { brokerAddr | brokerAddr 的 lag ≤ haMaxGapNotInSync }

Master 宕机检测（Controller 检测心跳超时 10s）：
  ↓
从 SyncStateSet 中选 commitLogOffset 最大的节点 → 新 Master
  ↓
发送 NotifyBrokerRoleChanged 命令 → 新 Master 调用 changeBrokerRole(MASTER)
  ↓
通知其他 Slave 更新 haMasterAddress → 重新建立 HA 连接
```

---

#### 🗄 `tieredstore` — 分层存储（5.x）

**职责**：将热数据保留在本地磁盘，历史（冷）数据自动上传到 OSS/S3/MinIO，扩展消息保留时间（从 72h → 数月）而不增加本地磁盘。

**接入方式**（透明挂载，Broker 无感知）：

```java
// 通过 SPI 机制替换 MessageStore
// 配置：messageStorePluginEnable=true
// 源码坐标：tieredstore/src/main/java/org/apache/rocketmq/tieredstore/TieredMessageStore.java

class TieredMessageStore implements MessageStore {
    MessageStore next;         // 原始 DefaultMessageStore（热数据）
    TieredContainerManager;    // 管理分层上传任务

    GetMessageResult getMessage(..., long offset, ...) {
        // 先查本地热数据
        if (offset >= minOffsetInHotStore) {
            return next.getMessage(...);
        }
        // 本地没有，查冷存储（OSS/S3）
        return tieredFlatFile.readAsync(offset, maxCount).get();
    }
}
```

---

### 模块依赖关系详解

**关键规则**（改动时必须注意）：

```
# 依赖不能反向！Broker 可以依赖 store，store 不能依赖 broker
common   ← 几乎所有模块（底层，改动最谨慎）
remoting ← broker / namesrv / client / proxy / controller
store    ← broker / tieredstore（store 不依赖 broker！）
filter   ← broker
acl/auth ← broker / proxy
client   ← tools / example / openmessaging
```

**最长依赖链**（生产消息时）：

```
example → client → remoting → common
                    ↑
proxy  → remoting → broker → store → common
```

---

## 🧪 Demo 演练

### 步骤

```bash
cd docs/learning/lesson-05/demo
mvn clean package -DskipTests -q

# 全量模式（约 5 分钟阅读量）
java -jar target/lesson-05-demo-1.0.0.jar all 2>/dev/null

# 快速验证模块清单
java -jar target/lesson-05-demo-1.0.0.jar modules 2>/dev/null

# 查看 RequestCode（了解 Broker 能处理什么请求）
java -jar target/lesson-05-demo-1.0.0.jar requestcodes 2>/dev/null

# 查看 Producer API（了解 client 模块的对外接口）
java -jar target/lesson-05-demo-1.0.0.jar producerapi 2>/dev/null
```

### 配合阅读路径图

在 VS Code 或 GitHub 中打开 `diagrams/reading-path.mmd`，按照图中阶段顺序阅读源码：

1. **Phase 1（1~2天）**：common → remoting → namesrv → store → broker → client（消息发送链）
2. **Phase 2（2~3天）**：broker + client 消费侧 → filter → store ConsumeQueue（消费链）
3. **Phase 3（2天）**：store/ha → controller → store/dledger（高可用）
4. **Phase 4（2天）**：proxy → auth → tieredstore（5.x 新特性）
5. **Phase 5（1天）**：tools → acl（运维工具）

---

## 🧠 架构师 3 问 · 附参考答案

### Q1：为什么 `store` 模块不依赖 `broker`，而 `broker` 依赖 `store`？这个设计有什么好处？

**参考答案**：

这是**单向依赖**原则（依赖倒置的具体体现）。

`store` 只需要关心"如何高效存取消息字节流"，不需要知道 Broker 的路由逻辑、Processor 分发、或者 NameServer 注册。如果 `store` 反过来依赖 `broker`，就会产生**循环依赖**，且 store 的单元测试需要启动完整的 Broker，测试成本极高。

实际收益：
1. **可独立测试**：`store` 有自己完整的单元测试，不依赖外部系统
2. **可替换**：DLedger 模式、TieredStore 模式都是通过替换/装饰 `store` 接口实现的（`MessageStore` 接口），Broker 层无感知
3. **可移植**：理论上 `store` 可以被嵌入到其他项目（如 Kafka 兼容层）

**思维点评**："依赖谁，就受谁约束"。模块依赖图就是架构图，依赖方向决定了谁能独立演进。

---

### Q2：24 个模块中，如果只允许你深度阅读 3 个模块，你会选哪 3 个？为什么？

**参考答案**：

选 **store**、**broker**、**client**，原因如下：

| 模块 | 理由 |
|------|------|
| `store` | 性能瓶颈在存储，CommitLog 的 mmap + 顺序写 + 刷盘策略是 RocketMQ 高性能的核心秘密。读懂 store，面试/排障/调优都不虚 |
| `broker` | Broker 是调度中心，把所有子系统串联起来。读懂 BrokerController 的 initialize() 和 registerProcessor()，就知道 80% 的请求处理流程 |
| `client` | MQClientInstance 是"客户端内核"，理解它的单例逻辑、心跳管理、Rebalance 实现，才能真正理解消费者扩缩容时发生了什么 |

**补充**：如果还有第 4 个机会，选 `remoting`——它是所有模块通信的基础，理解 RequestCode 分发框架，任何新特性的请求处理路径都能快速定位。

**思维点评**：精通 3 个比了解 24 个更有价值。深度胜过广度，先建"主干"再延伸"分支"。

---

### Q3：RocketMQ 5.x 新增了 proxy / controller / tieredstore / auth 4 个模块，如果你要给团队做技术分享，应该按什么顺序介绍这 4 个模块？每个花多少时间？

**参考答案**：

**推荐顺序与时间分配**（总计 2 小时）：

| 序号 | 模块 | 时间 | 原因 |
|------|------|------|------|
| 1 | `controller` | 30 分钟 | 解决高可用核心痛点（自动选主），业务影响最直接，团队最关心 |
| 2 | `proxy` | 40 分钟 | 多语言接入 + PopCK 是架构变化，影响所有新语言项目；PopCK 概念需要时间消化 |
| 3 | `tieredstore` | 25 分钟 | 降本增效场景（扩展消息保留时间不增磁盘），适合有历史消息查询需求的团队 |
| 4 | `auth` | 25 分钟 | 安全合规需求，RBAC 比 acl 更灵活，但迁移需要评估现有 acl 配置 |

**关键提示**：分享时聚焦"它解决了什么问题"而非"它怎么实现"。团队最想知道的是"我应该用它吗？用了有什么好处？有什么坑？"

**思维点评**：技术分享的第一目标是帮听众做决策，不是展示技术深度。按"业务影响从大到小"排序，而非按代码复杂度。

---

## 💎 架构师思维升华

### 本讲口诀（放进思维卡片盒）

1. **「模块 = 职责边界的物理投影」**：看一个模块的依赖列表，就能看出它的职责有多纯粹。依赖越少，职责越单一，越容易测试和替换

2. **「common 是地基，动它必须全局回归」**：所有模块都依赖 `common`，一个"小小的"工具类改动会触发全量编译和测试。识别"地基模块"是大型项目改造的第一步

3. **「接口 + SPI = 可替换的存储引擎」**：store 的 `MessageStore` 接口，让 DefaultMessageStore / DLedgerCommitLog / TieredMessageStore 无缝切换。这是 RocketMQ 5.x 扩展性的架构基础

4. **「源码阅读不是从头读到尾，是找主干然后延伸」**：从 `BrokerController.start()` 出发，顺着调用栈往下走，比从 `package-info.java` 开始读快 10 倍

5. **「模块数量不是复杂度，模块间耦合才是」**：24 个模块听起来多，但依赖图是一棵树（基本无环），这意味着可以逐层独立理解。耦合度 = 依赖边数 / 模块数，比模块数本身更重要

---

## 📚 延伸阅读

| 资源 | 链接 | 说明 |
|------|------|------|
| RocketMQ 仓库根 pom.xml | [GitHub](https://github.com/apache/rocketmq/blob/develop/pom.xml) | 查看所有子模块声明和依赖版本 |
| CommitLog 源码 | `store/src/main/java/.../CommitLog.java` | 约 4000 行，存储引擎精华所在 |
| BrokerController 源码 | `broker/src/main/java/.../BrokerController.java` | Broker 启动序列，了解各组件初始化顺序 |
| MQClientInstance 源码 | `client/src/main/java/.../impl/factory/MQClientInstance.java` | 客户端"内核"，心跳 + Rebalance + 路由缓存 |
| RouteInfoManager 源码 | `namesrv/src/main/java/.../routeinfo/RouteInfoManager.java` | NameServer 路由表，5 个 HashMap 的含义 |
| RocketMQ 5.x 架构文档 | [官方文档](https://rocketmq.apache.org/zh/docs/domainModel/01main) | 官方概念模型，与源码对照阅读 |
| DLedger 项目 | [openmessaging/dledger](https://github.com/openmessaging/dledger) | 独立的 Raft 实现，DLedger 模式的底层 |

---

> 🔖 **下一讲预告**：第06讲——消息发送核心链路：Producer → NameServer → Broker → CommitLog  
> 我们将追踪一条消息从 `producer.send()` 到写入磁盘的每一步，配合 Arthas 火焰图可视化调用栈。
