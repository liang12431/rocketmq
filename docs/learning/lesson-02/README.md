# 第 02 讲 · RocketMQ 全景图：NameServer / Broker / Producer / Consumer / Proxy

> 阶段一 · 入门与全局观 · 2/10
> 源码基线：`apache/rocketmq`（本仓库）

---

## 🎯 学习目标（学完要能做到的三件事）

1. **能徒手画出 RocketMQ 5.x 全景架构图**，标注每个模块的职责边界与通信方向（包括 Proxy 层）。
2. **能准确描述 NameServer 为什么设计成"无状态 + 互不同步"**，并说出这一设计的权衡代价。
3. **能跑通 `TopicRouteDemo`**，用代码观察客户端从 NameServer 拉到的路由数据结构，并解释每个字段含义。

---

## 🧭 抽象心象：RocketMQ 是一座"快递中心城"

把 RocketMQ 整体类比成一座快递运营体系：

| 现实世界 | RocketMQ 模块 | 核心职责 |
|---------|--------------|---------|
| 快递网点地图（查询哪里有仓库）| **NameServer** | 路由注册中心，存 Broker 地址表 |
| 快递仓库（真正存包裹的地方）| **Broker** | 消息持久化 + 投递引擎 |
| 寄件方 | **Producer** | 发消息，选队列，推到 Broker |
| 收件方 | **Consumer** | 订阅 Topic，从 Broker 取消息 |
| 快递门面柜台（统一收发窗口）| **Proxy** | 5.x 新增，协议网关，屏蔽内部差异 |

### 把整个系统压缩成一个数据结构

> **RocketMQ 整体 ≈ 一个"带索引的分布式顺序日志 + 路由表 + 消费游标"**

```
系统数据结构 = {
  route_table: Map<TopicName, List<BrokerQueue>>,   // NameServer 维护
  commit_log:  AppendOnlyLog[],                      // Broker 物理存储
  consume_queue: Map<TopicQueue, List<Offset>>,      // 消费索引
  consumer_offset: Map<GroupTopic, Long>,            // 消费游标
}
```

**架构师习惯**：看一个陌生系统，先问"它在内存/磁盘里到底存了什么"，数据结构清了，模块职责就清了。

---

## 🏗️ 架构拆解

### 2.1 全景架构图

> 参见 `diagrams/overview.mmd`

```mermaid
flowchart TB
    subgraph Client["客户端层"]
        P["🟢 Producer\n(DefaultMQProducer)"]
        C["🔵 Consumer\n(DefaultMQPushConsumer\n/ DefaultMQPullConsumer)"]
    end

    subgraph ProxyLayer["Proxy 层（5.x 新增）"]
        PX["🟡 Proxy\ngRPC + Remoting 双协议\n无状态，横向扩展"]
    end

    subgraph NSCluster["NameServer 集群"]
        NS1["NameServer-1\n(独立，无主从)"]
        NS2["NameServer-2\n(独立，无主从)"]
        NS3["NameServer-3\n(独立，无主从)"]
    end

    subgraph BrokerCluster["Broker 集群"]
        subgraph BG1["Broker Group-A"]
            BM1["Broker-A Master\nCommitLog + ConsumeQueue"]
            BS1["Broker-A Slave-1"]
            BS2["Broker-A Slave-2"]
        end
        subgraph BG2["Broker Group-B"]
            BM2["Broker-B Master"]
            BS3["Broker-B Slave-1"]
        end
    end

    subgraph Storage["存储层"]
        CL[("CommitLog\n顺序追加，所有Topic共享")]
        CQ[("ConsumeQueue\n按Topic/Queue建索引")]
        IF[("IndexFile\n按MsgKey哈希查询")]
    end

    %% Broker 注册心跳到每个 NameServer
    BM1 -->|"❶ 注册心跳(30s)\nBROKER_REGISTER_CODE"| NS1
    BM1 -->|"❶ 注册心跳"| NS2
    BM1 -->|"❶ 注册心跳"| NS3
    BM2 -->|"❶ 注册心跳"| NS1

    %% 客户端拉路由
    P -->|"❷ 拉路由(30s)\nGET_ROUTEINFO_BY_TOPIC"| NS1
    C -->|"❷ 拉路由(30s)"| NS2

    %% 客户端发消息（可经 Proxy 或直连）
    P -->|"❸ 发消息\nSEND_MESSAGE_V2"| PX
    PX -->|"❹ 转发"| BM1
    P -.->|"直连模式(Remoting)"| BM1

    %% 消费
    C -->|"❺ 拉消息/POP消息"| PX
    PX -->|"❻ 转发"| BM1

    %% 主从同步
    BM1 -->|"❼ HA同步(同步/异步)"| BS1
    BM1 -->|"❼ HA同步"| BS2

    %% Broker 内部存储
    BM1 --> CL --> CQ --> IF
```

### 2.2 模块职责详解

> 参见 `diagrams/module-roles.mmd`

#### NameServer：轻量注册中心

**设计哲学**：用"最终一致 + 故障隔离"换"极简可靠"。

```
NameServer 职责 = {
  接收 Broker 注册: BROKER_REGISTER_CODE (每30秒心跳)
  检测 Broker 下线: 120秒无心跳 → 踢除路由表
  响应路由查询:    GET_ROUTEINFO_BY_TOPIC → TopicRouteData
  不做主从同步:    各节点独立维护路由表，客户端随机选一个问
}
```

**为什么互不同步？**
- ZooKeeper 方案：强一致，但 ZK Leader 选举期间集群不可用，MQ 本身不可接受注册中心不可用
- NameServer 方案：客户端随机连一个 NS，短暂路由不一致（几十秒），远比"注册中心故障导致发消息失败"可接受
- 代价：NS 各节点路由数据有短暂差异（秒级），不适合作为强一致协调器

**关键源码**：
```
namesrv/src/main/java/org/apache/rocketmq/namesrv/
├── NamesrvStartup.java          // 启动入口
├── NamesrvController.java       // 生命周期管理（初始化 Netty、定时清理）
└── routeinfo/
    └── RouteInfoManager.java    // 路由表核心数据结构（HashMap + ReadWriteLock）
```

**RouteInfoManager 核心数据结构**（伪代码，对应真实源码）：
```java
// namesrv/routeinfo/RouteInfoManager.java
class RouteInfoManager {
    // Topic → 队列分布（哪个 Broker 有几个队列）
    HashMap<String, Map<String, QueueData>> topicQueueTable;
    // BrokerName → Broker 集群信息（Master地址 + Slave地址）
    HashMap<String, BrokerData> brokerAddrTable;
    // 集群名 → BrokerName 集合
    HashMap<String, Set<String>> clusterAddrTable;
    // Broker地址 → 最近心跳时间（用于超时踢除）
    HashMap<String, BrokerLiveInfo> brokerLiveTable;
    // Broker地址 → 过滤服务器列表（消息过滤）
    HashMap<String, List<String>> filterServerTable;

    // 核心操作（用 ReadWriteLock 保护）
    RegisterBrokerResult registerBroker(...)  // Broker 心跳注册
    void scanNotActiveBroker()                // 定时扫描踢除下线 Broker（120s）
    TopicRouteData pickupTopicRouteData(String topic)  // 路由查询
}
```

**源码坐标**：`namesrv/src/main/java/org/apache/rocketmq/namesrv/routeinfo/RouteInfoManager.java`

---

#### Broker：消息存储与投递引擎

Broker 是整个系统的核心，承担：消息接收、持久化、索引构建、消费投递、主从同步。

**Broker 内部模块图**：
```
BrokerController
├── NettyRemotingServer        ← 接收 Producer/Consumer 网络请求
├── DefaultMessageStore        ← 核心存储引擎
│   ├── CommitLog              ← 所有消息顺序追加（物理文件 1GB 一个）
│   ├── ConsumeQueueService    ← 消费队列索引（每条 20 字节）
│   └── IndexService           ← 哈希索引（按 MsgKey 查询）
├── PullMessageProcessor       ← 处理消费拉取请求
├── SendMessageProcessor       ← 处理消息发送请求
├── HAService                  ← 主从 HA 数据同步
└── RebalanceLockManager       ← 消费者重平衡锁
```

**源码本质（30行骨架）**：
```java
// broker/src/main/java/org/apache/rocketmq/broker/BrokerController.java（骨架）
class BrokerController {
    void initialize() {
        this.messageStore = new DefaultMessageStore(config);   // 存储引擎
        this.remotingServer = new NettyRemotingServer(config); // 网络层
        this.haService = new HAService(this);                  // 主从同步
        registerProcessors();                                  // 注册命令处理器
        startScheduledTasks();                                 // 定时心跳、清理
    }

    void start() {
        this.messageStore.start();    // 加载 CommitLog、恢复索引
        this.remotingServer.start();  // 开始监听端口
        this.haService.start();       // 启动主从同步线程
        this.registerBrokerAll();     // 向所有 NameServer 注册
    }
}

// store/src/main/java/org/apache/rocketmq/store/DefaultMessageStore.java（骨架）
class DefaultMessageStore {
    PutMessageResult putMessage(MessageExtBrokerInner msg) {
        // 1. 获取当前写入 MappedFile（1GB物理文件）
        MappedFile mappedFile = commitLog.getLastMappedFile();
        // 2. 加锁（自旋锁 or ReentrantLock，保证顺序写）
        lock.lock();
        try {
            // 3. 追加到 CommitLog（顺序写，OS Page Cache）
            AppendMessageResult result = mappedFile.appendMessage(msg, encoder);
            // 4. 刷盘（同步刷 or 异步刷，取决于 flushDiskType）
            handleDiskFlush(result, msg);
            // 5. 通知 HA（主 → 从 同步）
            handleHA(result, msg);
        } finally { lock.unlock(); }
        // 6. 异步构建 ConsumeQueue 和 IndexFile 索引
        dispatchService.dispatch(result);
        return new PutMessageResult(PUT_OK, result);
    }
}
```

**源码坐标**：
- `broker/src/main/java/org/apache/rocketmq/broker/BrokerController.java`
- `store/src/main/java/org/apache/rocketmq/store/DefaultMessageStore.java`
- `store/src/main/java/org/apache/rocketmq/store/CommitLog.java`

---

#### Producer：智能发送客户端

```java
// client/src/main/java/org/apache/rocketmq/client/impl/producer/
// DefaultMQProducerImpl.java（骨架）
class DefaultMQProducerImpl {
    SendResult sendDefaultImpl(Message msg, ...) {
        // 1. 查路由（先查本地缓存，没有就拉 NameServer）
        TopicPublishInfo topicInfo = tryToFindTopicPublishInfo(msg.getTopic());

        // 2. 选队列（默认轮询，失败时规避故障 Broker）
        MessageQueue mq = selectOneMessageQueue(topicInfo, lastBrokerName);

        // 3. 发送（Sync/Async/OneWay 三种模式）
        sendKernelImpl(msg, mq, communicationMode, ...);

        // 4. 失败重试（默认同步重试2次，共3次）
        if (failed && retryCount < maxRetry) goto 2;
    }
}
```

**队列选择策略**（`MQFaultStrategy`）：
- 正常情况：**轮询**（Round-Robin），每次取下一个队列
- 故障规避：发送失败的 Broker 会被加入"不可用列表"，规避时间从 30s 到 10min 递增
- 自定义：实现 `MessageQueueSelector` 接口（顺序消息必用）

**源码坐标**：`client/src/main/java/org/apache/rocketmq/client/impl/producer/DefaultMQProducerImpl.java`

---

#### Consumer：两种消费模式

```
Consumer
├── Push 模式（DefaultMQPushConsumer）
│   └── 本质 = SDK 封装的长轮询 Pull
│       客户端主动发 PULL 请求 → Broker 没消息时挂起(15s) → 有消息立即返回
│       对用户看起来像"消息推过来了"（实为拉）
│
└── POP 模式（5.x 新增）
    └── 本质 = 无状态消费
        消息消费后由 Broker 记录 ACK，客户端无需维护 offset
        适合 Serverless / 动态扩缩容场景
```

**Push vs POP 核心区别**：

| 维度 | Push（长轮询Pull）| POP（5.x新增）|
|-----|-----------------|--------------|
| offset 维护 | 客户端维护，定时提交 | Broker 维护 |
| 消费者扩缩容 | 需重平衡（Rebalance）| 无状态，随时加减 |
| 消费失败重试 | 消息回到重试 Topic | Broker 自动重新可见 |
| 场景 | 传统长连接消费 | Serverless / 弹性场景 |

**源码坐标**：
- `client/src/main/java/org/apache/rocketmq/client/impl/consumer/DefaultMQPushConsumerImpl.java`
- `client/src/main/java/org/apache/rocketmq/client/impl/consumer/PullMessageService.java`

---

#### Proxy：5.x 新增协议网关

```
Proxy 核心价值：
  ① 协议统一：gRPC（新 SDK）+ Remoting（老 SDK）双协议同时接入
  ② 无状态化：客户端不再直连 Broker，Proxy 横向扩展
  ③ 功能下沉：消息校验、限流、权限校验在 Proxy 层统一处理
  ④ 云原生友好：Proxy 是 K8s 可伸缩 Pod，Broker 内部可对外不暴露

Proxy 部署模式：
  ① 独立部署（Cluster 模式）：Proxy 独立进程，Broker 内部化
  ② Local 模式（内嵌）：Proxy 与 Broker 同进程（开发/测试用）
```

**源码坐标**：
- `proxy/src/main/java/org/apache/rocketmq/proxy/ProxyStartup.java`
- `proxy/src/main/java/org/apache/rocketmq/proxy/grpc/GrpcServer.java`

---

### 2.3 通信协议层：Remoting

所有 RocketMQ 内部通信（Broker↔NameServer、Client↔Broker）基于自研的 **Remoting 协议**：

```
RemotingCommand 报文格式：
┌─────────────────────────────────────────────────┐
│ [4字节] 报文总长度                                │
├─────────────────────────────────────────────────┤
│ [4字节] Header长度（含序列化类型标志）              │
├─────────────────────────────────────────────────┤
│ [N字节] Header（JSON 或 RocketMQ 自定义二进制）     │
│   - code: 请求码（如 SEND_MESSAGE=310）           │
│   - flag: 请求/响应标志                           │
│   - opaque: 请求ID（用于匹配异步响应）             │
│   - extFields: 扩展字段（Map<String,String>）     │
├─────────────────────────────────────────────────┤
│ [M字节] Body（消息内容）                           │
└─────────────────────────────────────────────────┘
```

**常用请求码**（`RequestCode.java`）：
```java
SEND_MESSAGE                 = 310  // 发送消息
SEND_MESSAGE_V2              = 310  // V2（5.x）
PULL_MESSAGE                 = 11   // 拉消息（Push模式底层）
POP_MESSAGE                  = 200050 // POP消费（5.x新增）
GET_ROUTEINFO_BY_TOPIC       = 105  // 查询路由
BROKER_REGISTER_CODE         = 103  // Broker注册
HEART_BEAT                   = 34   // 客户端心跳
```

**源码坐标**：`remoting/src/main/java/org/apache/rocketmq/remoting/`

---

### 2.4 各模块启动顺序（生产部署顺序）

```mermaid
sequenceDiagram
    participant NS as NameServer
    participant BM as Broker Master
    participant BS as Broker Slave
    participant PX as Proxy
    participant P as Producer
    participant C as Consumer

    Note over NS: ❶ 先启动 NameServer（集群所有节点）
    NS->>NS: 监听 9876 端口，初始化 RouteInfoManager

    Note over BM,BS: ❷ 启动 Broker（Master 先，Slave 后）
    BM->>NS: registerBroker（每30秒，所有NS节点）
    NS->>NS: 写入 brokerAddrTable / topicQueueTable
    BS->>BM: HA 建连，开始同步 CommitLog

    Note over PX: ❸ 启动 Proxy（可选，Cluster模式）
    PX->>NS: 拉取所有 Broker 路由
    PX->>BM: 建立连接池

    Note over P,C: ❹ 客户端启动
    P->>NS: GET_ROUTEINFO_BY_TOPIC（定时30秒刷新）
    C->>NS: GET_ROUTEINFO_BY_TOPIC
    P->>BM: 发送消息
    C->>BM: 拉取/POP 消息
```

---

## 🧪 Demo 演练

### 前置条件

```bash
# 确保本地已启动 NameServer 和 Broker
# 方式一：Docker（推荐）
docker run -d --name rmqnamesrv -p 9876:9876 \
  apache/rocketmq:5.3.0 sh mqnamesrv

docker run -d --name rmqbroker \
  -p 10911:10911 -p 10909:10909 \
  -e "NAMESRV_ADDR=host.docker.internal:9876" \
  apache/rocketmq:5.3.0 sh mqbroker

# 方式二：本地编译启动（假设已 mvn install）
# cd distribution/target/rocketmq-5.3.0/rocketmq-5.3.0
# sh bin/mqnamesrv &
# sh bin/mqbroker -n localhost:9876 &
```

### 运行 Demo

```bash
cd docs/learning/lesson-02/demo
mvn compile exec:java -Dexec.mainClass="TopicRouteDemo" \
    -Dexec.args="localhost:9876 TopicTest"
```

### 预期输出解读

```
=== RocketMQ 全景图 Demo：查询 Topic 路由 ===

[NameServer] 连接: localhost:9876
[路由查询] Topic: TopicTest

=== TopicRouteData 数据结构解析 ===
├─ brokerDatas（Broker集群信息）:
│  └─ BrokerName: broker-a
│     ├─ BrokerId=0 (Master): 192.168.1.100:10911
│     └─ BrokerId=1 (Slave):  192.168.1.101:10911
│
├─ queueDatas（队列分布）:
│  └─ BrokerName: broker-a
│     ├─ readQueueNums:  4   ← Consumer 可以读的队列数
│     ├─ writeQueueNums: 4   ← Producer 可以写的队列数
│     └─ perm: 6             ← 权限(6=读写, 4=只读, 2=只写)
│
└─ filterServerTable: {}     ← 过滤服务器（未开启则空）

=== 可写 MessageQueue 列表（Producer 选队列用）===
  [0] broker-a:0 → 192.168.1.100:10911
  [1] broker-a:1 → 192.168.1.100:10911
  [2] broker-a:2 → 192.168.1.100:10911
  [3] broker-a:3 → 192.168.1.100:10911
```

**关键观察点**：
1. `readQueueNums` 和 `writeQueueNums` 可以不一致（扩容/缩容时会出现这种情况）
2. `BrokerId=0` 是 Master，`BrokerId>0` 是 Slave（Consumer 在正常情况下从 Master 读）
3. 路由数据在客户端本地缓存 30 秒，NameServer 路由变更到客户端感知有延迟

### 扩展实验

```bash
# 实验1：停掉 Broker，观察 NameServer 什么时候踢除路由（120秒）
# docker stop rmqbroker
# 每10秒查一次路由，观察变化时间点

# 实验2：查询系统 Topic（如 %RETRY%DefaultConsumerGroup）
mvn exec:java -Dexec.mainClass="TopicRouteDemo" \
    -Dexec.args="localhost:9876 %RETRY%please_rename_unique_group_name"
```

---

## 🧠 架构师 3 问 · 附参考答案

### Q1：NameServer 为什么不用 ZooKeeper / etcd，而选择自研"无状态 + 互不同步"方案？

**参考答案**：

核心原因是**可用性优先于强一致性**。

**ZooKeeper 方案的致命弱点**：ZK 在 Leader 选举期间（通常 2~30s）会拒绝写入请求，这意味着如果把 ZK 作为注册中心，ZK 挂了 → Broker 无法注册 → 客户端路由失效 → 发消息全部失败。对于消息中间件来说，这是不可接受的。

**NameServer 方案的实际权衡**：
- 各 NS 节点独立，一个挂了客户端连另一个，永不停服
- 各节点路由数据有短暂差异（最大约 30s + 120s = 150s 的路由收敛窗口）
- 客户端侧容忍路由短暂不一致：发到已下线的 Broker 失败 → 重试即可

**生产建议**：NameServer 至少部署 3 个节点，客户端配置所有 NS 地址（分号分隔），实现客户端侧的 HA。

**思维点评**：这是 RocketMQ 对 CAP 定理的工程决策——在 P（分区容忍）必须的前提下，选 A（可用性）放弃 C（强一致性）。注册中心不需要强一致，需要的是"高可用地提供近似正确的路由"。

---

### Q2：Broker 主从切换在 5.x 里如何实现？Controller 模式和 DLedger 模式有什么区别？

**参考答案**：

**历史演进**：
- **4.x DLedger 模式**：用 Raft 共识算法管理 CommitLog，所有写入都走 Raft，保证强一致，但性能开销大（Raft 选举 + 多副本 Append Only），吞吐量约下降 30%
- **5.x Controller 模式（推荐）**：将选主逻辑从数据路径中剥离出来
  - CommitLog 同步仍走原来的 HA（主→从复制，可配同步/异步）
  - 选主逻辑由独立的 `Controller` 组件（可内嵌 NameServer 或独立部署）用 Raft 决策
  - Master 挂了：Controller 触发选主（从 Slave 中选新 Master），新 Master 接管

**Controller 模式核心流程**：
```
1. Broker 启动 → 向 Controller 注册，申请成为 Master 或 Slave
2. Master 向 Slave 同步 CommitLog（HAService）
3. Master 挂掉 → Controller 检测心跳超时 → 从 Slave 中选 Epoch 最新者 → 通知新 Master
4. 新 Master 向 NameServer 重新注册 → 客户端更新路由
```

**生产选择**：新项目用 Controller 模式（5.x 默认推荐），性能更好；旧项目 DLedger 模式也能用，但吞吐有损。

**思维点评**：把"谁是主"的决策（控制面）和"消息同步"（数据面）分开，是分布式系统"控制面/数据面分离"原则的典型应用。

---

### Q3：Proxy 在生产环境中是否必须部署？什么场景下可以跳过？

**参考答案**：

**Proxy 非强制**，以下两种情况可以不部署：

1. **纯 Remoting 协议老客户端环境**：所有 Producer/Consumer 用老版 Java SDK（`rocketmq-client` 4.x/5.x Remoting 模式），直连 Broker 即可，Proxy 带来额外网络跳转反而有轻微延迟。

2. **开发/测试环境**：资源有限，Proxy 可以以 Local 模式内嵌在 Broker 中（配置 `enableProxy=true`），不需要额外进程。

**必须部署 Proxy 的场景**：
1. **多语言客户端**：Go/Python/Node.js 等非 Java 客户端只支持 gRPC 协议，必须通过 Proxy
2. **云原生部署**：K8s 环境下，Broker 不暴露到外部，Proxy 作为 Ingress 网关（Service Mesh 集成点）
3. **统一限流/鉴权**：在 Proxy 层统一做 ACL/流控，比每个 Broker 单独配置更易维护

**生产决策依据**：客户端语言 + 是否需要 K8s 云原生 + 是否需要统一治理层，三者满足任意一个就部署 Proxy。

**思维点评**：Proxy 的本质是"防腐层"（Anti-Corruption Layer），隔离外部协议变化与内部实现变化。架构设计中，防腐层的引入时机是"外部接口与内部实现的变化频率不一致"时。

---

## 💎 架构师思维升华

> 把这 4 条口诀放进你的"思维卡片盒"

**口诀 1：注册中心选 A 不选 C**
> 注册中心的核心价值是"活着+给路由"，不是"给最精确的路由"。宁可给过时的路由让客户端重试，也不能因选主期间拒服务。

**口诀 2：控制面/数据面分离**
> RocketMQ 5.x Controller 模式的本质：把"谁是主"（控制面）和"传消息"（数据面）分开。控制面可以用 Raft 强一致，数据面用高性能复制。混在一起就像让交警开着救护车指挥交通。

**口诀 3：顺序写是性能的基石**
> CommitLog 的所有消息混合追加到一个文件，看起来很"乱"，实际是精心设计——顺序写比随机写快 100x（HDD）到 10x（SSD）。ConsumeQueue 是事后建立的"虚拟有序索引"，分离了写入路径和查询路径。

**口诀 4：客户端缓存路由，容忍短暂陈旧**
> 任何分布式系统的客户端都应该缓存路由/配置，并接受短暂陈旧。强一致路由的代价是可用性损失，而消息发送失败+重试比注册中心不可用更容易接受。

**口诀 5：Proxy 是协议防腐层，引入时机看变化频率**
> 内部实现变了不影响外部接口，外部协议增加不影响内部实现——这就是 Proxy/防腐层的价值。当两侧变化频率不一致时引入。

---

## 📚 延伸阅读

| 资源 | 内容 | 链接 |
|------|------|------|
| RocketMQ 官方文档 | 架构设计总览 | https://rocketmq.apache.org/docs/domainModel/01main |
| RocketMQ 源码 | RouteInfoManager | `namesrv/src/main/java/org/apache/rocketmq/namesrv/routeinfo/RouteInfoManager.java` |
| RocketMQ 源码 | BrokerController | `broker/src/main/java/org/apache/rocketmq/broker/BrokerController.java` |
| RocketMQ 源码 | DefaultMessageStore | `store/src/main/java/org/apache/rocketmq/store/DefaultMessageStore.java` |
| 论文/设计文档 | RocketMQ 5.x Controller 模式设计 | https://github.com/apache/rocketmq/wiki/RocketMQ-Controller-Design |
| 书籍 | 《RocketMQ技术内幕》 | 丁威/周继锋著，深入源码层 |
| 下一讲 | 核心概念：Topic/Queue/Tag/Group/Offset | `docs/learning/lesson-03/README.md` |

---

> **本讲小结**：RocketMQ 五大模块各司其职，NameServer 用"最终一致换极简可靠"，Broker 用"顺序写换高吞吐"，Proxy 用"无状态网关换协议兼容性"。每一个设计决策背后都是一次 Trade-off，架构师的工作就是把这些 Trade-off 讲清楚。
