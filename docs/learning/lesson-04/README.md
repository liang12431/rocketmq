# 第04讲：部署形态对比——单机 / 主从 / DLedger / Controller / Proxy

> **Apache RocketMQ 100讲** · 第 04 讲 / 共 100 讲  
> 难度：⭐⭐☆☆☆ · 建议学习时长：90 分钟

---

## 🎯 学习目标

学完本讲，你能够：

1. **画出** RocketMQ 5.x 的 5 种部署拓扑图，并说出每种形态的最小节点数、额外依赖组件和关键配置项（误差 ≤ 1 个配置项）
2. **给出** 生产选型决策：给定"高可用 + 存储格式兼容 + 多语言客户端"三个约束，能在 5 分钟内写出 Controller + Proxy 的核心 broker.conf 片段
3. **运行** DeploymentChecker 工具，准确识别一个已有集群的部署形态，并输出升级建议

---

## 🧭 抽象心象

### 生活类比：团队协作的五种组织形式

把 RocketMQ 集群想象成一家小公司的协作模式：

| RocketMQ 形态 | 公司类比 | 问题 |
|---|---|---|
| **单机** | 一个人单干 | 老板生病，公司停摆 |
| **主从（传统）** | 老板 + 助理，助理只能抄文件 | 老板出差，没人能签合同 |
| **DLedger** | 三个合伙人，少数服从多数，任何人能临时做主 | 合伙人决策略慢（Quorum 确认） |
| **Controller 模式** | 独立 HR 部门负责选 CEO，三个候选人随时候补 | 多了 HR 部门的维护成本 |
| **Proxy 模式** | 前台接待（不管内部谁是 CEO，客户永远找前台）| 前台本身要高可用 |

### 压缩成一个已知数据结构

```
RocketMQ 部署形态 ≈ 数据库的 HA 策略选型树

单机          → Redis Standalone
主从（传统）  → MySQL 主从（Semi-sync 可选）
DLedger       → etcd / Raft-KV（Raft 日志即 CommitLog）
Controller    → MySQL + MHA/Orchestrator（外部选主器）
Proxy         → ProxySQL / MaxScale（协议代理层）
```

---

## 🏗️ 架构拆解

### 1. 单机模式

最简形态，NameServer + Broker 在同一台机器（或分开但 Broker 只有一个）。

```mermaid
%%{init: {"theme": "base"}}%%
graph LR
    P[Producer] -->|发消息| B["Broker-a\nbrokerId=0\nASYNC_MASTER"]
    B -->|注册| NS[NameServer]
    C[Consumer] -->|拉消息| B
```

**关键配置**（`broker.conf`）：

```properties
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0
brokerRole=ASYNC_MASTER      # 关键：无 Slave 时 ASYNC/SYNC 无本质区别
flushDiskType=ASYNC_FLUSH    # 异步刷盘，性能好但断电有丢失风险
```

**适用场景**：本地开发、功能测试。**禁止用于生产**。

---

### 2. 主从模式（传统）

一个 Broker 组包含 1 个 Master（`brokerId=0`）和 1~N 个 Slave（`brokerId≥1`）。  
Slave 通过 **HAClient** 主动连接 Master 的 `haListenPort` 拉取 CommitLog 增量数据。

```mermaid
%%{init: {"theme": "base"}}%%
graph TD
    M["Master\nbrokerId=0\nASYNC_MASTER\n:10911"] -->|"HAService 推送 CommitLog"| S["Slave\nbrokerId=1\nSLAVE\n:10921"]
```

**HA 数据同步源码骨架**（`HAService.java`）：

```java
// 源码坐标：store/src/main/java/org/apache/rocketmq/store/ha/HAService.java

class HAService {
    // Master 侧：接受 Slave 连接，推送 CommitLog
    class AcceptSocketService extends ServiceThread {
        void run() {
            while (!stop) {
                SocketChannel sc = serverSocketChannel.accept();
                HAConnection conn = new HAConnection(HAService.this, sc);
                conn.start();                   // 每个 Slave 一个 HAConnection
            }
        }
    }
    // HAConnection 内部循环：监听 Slave ACK → 推送未确认的 CommitLog
    // ReadSocketService: 读取 Slave 上报的 maxOffset
    // WriteSocketService: 从 commitLog.getData(slaveAckOffset) 读取并写入 socket
}
```

**关键配置**（Master）：

```properties
brokerRole=ASYNC_MASTER   # SYNC_MASTER 要求所有 Slave 确认才返回成功
haListenPort=10912
slaveReadEnable=true      # 5.x 新增：允许消费者从 Slave 读，分担 Master 压力
```

**关键配置**（Slave）：

```properties
brokerRole=SLAVE
brokerId=1
haMasterAddress=<masterIP>:10912
```

**致命弱点**：Master 宕机后，Slave 不会自动升级为 Master，需要运维手动改配置重启。

---

### 3. DLedger 模式

**核心思路**：把 CommitLog 替换成 DLedger 的 Entry 文件（`DLedgerCommitLog`），用 Raft 协议保证多副本写入一致性，天然支持 Leader 选举。

```
DLedger = Raft 日志库（来自 openmessaging/dledger 项目）
DLedgerCommitLog = 把 CommitLog 的写入路径替换成 DLedger.appendAsLeader()
```

**源码骨架**（`DLedgerCommitLog.java`）：

```java
// 源码坐标：store/src/main/java/org/apache/rocketmq/store/dledger/DLedgerCommitLog.java

class DLedgerCommitLog extends CommitLog {
    DLedgerServer dLedgerServer;   // Raft 核心

    @Override
    public PutMessageResult putMessage(MessageExtBrokerInner msg) {
        // 1. 序列化消息为 bytes
        // 2. 调用 Raft Leader 追加日志
        AppendEntryResponse resp = dLedgerServer.appendAsLeader(bytes);
        // 3. Quorum(N/2+1) 副本确认后返回 offset
        // 4. 写入 ConsumeQueue / IndexFile（与普通模式相同）
        return buildResult(resp);
    }

    // Leader 选举由 DLedgerServer 内部 Raft 状态机驱动
    // 5s 无心跳 → Follower 发起选举 → Term+1 → 投票 → 新 Leader
}
```

**关键配置**：

```properties
enableDLegerCommitLog=true
dLegerGroup=RaftNode00
dLegerPeers=n0-<ip0>:40911;n1-<ip1>:40911;n2-<ip2>:40911
dLegerSelfId=n0          # 每个节点不同：n0 / n1 / n2
```

**⚠️ 重要限制**：
- CommitLog 文件格式与传统模式**不兼容**，迁移复杂
- 写入延迟比异步主从略高（需等 Quorum 确认）
- 5.x 官方推荐用 Controller 模式代替

---

### 4. Controller 模式（5.x 推荐）

**设计哲学**：把"选谁当 Master"这件事从 Broker 内部抽离，由独立的 **Controller** 集群（自身也用 Raft 保证高可用）来做。Broker 本身只负责存储，回归单一职责。

```
Controller = 外部选主器（类似 MySQL 的 MHA/Orchestrator）
SyncStateSet = 当前与 Master 保持同步的 Slave 集合（类似 MySQL 的半同步列表）
```

**源码骨架**（`ReplicasManager.java`）：

```java
// 源码坐标：broker/src/main/java/org/apache/rocketmq/broker/controller/ReplicasManager.java

class ReplicasManager {
    ControllerClient controllerClient;  // 与 Controller 集群通信

    // Broker 启动时：向 Controller 注册，申请 brokerId
    void start() {
        registerBroker();               // → Controller 分配 brokerId，决定 Master/Slave
        scheduleSyncBrokerMetadata();   // 定期上报 maxOffset，更新 SyncStateSet
    }

    // Master 宕机检测（由 Controller 侧触发）
    // Controller 从 SyncStateSet 中选出 commitLog offset 最大的 Slave → 晋升为 Master
    // 通知新 Master 调用 this.changeBrokerRole(MASTER)
    void changeBrokerRole(BrokerRole newRole) {
        brokerConfig.setBrokerRole(newRole);
        haService.updateHaMasterAddress(...);   // 通知其他 Slave 连接新 Master
    }
}
```

**Controller 配置**（`controller.conf`）：

```properties
controllerDLegerGroup=controllerGroup
controllerDLegerPeers=n0-<ip0>:9878;n1-<ip1>:9878;n2-<ip2>:9878
controllerDLegerSelfId=n0
enableElectUncleanMaster=false   # false=只从 SyncStateSet 选主（强一致）
                                 # true=SyncStateSet 为空时允许选落后节点（高可用优先）
```

**Broker 配置**（`broker.conf` 追加）：

```properties
enableControllerMode=true
controllerAddr=<ct1>:9878;<ct2>:9878;<ct3>:9878
```

**与 DLedger 对比**：

| 维度 | DLedger | Controller |
|------|---------|------------|
| 自动选主 | ✅ Raft 内置 | ✅ 外部 Controller |
| CommitLog 格式 | 专有格式 | **与传统主从兼容** |
| 存量数据迁移 | 困难 | 平滑（改配置重启） |
| 额外运维组件 | 无 | Controller 集群 |
| 5.x 官方推荐 | ❌（逐步弃用） | ✅ |

---

### 5. Proxy 模式

**解决的问题**：RocketMQ 原生 Remoting 协议是私有二进制协议，多语言 SDK 实现成本高、维护困难。Proxy 在 Broker 前面增加一层**协议翻译**，对外暴露 gRPC（标准 HTTP/2）。

```
Producer(Go/Python/Node)
    │  gRPC (port 8081)
    ▼
  Proxy ──── PopMessage/AckMessage/SendMessage → Broker (Remoting)
    │
    └─ Remoting 协议 (port 8080) ← Java 老客户端直连
```

**PopCK（Pop Consume CheckPoint）核心机制**：

Proxy 为每个消费者维护一个 **PopCK**：消息被 Pop 出后，Proxy 持有这个"借条"（CheckPoint），若超时未 Ack，Proxy 重新投递，不依赖 Broker 侧的 RebalanceService。

```java
// 源码坐标：proxy/src/main/java/org/apache/rocketmq/proxy/service/message/LocalMessageService.java

// Pop 流程（简化）
CompletableFuture<PopResult> popMessage(ProxyContext ctx, ...) {
    // 1. 向 Broker 发送 POP_MESSAGE 请求（Remoting 协议）
    // 2. Broker 返回消息 + receiptHandle（编码了 offset + 超时时间）
    // 3. Proxy 记录 PopCK: <receiptHandle, deadline>
    // 4. 将消息转为 gRPC 格式返回给客户端
}

// Ack 流程
CompletableFuture<AckResult> ackMessage(ProxyContext ctx, String receiptHandle, ...) {
    // 1. 解析 receiptHandle 找到 Broker + offset
    // 2. 向 Broker 发送 ACK_MESSAGE
    // 3. 从 PopCK 中删除记录
}
```

**Proxy 配置**（`rmq-proxy.json`）：

```json
{
  "rocketMQClusterName": "DefaultCluster",
  "namesrvAddr": "127.0.0.1:9876",
  "grpcServerPort": 8081,
  "remotingListenPort": 8080,
  "proxyMode": "CLUSTER"
}
```

---

## 🧪 Demo 演练

### 前置条件

- JDK 8+ 和 Maven 3.6+
- （可选）RocketMQ 5.3.0 已安装

### 步骤

```bash
# 克隆仓库（若已有则跳过）
git clone https://github.com/apache/rocketmq.git
cd docs/learning/lesson-04/demo

# 编译
mvn clean package -DskipTests -q

# 场景A：无集群（离线学习模式）
java -jar target/lesson-04-demo-1.0.0.jar fake:9999
# 输出各形态配置说明

# 场景B：有单机集群
java -jar target/lesson-04-demo-1.0.0.jar 127.0.0.1:9876
# 预期输出：【单机模式】

# 场景C：有主从集群（参考 demo/README.md 搭建）
java -jar target/lesson-04-demo-1.0.0.jar 127.0.0.1:9876
# 预期输出：【主从模式（传统）】
```

### 验证 Mermaid 图

在支持 Mermaid 的环境（如 VS Code + Mermaid 插件、GitHub）打开以下文件，验证拓扑图是否正确渲染：

```bash
ls diagrams/
# standalone.mmd  master-slave.mmd  dledger.mmd  controller.mmd  proxy.mmd
```

---

## 🧠 架构师 3 问 · 附参考答案

### Q1：DLedger 和 Controller 模式都能自动选主，生产环境该选哪个？

**参考答案**：选 **Controller 模式**。原因如下：

1. **存储格式**：DLedger CommitLog 是专有格式，升级后若需回退到传统模式，数据迁移极为复杂。Controller 模式复用普通 CommitLog，可平滑升降级。
2. **性能**：DLedger 每条消息写入都需要 Raft Quorum 确认（等同 SYNC_MASTER），写入延迟约为异步主从的 1.5~2 倍。Controller 模式在 ASYNC_MASTER 场景下性能与传统主从相当。
3. **官方路线**：RocketMQ 5.x Roadmap 中 DLedger 模式逐步减少新功能支持，Controller 模式是未来方向。

**思维点评**：不要被"Raft 更高级"的光环迷惑。技术选型的核心是**可运维性和迁移成本**，而非算法优雅度。

---

### Q2：传统主从模式，Master 宕机后到服务恢复，预估需要多长时间？能优化到什么程度？

**参考答案**：

**默认情况**（不优化）：
1. 运维收到告警：2~5 分钟（依赖监控水平）
2. 确认 Master 宕机、决定切换方案：5~10 分钟
3. 修改 Slave 配置（`brokerRole=ASYNC_MASTER`）、重启 Slave：3~5 分钟
4. **总计：10~20 分钟** 的服务降级（生产者发消息失败，消费者正常因可从 Slave 消费）

**优化到自动切换（Controller 模式）**：30 秒内完成选主（Controller 检测心跳超时默认 10s，选主过程约 5~10s，通知新 Master 约 5s）。

**短期加固建议**（不升级 Controller 的情况下）：
- `slaveReadEnable=true`：消费者切 Slave，降低 Master 宕机对消费的影响
- 配置 NameServer 客户端超时（`namesrvLookupTimeout=3000`）：加快客户端感知 Master 下线
- 使用外部脚本（cron + mqadmin 命令）实现半自动切换，将 MTTR 压到 2~3 分钟

**思维点评**：RTO（Recovery Time Objective）是 SLA 承诺的核心指标。量化它，才能做出有数据支撑的选型决策。

---

### Q3：Proxy 引入后，原有的 Java 客户端（使用 Remoting 协议）是否需要改造？Proxy 自身如何保证高可用？

**参考答案**：

**Java 客户端改造**：
- **不强制改造**。Proxy 同时暴露 Remoting（8080）和 gRPC（8081）两种协议。原有 Java 客户端可以将 `namesrvAddr` 换成 Proxy 的 8080 端口（Proxy 透传 Remoting 协议），**0 代码改动**。
- 若要享受 gRPC 新特性（POP 消费模型、流式 API），需切换到 5.x 的 `rocketmq-client-java` gRPC SDK。

**Proxy 高可用**：
1. **无状态部署**：Proxy 不持久化任何数据（PopCK 在内存中，超时后 Broker 自动重投递）
2. **负载均衡**：在 Proxy 前置 Nginx/SLB，多个 Proxy 实例无状态水平扩展
3. **客户端快速感知**：配置 NameServer 地址（非 Proxy 地址）让客户端路由查询不依赖 Proxy；或配置多个 Proxy 地址，客户端随机选择

**思维点评**：Proxy 的引入增加了一跳网络延迟（通常 1ms 以内）。高性能场景（金融交易核心链路）可选择让 Java 客户端绕过 Proxy 直连 Broker；标准业务场景全走 Proxy 是更好的工程实践。

---

## 💎 架构师思维升华

### 本讲口诀（放进思维卡片盒）

1. **「选主三段论」**：能不能自动选主？选主源数据（SyncStateSet/Quorum）是否完整？选完后其他节点能否快速感知？——这三个问题可以评估任意 HA 方案的完整性

2. **「存储格式即迁移成本」**：一个系统选择了新的存储格式（DLedger、TieredStore），就是选择了未来的迁移代价。不要为了技术先进性牺牲可运维性

3. **「Proxy 是协议网关，不是 API 网关」**：Proxy 负责协议翻译和 PopCK 管理，不做鉴权、限流、路由。把它当 API 网关使用会做出错误的高可用设计

4. **「MTTR 比 MTBF 更值得优化」**：传统主从不是"会宕机"，而是"宕机后恢复慢"。量化 MTTR，让 HA 选型有数据基础

5. **「单机不是坏味道，无监控才是」**：开发环境单机完全合理，但它必须和生产拓扑保持行为一致。用 Docker Compose 本地跑主从/DLedger 可以提前发现拓扑敏感 Bug

---

## 📚 延伸阅读

| 资源 | 链接 | 说明 |
|------|------|------|
| RocketMQ Controller 设计文档 | [GitHub](https://github.com/apache/rocketmq/blob/develop/docs/en/controller/design.md) | Controller 模式的详细设计，含 SyncStateSet 状态机 |
| DLedger 论文实现 | [dledger repo](https://github.com/openmessaging/dledger) | Raft 实现细节，理解 DLedger CommitLog 的基础 |
| HAService 源码 | `store/src/main/java/.../store/ha/HAService.java` | 主从同步的心脏，理解 HAClient/HAConnection 双线程模型 |
| ReplicasManager 源码 | `broker/src/main/java/.../broker/controller/ReplicasManager.java` | Controller 模式 Broker 侧核心逻辑 |
| RocketMQ 5.x 部署文档 | [官方 Deploy Guide](https://rocketmq.apache.org/docs/deploymentOperations/01deploy) | 含 Controller 模式的完整部署步骤 |
| RocketMQ Proxy 设计 | `proxy/src/main/java/.../proxy/` | gRPC 协议栈 + PopCK 管理实现 |

---

> 🔖 **下一讲预告**：第05讲——源码工程结构：24 个模块都在干什么  
> 我们将从宏观到微观，给每个模块画一张"职责卡片"，建立源码导读的第一张地图。
