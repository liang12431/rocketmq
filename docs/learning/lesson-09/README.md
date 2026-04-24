# 第 09 讲：用 mqadmin 看清集群：topicList / clusterList / consumerProgress

---

## 🎯 学习目标

完成本讲后，你应当能够：

1. **能用 mqadmin 的 10+ 个命令查询集群状态、主题信息、消费进度**
   - 熟练使用 `topicList`、`clusterList`、`topicStatus`、`consumerProgress`、`brokerStatus` 等命令
   - 能根据命令输出快速判断集群健康状态和消息积压情况
   - 能用 `queryMsgById`、`queryMsgByKey` 在生产环境中快速定位具体消息

2. **能通过 MQAdminExt Java API 编程查询集群信息，集成到监控系统**
   - 理解 `DefaultMQAdminExt` 与 mqadmin CLI 命令的对应关系
   - 能编写代码调用 `examineConsumeStats()`、`examineBrokerClusterInfo()` 等 API
   - 能将查询结果接入 Prometheus / Grafana 等监控体系

3. **能用 consumerProgress 快速定位消费积压并计算积压量**
   - 理解 `Diff = brokerOffset - consumerOffset` 的含义和计算方法
   - 能区分"消费慢"和"生产快"两种积压原因并给出对应处置方案
   - 能安全使用 `resetOffsetByTime` 进行消费位点回溯

---

## 🧭 抽象心象

### mqadmin 是 RocketMQ 的 DBA 工具

如果你用过 MySQL，你一定熟悉 `mysql` 这个命令行客户端。DBA 用它来：
- 查看所有数据库：`SHOW DATABASES`
- 查看表结构：`DESCRIBE table_name`
- 分析慢查询：`SHOW PROCESSLIST`

**mqadmin 对于 RocketMQ，就是 `mysql` 对于 MySQL 的角色。**

| MySQL DBA | RocketMQ 运维 |
|-----------|---------------|
| `SHOW DATABASES` | `mqadmin topicList` |
| `SHOW TABLE STATUS` | `mqadmin topicStatus` |
| `SHOW PROCESSLIST` | `mqadmin consumerStatus` |
| `SHOW SLAVE STATUS` | `mqadmin clusterList`（看 Slave 落后量） |
| `SET GLOBAL slow_query_log=ON` | `mqadmin updateBrokerConfig` |

区别在于：mysql CLI 通过 SQL 协议与数据库通信，而 mqadmin 通过 **RemotingCommand（Netty 自定义协议）** 向 Broker 和 NameServer 发送请求，然后格式化输出结果。

### mqadmin 的本质：命令路由器

从数据结构角度看，mqadmin 的核心是一个 **`Map<String, SubCommand>`**，键是命令名，值是命令实现类：

```
mqadmin topicList -n localhost:9876
         ↑
         命令名 → commandTable.get("topicList") → TopicListSubCommand
                                                        ↓
                                                  MQAdminExt.fetchAllTopicList()
                                                        ↓
                                                  RemotingCommand → NameServer
```

每个 `SubCommand` 通过 `MQAdminExt`（本质是 `DefaultMQAdminExt`）发送请求。`DefaultMQAdminExt` 是所有管理操作的入口，封装了与 NameServer 和 Broker 的全部 RPC 调用。

### consumerProgress 的数学本质

消费积压量的本质是一个简单的减法：

```
积压量(Diff) = brokerOffset - consumerOffset
            = Broker中该Queue最大Offset - Consumer已消费到的Offset
```

当 `Diff > 0` 时，说明有消息等待被消费。当 `Diff` 持续增大，说明消费速度跟不上生产速度。

这个数字是 **SLA（服务等级协议）的晴雨表**：业务方通常会规定"消费延迟不超过 X 分钟"，而这个延迟时长就由 `Diff / 消费TPS` 决定。

---

## 🏗️ 架构拆解

### mqadmin → NameServer/Broker 请求路径

```mermaid
graph LR
    CLI["mqadmin CLI\n命令行工具"] -->|解析命令| Router["CommandRouter\nMap<String,SubCommand>"]
    Router -->|路由| CMD["SubCommand\n(e.g. ConsumerProgressSubCommand)"]
    CMD -->|调用| AdminExt["DefaultMQAdminExt\nMQAdminExt实现类"]
    AdminExt -->|RemotingCommand\nNETTY TCP| NS["NameServer\n:9876"]
    AdminExt -->|RemotingCommand\nNETTY TCP| Broker["Broker\n:10911"]
    NS -->|返回路由信息| AdminExt
    Broker -->|返回业务数据| AdminExt
    AdminExt -->|格式化输出| CLI
```

**两类请求目标：**
- **NameServer**：获取路由表、Topic 列表等元数据（轻量）
- **Broker**：获取消费进度、Broker 状态、消息内容等（重量级）

### 源码骨架

以下是 mqadmin 核心框架的简化骨架，来自 `tools/src/main/java/org/apache/rocketmq/tools/command/MQAdminStartup.java`：

```java
// mqadmin命令框架骨架
// tools/src/main/java/org/apache/rocketmq/tools/command/MQAdminStartup.java
class MQAdminStartup {
    Map<String, SubCommand> commandTable = new HashMap<>();

    void initCommand() {
        commandTable.put("topicList", new TopicListSubCommand());
        commandTable.put("clusterList", new ClusterListSubCommand());
        commandTable.put("consumerProgress", new ConsumerProgressSubCommand());
        // ... 100+ 命令，每个命令对应一个SubCommand实现类
    }

    void main(String[] args) {
        SubCommand cmd = commandTable.get(args[0]);  // 按命令名路由
        MQAdminExt adminExt = new DefaultMQAdminExt();
        adminExt.setNamesrvAddr(parseNamesrv(args));
        adminExt.start();           // 建立与NameServer的连接
        cmd.execute(adminExt, commandLine);  // 执行具体命令
        adminExt.shutdown();        // 释放连接
    }
}

// consumerProgress 骨架
// tools/src/main/java/org/apache/rocketmq/tools/command/consumer/ConsumerProgressSubCommand.java
void execute(MQAdminExt admin, CommandLine cmd) {
    String consumerGroup = cmd.getOptionValue("g");  // -g 参数

    // 1. 向Broker查询消费组的统计信息
    ConsumeStats stats = admin.examineConsumeStats(consumerGroup);

    // 2. 遍历每个Queue的统计数据
    for (Map.Entry<MessageQueue, OffsetWrapper> e : stats.getOffsetTable().entrySet()) {
        MessageQueue mq = e.getKey();
        OffsetWrapper wrapper = e.getValue();

        long brokerOffset = wrapper.getBrokerOffset();    // Broker中Queue的最大Offset
        long consumerOffset = wrapper.getConsumerOffset(); // Consumer已消费到的Offset
        long diff = brokerOffset - consumerOffset;         // 积压量！核心指标

        System.out.printf("Queue=%s diff=%d%n", mq, diff);
    }
}
```

### 源码坐标

| 文件 | 作用 |
|------|------|
| `tools/src/main/java/org/apache/rocketmq/tools/command/MQAdminStartup.java` | 命令注册和路由入口 |
| `tools/src/main/java/org/apache/rocketmq/tools/command/topic/TopicListSubCommand.java` | `topicList` 命令实现 |
| `tools/src/main/java/org/apache/rocketmq/tools/command/consumer/ConsumerProgressSubCommand.java` | `consumerProgress` 命令实现，积压量计算核心 |
| `tools/src/main/java/org/apache/rocketmq/tools/admin/DefaultMQAdminExt.java` | 管理 API 实现，封装所有 RPC 调用 |

### mqadmin 命令全景图

```mermaid
mindmap
  root((mqadmin))
    主题管理
      topicList
      topicStatus
      updateTopic
      deleteTopic
      topicClusterList
    集群管理
      clusterList
      brokerStatus
      brokerConfig
      updateBrokerConfig
    消费管理
      consumerProgress
      consumerStatus
      updateSubGroup
      deleteSubGroup
      skipAccumulateSubscription
    消息查询
      queryMsgById
      queryMsgByKey
      queryMsgByOffset
      queryMsgByUniqueKey
      printMsg
    运维工具
      resetOffsetByTime
      sendMessage
      consumeMessage
      exportMetrics
```

---

## 🧪 Demo 演练

### 环境准备

```bash
# 确认 RocketMQ 已启动
export ROCKETMQ_HOME=/path/to/rocketmq-5.3.0
export PATH=$ROCKETMQ_HOME/bin:$PATH

# 验证 mqadmin 可用
mqadmin help

# 设置环境变量（避免每次输入 -n）
export NAMESRV_ADDR=localhost:9876
```

---

### 演练 1：topicList — 列出所有 Topic

```bash
mqadmin topicList -n localhost:9876
```

**预期输出：**
```
#Cluster Name     #Topic                              #Consumer Group
DefaultCluster    %RETRY%LessonConsumerGroup
DefaultCluster    LessonTopic
DefaultCluster    RMQ_SYS_TRANS_HALF_TOPIC
DefaultCluster    SCHEDULE_TOPIC_XXXX
DefaultCluster    TBW102
```

**解读：**
- `%RETRY%XXX`：消费失败后的重试 Topic，每个消费组一个
- `%DLQ%XXX`：死信 Topic，重试 16 次后仍失败的消息进入此处
- `RMQ_SYS_`、`SCHEDULE_TOPIC_XXXX`：系统内置 Topic，勿删除
- `TBW102`：内置测试 Topic

**过滤只看业务 Topic：**
```bash
mqadmin topicList -n localhost:9876 | grep -v "^#" | grep -v "%" | grep -v "RMQ_SYS" | grep -v "SCHEDULE"
```

---

### 演练 2：clusterList — 查看集群状态

```bash
mqadmin clusterList -n localhost:9876
```

**预期输出：**
```
#Cluster Name     #Broker Name    #BID  #Addr                  #Version    #InTPS(LOAD)    #OutTPS(LOAD)   #PCWait(ms)  #Hour  #SPACE
DefaultCluster    broker-a        0     192.168.1.100:10911    V5_3_0      1023.45(0,0ms)  821.67(0,0ms)   0            72     0.37
DefaultCluster    broker-a        1     192.168.1.101:10921    V5_3_0      0.00(0,0ms)     0.00(0,0ms)     0            72     0.37
DefaultCluster    broker-b        0     192.168.1.102:10911    V5_3_0      512.34(0,0ms)   498.21(0,0ms)   0            72     0.42
```

**字段深度解读：**

| 字段 | 正常值 | 异常信号 |
|------|--------|----------|
| `#BID` | 0=Master，1=Slave | 若 Master 不在线，Slave 不会自动晋升（仅 DLedger 模式可以） |
| `#InTPS` | 业务峰值的 60-80% | 括号内 Load 持续>200ms 说明磁盘 IO 成瓶颈 |
| `#OutTPS` | 接近 InTPS | 远低于 InTPS 说明消费跟不上生产 |
| `#PCWait` | 0ms | >100ms 说明 PageCache 竞争激烈 |
| `#Hour` | 72（小时） | 过低会导致消息过早删除 |
| `#SPACE` | <0.75 | >0.85 告警，>0.95 停止接收消息 |

**实时监控（每 5 秒刷新）：**
```bash
mqadmin clusterList -n localhost:9876 -i 5
```

---

### 演练 3：topicStatus — 查看 Topic 的 Queue 分布和 Offset

```bash
mqadmin topicStatus -n localhost:9876 -t LessonTopic
```

**预期输出：**
```
#Broker Name           #QID  #Min Offset           #Max Offset             #Last Updated
broker-a               0     0                     12500                   2024-01-15 10:30:45
broker-a               1     0                     12480                   2024-01-15 10:30:44
broker-a               2     0                     12510                   2024-01-15 10:30:45
broker-a               3     0                     12490                   2024-01-15 10:30:43
broker-b               0     0                     12520                   2024-01-15 10:30:45
broker-b               1     0                     12470                   2024-01-15 10:30:44
broker-b               2     0                     12505                   2024-01-15 10:30:45
broker-b               3     0                     12495                   2024-01-15 10:30:43
```

**关键信息：**
- 该 Topic 共 **8 个 Queue**（2 个 Broker × 4 个 Queue）
- 消息总量约 = 各 Queue `(MaxOffset - MinOffset)` 之和 ≈ **99970 条**
- `#Last Updated` 时间接近当前时间说明该 Queue 仍有消息写入

**判断 Queue 分配是否均衡：**
```bash
# 如果某个Queue的MaxOffset远低于其他Queue，说明生产者的负载均衡有问题
mqadmin topicStatus -n localhost:9876 -t LessonTopic | awk '{print $2, $4}' | sort -k2 -n
```

---

### 演练 4：consumerProgress — 查看消费进度和积压量（最重要！）

```bash
mqadmin consumerProgress -n localhost:9876 -g LessonConsumerGroup
```

**预期输出：**
```
#Topic                    #Broker Name    #QID  #Broker Offset  #Consumer Offset  #Client Host           #Diff     #Timestamp
LessonTopic               broker-a        0     12500           12000             192.168.1.200@12345    500       2024-01-15 10:30:40
LessonTopic               broker-a        1     12480           12480             192.168.1.200@12345    0         2024-01-15 10:30:44
LessonTopic               broker-a        2     12510           12100             192.168.1.201@23456    410       2024-01-15 10:30:39
LessonTopic               broker-a        3     12490           12490             192.168.1.201@23456    0         2024-01-15 10:30:43

Consume TPS: 850.00
DiffTotal: 910
```

**积压量诊断流程：**

```
DiffTotal > 0？
    ├── 是 → Diff 在增大？
    │           ├── 是 → 消费跟不上，扩容 Consumer 实例
    │           └── 否（在减小） → 正在消化积压，观察
    └── 否 → 无积压，正常
```

**对比多次执行结果：**
```bash
# 间隔30秒执行两次，对比 DiffTotal 变化方向
mqadmin consumerProgress -n localhost:9876 -g LessonConsumerGroup | grep DiffTotal
sleep 30
mqadmin consumerProgress -n localhost:9876 -g LessonConsumerGroup | grep DiffTotal
```

**查看所有消费组的积压：**
```bash
# 遍历所有消费组（需要先获取消费组列表）
mqadmin consumerProgress -n localhost:9876
```

---

### 演练 5：brokerStatus — Broker 内存、磁盘、TPS 等指标

```bash
mqadmin brokerStatus -n localhost:9876 -b 192.168.1.100:10911
```

**关键字段解读：**
```
putTps                      : 1023.45        # 当前生产TPS
getTransferredTps           : 821.67         # 当前消费TPS
pageCacheLockTimeMills      : 0              # PageCache锁定时间(ms)，>200ms需关注
commitLogDirCapacity         : 总计:500.0GB 空闲:312.5GB   # 磁盘容量
commitLogMinOffset          : 0             # CommitLog最小Offset
commitLogMaxOffset          : 5000000       # CommitLog最大Offset
msgPutTotalTodayNow         : 8500000       # 今天累计生产消息数
msgGetTotalTodayNow         : 8200000       # 今天累计消费消息数
bootTimestamp               : 1705276800000 # Broker启动时间
```

**磁盘使用率计算：**
```
磁盘使用率 = (总容量 - 空闲容量) / 总容量
           = (500 - 312.5) / 500 = 37.5%  → 正常
```

**生产消费平衡检查：**
```
putTps(1023) vs getTransferredTps(821) → 差距21%
→ 说明消费稍慢于生产，可能存在轻微积压
```

---

### 演练 6：queryMsgById — 根据 msgId 查询消息

```bash
# msgId通常来自生产者日志或消息轨迹
mqadmin queryMsgById -n localhost:9876 -i 7F0000017F300000000000000000003C
```

**预期输出：**
```
OffsetID:          7F0000017F300000000000000000003C
Topic:             LessonTopic
Tags:              lesson09
Keys:              order_12345
StoreHost:         192.168.1.100:10911
BornHost:          192.168.1.200:54321
BornTime:          2024-01-15 10:25:30
StoreTime:         2024-01-15 10:25:30
QueueId:           2
QueueOffset:       100
ReconsumeTimes:    0
BodyLength:        128 Bytes
Body:              {"orderId":"12345","amount":99.99,"status":"PAID"}
```

**msgId 的结构（16进制）：**
```
7F000001  7F30   0000  00000000  0000003C
   ↑        ↑      ↑       ↑         ↑
Broker IP  端口   保留   CommitLog  偏移量
```

---

### 演练 7：resetOffsetByTime — 重置消费位点（运维神器）

```bash
# 重置到1小时前（timestamp格式：yyyyMMddHHmmss）
mqadmin resetOffsetByTime \
  -n localhost:9876 \
  -g LessonConsumerGroup \
  -t LessonTopic \
  -s 20240115092530 \
  -f false
```

**参数说明：**
- `-s`：目标时间戳（格式 yyyyMMddHHmmss，或使用 `-1` 表示最早可用）
- `-f false`：只修改 Broker 端存储的 offset，Consumer 重启后生效（**生产推荐**）
- `-f true`：强制推送给在线 Consumer 实例，立即生效（**有风险**）

**预期输出：**
```
rollback consumer offset by specified group[LessonConsumerGroup], topic[LessonTopic]
{
  "LessonTopic@broker-a@0": 9800,
  "LessonTopic@broker-a@1": 9780,
  "LessonTopic@broker-a@2": 9820,
  "LessonTopic@broker-a@3": 9790
}
```

> 输出的数字是重置后的 offset 值，即从该 offset 开始重新消费。

---

## 🧠 架构师 3 问

### Q1：consumerProgress 显示积压 100 万条，如何快速判断是消费慢还是生产快？

**具体操作步骤：**

**① 查看 Broker 的生产 TPS 和消费 TPS：**
```bash
mqadmin brokerStatus -n localhost:9876 -b <broker-addr> | grep -E "putTps|getTransferredTps"
# putTps = 生产速率
# getTransferredTps = 消费速率
```

**② 查看积压的时长趋势（difftime）：**
```bash
# 间隔60秒执行两次 consumerProgress，对比 DiffTotal 的变化
T1=$(mqadmin consumerProgress -n localhost:9876 -g MyGroup | grep DiffTotal | awk '{print $2}')
sleep 60
T2=$(mqadmin consumerProgress -n localhost:9876 -g MyGroup | grep DiffTotal | awk '{print $2}')
echo "Diff变化: $T1 → $T2"
# T2 > T1: 积压在增加 → 消费跟不上（消费慢）
# T2 < T1: 积压在减少 → 正在消化（生产暂时快于消费，但能追上）
# T2 ≈ T1: 持平 → 生产和消费速率接近但消费略慢
```

**③ 判断逻辑：**
```
putTps >> getTransferredTps + DiffTotal 持续增大
    → 生产速率远超消费速率 → 消费慢

putTps 突然大幅增加 + DiffTotal 短期内迅速膨胀
    → 生产突增（流量洪峰）→ 生产快
```

**④ 针对性解决方案：**
- **消费慢** → 增加 Consumer 实例数（不超过 Queue 数量，否则有 Consumer 空跑）；或增大 `consumeThreadMax`（单实例消费线程上限）
- **生产快** → 触发生产端限流（令牌桶/信号量）；或临时扩容 Broker 和 Consumer 双端

---

### Q2：用 resetOffsetByTime 把消费位点重置到 1 小时前，会对业务产生什么影响？如何安全操作？

**影响分析：**

重置位点到 1 小时前意味着：该时间段内**已经消费过的消息会被重新投递**。

| 场景 | 影响 |
|------|------|
| 消费端有幂等保护 | 重复消息被安全忽略，业务无感知 ✅ |
| 消费端无幂等 | 订单被重复创建、积分被重复发放等 ❌ |
| 下游有去重机制 | 部分可以容忍 ⚠️ |

**安全操作 SOP（5步）：**

```bash
# Step 1: 评估影响范围
mqadmin topicStatus -n localhost:9876 -t MyTopic
# 计算1小时内有多少条消息（MaxOffset当前值 - 1小时前的Offset估算）

# Step 2: 暂停 Consumer（降低流量冲击）
# 方式A：停止 Consumer 服务
# 方式B：动态降低消费线程数（如有配置中心支持）
mqadmin updateSubGroup -n localhost:9876 -g MyGroup -b <broker-addr> \
  -i true  # 设置从 Broker 拉取消息暂停

# Step 3: 执行重置（用 -f false，更安全）
mqadmin resetOffsetByTime \
  -n localhost:9876 -g MyGroup -t MyTopic \
  -s 20240115092530 -f false

# Step 4: 验证 Offset 已重置
mqadmin consumerProgress -n localhost:9876 -g MyGroup -t MyTopic

# Step 5: 重启 Consumer，观察日志
# 重点观察：消费速率是否正常、业务侧是否有重复处理告警
mqadmin consumerProgress -n localhost:9876 -g MyGroup -t MyTopic
```

**黄金原则：** 生产环境执行 `resetOffsetByTime` 前，**必须先在测试环境验证消费端幂等性**。

---

### Q3：mqadmin clusterList 中，一个 Broker 显示的 commitLogMinOffset 和 commitLogMaxOffset 相差很大，说明什么？

**现象解读：**

```
commitLogMinOffset: 0
commitLogMaxOffset: 50,000,000
差值 = 50,000,000
```

这意味着该 Broker 的 CommitLog 中存储了大量历史消息，从 Offset 0 到 50,000,000 的消息**都还在磁盘上没有被清理**。

**磁盘占用估算：**
```
估算磁盘使用 = (maxOffset - minOffset) × 平均消息大小
           = 50,000,000 × 1KB（假设平均消息1KB）
           = 约 50GB
```

**为什么消息没有被清理？**

RocketMQ 默认按**时间**清理 CommitLog（`fileReservedTime`，默认 72 小时），但有一个前提：**没有 Consumer 的消费 Offset 落后于该文件的最小 Offset**，否则不会清理（防止消息丢失）。

**需要关注的事项：**

1. **磁盘剩余空间**
   ```bash
   mqadmin brokerStatus -n localhost:9876 -b <addr> | grep commitLogDirCapacity
   # 若空闲 < 20%，需立即处理
   ```

2. **是否有 Consumer 严重落后**
   ```bash
   mqadmin consumerProgress -n localhost:9876 | sort -k8 -rn | head -5
   # 找出积压最多的消费组
   ```

3. **消息保留配置是否合理**
   ```bash
   mqadmin brokerConfig -n localhost:9876 -b <addr> | grep fileReservedTime
   ```

**应对方案：**

```bash
# 方案1：降低消息保留时长
mqadmin updateBrokerConfig -n localhost:9876 -b <addr> \
  -k fileReservedTime -v 48  # 从72h降到48h

# 方案2：跳过严重落后的消费组积压
mqadmin skipAccumulateSubscription \
  -n localhost:9876 -g StalledConsumerGroup -t MyTopic

# 方案3：扩容磁盘（长期方案）
```

---

## 💎 架构师思维升华

### 5 条运维箴言

> **"积压量 = brokerOffset - consumerOffset，这个差值是 SLA 的晴雨表"**

消息队列的核心价值是"解耦和削峰"，但削峰有代价——积压。积压量（Diff）不是坏事，可控的积压是正常的；持续增大的积压才是警报。建立积压量的阈值告警（如 >10万 触发一级告警，>100万 触发二级），是 MQ 系统运营成熟度的体现。

---

> **"clusterList 看整体，brokerStatus 看单机，consumerProgress 看业务"**

三层诊断法：
- `clusterList`：鸟瞰图，发现哪台 Broker 异常（TPS 骤降、磁盘告警）
- `brokerStatus`：显微镜，深入单台 Broker 的 PageCache、CommitLog 细节
- `consumerProgress`：业务视角，哪个消费组积压、哪个 Queue 的消费者掉线

运维时按此顺序从上到下诊断，能快速定位问题层次。

---

> **"resetOffsetByTime 是双刃剑：能治消费问题，也能制造重复——幂等是前提"**

`resetOffsetByTime` 是 RocketMQ 提供的强大运维工具，能解决：
- 消费代码 Bug 修复后重跑历史数据
- 消费组误操作导致消息跳过
- 数据对账需要重新消费特定时间段

但它本质是"让消息重新被消费"，没有幂等保护的消费者会重复处理业务。**幂等是使用这个工具的前提条件，不是可选项。**

---

> **"mqadmin 是运维工具，MQAdminExt 是监控集成的桥梁"**

mqadmin CLI 适合人工排查，但生产环境需要**自动化监控**。`MQAdminExt` Java API 让你能将 RocketMQ 的所有指标集成到：
- **Prometheus**：定时调用 API，推送指标到 Pushgateway
- **Grafana**：可视化积压量曲线、TPS 趋势
- **告警系统**：当 `totalDiff > threshold` 时触发 PagerDuty / 钉钉告警

这才是 `AdminApiDemo.java` 的真正价值——它是监控集成的模板。

---

> **"Queue 数决定消费并发上限，提前用 topicStatus 诊断，而不是出事后救火"**

RocketMQ 的消费并发上限 = Topic 的 Queue 数量（每个 Queue 同一时刻只能被一个 Consumer 实例消费）。

```
消费并发上限 = min(Consumer实例数, Queue数)
```

**容量规划时需要提前算好：**
```bash
# 查看Topic当前Queue数
mqadmin topicStatus -n localhost:9876 -t MyTopic | grep -c "broker"

# 如果预期消费并发需求是16，但Queue数只有8
# → 需要提前用 updateTopic 调整Queue数
mqadmin updateTopic -n localhost:9876 -t MyTopic -c DefaultCluster -r 16 -w 16
```

**注意：** Queue 数可以增加，但建议不要减少（减少会导致部分 Queue 无法被消费）。

---

## 📚 延伸阅读

### 官方文档

- [RocketMQ 运维命令参考](https://rocketmq.apache.org/docs/deploymentOperations/13mqadmin/)
- [RocketMQ 管理 API 文档](https://rocketmq.apache.org/docs/sdk/01overview/)
- [RocketMQ Dashboard（图形化替代 mqadmin）](https://github.com/apache/rocketmq-dashboard)

### 源码阅读路径

按以下顺序阅读源码，理解 mqadmin 的完整调用链：

1. **入口**：`tools/src/main/java/org/apache/rocketmq/tools/command/MQAdminStartup.java`
   - 看 `initCommand()` 了解所有命令的注册

2. **核心命令**：`ConsumerProgressSubCommand.java`
   - 看 `execute()` 了解积压量的计算逻辑

3. **API 层**：`tools/src/main/java/org/apache/rocketmq/tools/admin/DefaultMQAdminExt.java`
   - 看 `examineConsumeStats()` 了解如何向 Broker 请求数据

4. **Broker 端**：`broker/src/main/java/org/apache/rocketmq/broker/processor/AdminBrokerProcessor.java`
   - 看 `getConsumeStats()` 了解 Broker 如何计算和返回积压数据

### 相关工具

| 工具 | 说明 |
|------|------|
| [RocketMQ Dashboard](https://github.com/apache/rocketmq-dashboard) | 图形化管理界面，mqadmin 的 Web 版 |
| [RocketMQ Exporter](https://github.com/apache/rocketmq-exporter) | 将 RocketMQ 指标导出到 Prometheus |
| [RocketMQ Console](https://github.com/apache/rocketmq-externals) | 老版本 Web 控制台（已被 Dashboard 替代） |

### 与本讲相关的其他讲次

| 讲次 | 关联内容 |
|------|----------|
| 第 07 讲 | NameServer 路由表，理解 mqadmin 向 NameServer 查询的数据结构 |
| 第 08 讲 | Consumer 消费模式，理解 consumerProgress 中 Consumer Offset 的来源 |
| 第 10 讲 | Consumer 重试机制，理解 `%RETRY%` Topic 在 topicList 中出现的原因 |
| 第 15 讲 | 消息存储 CommitLog，理解 commitLogMinOffset/MaxOffset 的含义 |
| 第 20 讲 | 监控告警体系，将本讲的 MQAdminExt API 集成到监控系统 |

---

## 本讲小结

```
mqadmin = mysql CLI + SHOW STATUS + SHOW PROCESSLIST + ALTER TABLE
                              ↓
           通过 RemotingCommand 查询 NameServer 和 Broker
                              ↓
           最核心指标：Diff = brokerOffset - consumerOffset（积压量）
                              ↓
           编程接口：DefaultMQAdminExt → 监控系统集成
```

掌握 mqadmin 是 RocketMQ 运维的基本功。从 `clusterList` 鸟瞰集群，到 `consumerProgress` 精确定位积压，再到 `resetOffsetByTime` 手术式运维——这套工具链能让你在生产问题面前从容不迫。

下一讲，我们将深入 **Consumer 的重试机制**，理解为什么消费失败后消息会进入 `%RETRY%` Topic，以及如何配置合理的重试策略。
