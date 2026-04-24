# mqadmin 命令速查手册（lesson-09 Demo）

## 环境准备

```bash
# 确认RocketMQ已启动
# 方式1：使用发行包
export ROCKETMQ_HOME=/path/to/rocketmq-5.3.0
export PATH=$ROCKETMQ_HOME/bin:$PATH

# 方式2：从源码编译后
export ROCKETMQ_HOME=/path/to/rocketmq
export PATH=$ROCKETMQ_HOME/distribution/target/rocketmq-5.3.0/rocketmq-5.3.0/bin:$PATH

# 验证环境
mqadmin help
```

---

## 完整命令速查表

| 命令 | 主要选项 | 说明 | 典型示例 |
|------|----------|------|----------|
| `topicList` | `-n namesrv` `-c cluster` | 列出所有Topic | `mqadmin topicList -n localhost:9876` |
| `topicStatus` | `-n namesrv` `-t topic` | 查看Topic各Queue的Offset | `mqadmin topicStatus -n localhost:9876 -t LessonTopic` |
| `topicClusterList` | `-n namesrv` `-t topic` | 查看Topic所在集群 | `mqadmin topicClusterList -n localhost:9876 -t LessonTopic` |
| `updateTopic` | `-n namesrv` `-t topic` `-c cluster` `-r readQueueNums` `-w writeQueueNums` | 创建或更新Topic | `mqadmin updateTopic -n localhost:9876 -t NewTopic -c DefaultCluster -r 8 -w 8` |
| `deleteTopic` | `-n namesrv` `-t topic` `-c cluster` | 删除Topic | `mqadmin deleteTopic -n localhost:9876 -t OldTopic -c DefaultCluster` |
| `clusterList` | `-n namesrv` `-i interval` | 查看集群信息（Broker列表、TPS等） | `mqadmin clusterList -n localhost:9876` |
| `brokerStatus` | `-n namesrv` `-b brokerAddr` | 查看单个Broker详细状态 | `mqadmin brokerStatus -n localhost:9876 -b 192.168.1.100:10911` |
| `brokerConfig` | `-n namesrv` `-b brokerAddr` | 查看Broker配置项 | `mqadmin brokerConfig -n localhost:9876 -b 192.168.1.100:10911` |
| `updateBrokerConfig` | `-n namesrv` `-b brokerAddr` `-k key` `-v value` | 动态修改Broker配置 | `mqadmin updateBrokerConfig -n localhost:9876 -b 192.168.1.100:10911 -k fileReservedTime -v 48` |
| `consumerProgress` | `-n namesrv` `-g group` | 查看消费进度和积压量 | `mqadmin consumerProgress -n localhost:9876 -g LessonConsumerGroup` |
| `consumerStatus` | `-n namesrv` `-g group` | 查看Consumer实例状态 | `mqadmin consumerStatus -n localhost:9876 -g LessonConsumerGroup` |
| `updateSubGroup` | `-n namesrv` `-g group` `-b brokerAddr` | 更新订阅组配置 | `mqadmin updateSubGroup -n localhost:9876 -g MyGroup -b 192.168.1.100:10911` |
| `deleteSubGroup` | `-n namesrv` `-g group` `-b brokerAddr` | 删除订阅组 | `mqadmin deleteSubGroup -n localhost:9876 -g OldGroup -b 192.168.1.100:10911` |
| `skipAccumulateSubscription` | `-n namesrv` `-g group` `-t topic` | 跳过所有积压消息 | `mqadmin skipAccumulateSubscription -n localhost:9876 -g MyGroup -t MyTopic` |
| `queryMsgById` | `-n namesrv` `-i msgId` | 根据msgId查询消息 | `mqadmin queryMsgById -n localhost:9876 -i 7F000001XXXX...` |
| `queryMsgByKey` | `-n namesrv` `-t topic` `-k key` | 根据消息Key查询 | `mqadmin queryMsgByKey -n localhost:9876 -t LessonTopic -k order_123` |
| `queryMsgByOffset` | `-n namesrv` `-t topic` `-b brokerName` `-i queueId` `-o offset` | 根据Offset查询消息 | `mqadmin queryMsgByOffset -n localhost:9876 -t LessonTopic -b broker-a -i 0 -o 100` |
| `queryMsgByUniqueKey` | `-n namesrv` `-i uniqueKey` `-t topic` | 根据uniqKey查询 | `mqadmin queryMsgByUniqueKey -n localhost:9876 -t LessonTopic -i XXXX` |
| `printMsg` | `-n namesrv` `-t topic` | 实时打印Topic消息 | `mqadmin printMsg -n localhost:9876 -t LessonTopic` |
| `resetOffsetByTime` | `-n namesrv` `-g group` `-t topic` `-s timestamp` `-f force` | 重置消费位点到指定时间 | `mqadmin resetOffsetByTime -n localhost:9876 -g MyGroup -t MyTopic -s now-1h -f true` |
| `sendMessage` | `-n namesrv` `-t topic` `-p body` | 发送测试消息 | `mqadmin sendMessage -n localhost:9876 -t LessonTopic -p "hello"` |
| `consumeMessage` | `-n namesrv` `-t topic` `-n num` | 消费指定数量消息 | `mqadmin consumeMessage -n localhost:9876 -t LessonTopic -n 5` |

---

## 重要命令详细示例

### 1. topicList — 列出所有Topic

```bash
mqadmin topicList -n localhost:9876
```

**输出示例：**
```
#Cluster Name     #Topic                   #Consumer Group
DefaultCluster    %RETRY%LessonConsumerGroup
DefaultCluster    LessonTopic
DefaultCluster    RMQ_SYS_TRANS_HALF_TOPIC
DefaultCluster    SCHEDULE_TOPIC_XXXX
DefaultCluster    TBW102
```

> **说明：** 以 `%RETRY%` 开头的是重试Topic，以 `%DLQ%` 开头的是死信Topic，`RMQ_SYS_` 是系统内置Topic。

---

### 2. clusterList — 查看集群整体状态

```bash
mqadmin clusterList -n localhost:9876
```

**输出示例：**
```
#Cluster Name     #Broker Name          #BID  #Addr                  #Version         #InTPS(LOAD)    #OutTPS(LOAD)   #PCWait(ms)  #Hour  #SPACE
DefaultCluster    broker-a              0     192.168.1.100:10911    V5_3_0           1000.00(0,0ms)  800.00(0,0ms)   0            72     0.37
DefaultCluster    broker-a              1     192.168.1.101:10921    V5_3_0           0.00(0,0ms)     0.00(0,0ms)     0            72     0.37
DefaultCluster    broker-b              0     192.168.1.102:10911    V5_3_0           500.00(0,0ms)   400.00(0,0ms)   0            72     0.42
```

**字段说明：**
| 字段 | 含义 |
|------|------|
| `#BID` | BrokerID：0=Master，1,2...=Slave |
| `#InTPS` | 生产TPS（括号内：队列深度，延迟ms） |
| `#OutTPS` | 消费TPS |
| `#PCWait` | PageCache等待时间（>200ms需关注） |
| `#Hour` | 消息保留时长（小时） |
| `#SPACE` | 磁盘使用率（>0.9告警） |

---

### 3. topicStatus — 查看Topic队列分布和Offset

```bash
mqadmin topicStatus -n localhost:9876 -t LessonTopic
```

**输出示例：**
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

> **消息总数估算：** 所有Queue的(MaxOffset - MinOffset)之和 = 约99970条消息。

---

### 4. consumerProgress — 查看消费进度（最重要！）

```bash
mqadmin consumerProgress -n localhost:9876 -g LessonConsumerGroup
```

**输出示例：**
```
#Topic                    #Broker Name           #QID  #Broker Offset  #Consumer Offset  #Client Host           #Diff     #Timestamp
LessonTopic               broker-a               0     12500           12000             192.168.1.200@12345    500       2024-01-15 10:30:40
LessonTopic               broker-a               1     12480           12480             192.168.1.200@12345    0         2024-01-15 10:30:44
LessonTopic               broker-a               2     12510           12100             192.168.1.201@23456    410       2024-01-15 10:30:39
LessonTopic               broker-a               3     12490           12490             192.168.1.201@23456    0         2024-01-15 10:30:43
LessonTopic               broker-b               0     12520           12520             192.168.1.200@12345    0         2024-01-15 10:30:45
LessonTopic               broker-b               1     12470           11970             192.168.1.200@12345    500       2024-01-15 10:30:38
LessonTopic               broker-b               2     12505           12505             192.168.1.201@23456    0         2024-01-15 10:30:45
LessonTopic               broker-b               3     12495           12195             192.168.1.201@23456    300       2024-01-15 10:30:35

Consume TPS: 850.00
DiffTotal: 1710
```

**字段说明：**
| 字段 | 含义 | 关注点 |
|------|------|--------|
| `#Broker Offset` | Broker中该Queue的最大Offset | 生产端进度 |
| `#Consumer Offset` | Consumer已消费到的Offset | 消费端进度 |
| `#Diff` | `BrokerOffset - ConsumerOffset` = **积压量** | 核心指标！ |
| `#Client Host` | 负责消费该Queue的Consumer实例 | 排查消费卡顿 |
| `#Timestamp` | 最近一次消费时间 | 判断消费是否停滞 |

**积压量判断标准：**
- `Diff = 0`：无积压，消费正常 ✅
- `0 < Diff < 10000`：轻微积压，观察趋势 ⚠️
- `Diff > 100000`：严重积压，需立即处理 🚨

---

### 5. brokerStatus — Broker详细状态

```bash
mqadmin brokerStatus -n localhost:9876 -b 192.168.1.100:10911
```

**关键输出字段：**
```
bootTimestamp               : 2024-01-14 08:00:00
msgPutTotalTodayMorning     : 5000000
msgPutTotalTodayNow         : 8500000
msgGetTotalTodayMorning     : 4800000
msgGetTotalTodayNow         : 8200000
putTps                      : 1023.45
getTransferredTps           : 821.67
pageCacheLockTimeMills      : 0
commitLogDirCapacity         : 总计:500.0GB 空闲:312.5GB
commitLogMinOffset          : 0
commitLogMaxOffset          : 5000000
remainHowManyDataToFlush    : 0
remainHowManyDataToCommit   : 0
```

**关注指标：**
- `putTps` / `getTransferredTps`：生产/消费TPS
- `pageCacheLockTimeMills`：PageCache锁定时间，>200ms说明磁盘IO瓶颈
- `commitLogDirCapacity`：磁盘容量，空闲比例<20%需要扩容
- `commitLogMaxOffset - commitLogMinOffset`：CommitLog存储的消息范围

---

### 6. queryMsgById — 根据msgId查询消息

```bash
mqadmin queryMsgById -n localhost:9876 -i 7F0000017F300000000000000000003C
```

**输出示例：**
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

---

### 7. resetOffsetByTime — 重置消费位点

```bash
# 重置到1小时前（timestamp格式：yyyyMMddHHmmss 或 now-Xh）
mqadmin resetOffsetByTime \
  -n localhost:9876 \
  -g LessonConsumerGroup \
  -t LessonTopic \
  -s 20240115092530 \
  -f true

# -f true  = 强制重置（Consumer在线时也重置）
# -f false = 只修改Broker端Offset，Consumer重启后生效（更安全）
```

**输出示例：**
```
rollback consumer offset by specified group[LessonConsumerGroup], topic[LessonTopic], force[true], timestamp[20240115092530]
rollback consumer offset by specified group[LessonConsumerGroup], topic[LessonTopic], force[true], timestamp[20240115092530], broker addr[192.168.1.100:10911]
{
  "LessonTopic@broker-a@0": 9800,
  "LessonTopic@broker-a@1": 9780,
  "LessonTopic@broker-a@2": 9820,
  "LessonTopic@broker-a@3": 9790
}
```

> ⚠️ **警告：** 重置位点会导致消息重复消费，生产环境必须确保消费端有幂等处理！

---

## 运维场景对照表

| 运维场景 | 使用命令 | 关键参数 |
|----------|----------|----------|
| 新业务上线，创建Topic | `updateTopic` | `-r 8 -w 8`（8个读写队列） |
| 查看消息积压是否严重 | `consumerProgress` | 看`#Diff`列合计 |
| 消费停滞，排查哪个实例卡住 | `consumerProgress` + `consumerStatus` | 看`#Client Host`和最后消费时间 |
| 消息发送失败，排查Broker | `brokerStatus` | 看`putTps`和`pageCacheLockTimeMills` |
| 磁盘快满，查看消息积压 | `brokerStatus` | 看`commitLogDirCapacity` |
| 需要重放历史消息 | `resetOffsetByTime` | `-s`指定时间，`-f false`安全模式 |
| 消息积压严重，快速跳过 | `skipAccumulateSubscription` | 跳过所有积压，从最新开始消费 |
| 根据业务ID查消息 | `queryMsgByKey` | 生产时需设置MessageKey |
| 线上问题，查具体消息内容 | `queryMsgById` | msgId来自日志或消息轨迹 |
| 动态调整消息保留时长 | `updateBrokerConfig` | `-k fileReservedTime -v 48` |
| 验证集群主从同步状态 | `clusterList` | 看Slave的`slaveFallBehind` |

---

## 常见故障排查命令序列

### 场景1：消费积压报警

```bash
# Step 1: 确认积压量和积压队列
mqadmin consumerProgress -n localhost:9876 -g AlarmConsumerGroup

# Step 2: 查看Consumer实例是否在线
mqadmin consumerStatus -n localhost:9876 -g AlarmConsumerGroup

# Step 3: 查看对应Broker的TPS（确认是生产快还是消费慢）
mqadmin brokerStatus -n localhost:9876 -b <broker-addr>
# 重点看: putTps vs getTransferredTps

# Step 4a: 如果是消费慢 → 增加Consumer实例（不超过Queue数）
# Step 4b: 如果是生产快 → 评估是否需要触发限流或扩容

# Step 5: 实时监控积压变化（每5秒刷新一次）
watch -n 5 "mqadmin consumerProgress -n localhost:9876 -g AlarmConsumerGroup | tail -3"
```

### 场景2：消息丢失排查

```bash
# Step 1: 查看Topic的Offset范围（确认消息是否写入）
mqadmin topicStatus -n localhost:9876 -t OrderTopic

# Step 2: 查看生产进度
mqadmin brokerStatus -n localhost:9876 -b <broker-addr>
# 重点看: putTps 和 msgPutTotalTodayNow

# Step 3: 根据时间范围查消息（如果知道大概时间）
# 先确定Offset，再查具体消息
mqadmin queryMsgByOffset -n localhost:9876 -t OrderTopic -b broker-a -i 0 -o <offset>

# Step 4: 根据消息Key查询（如果设置了MessageKey）
mqadmin queryMsgByKey -n localhost:9876 -t OrderTopic -k order_99999
```

### 场景3：Broker磁盘告警

```bash
# Step 1: 查看磁盘使用情况
mqadmin brokerStatus -n localhost:9876 -b <broker-addr>
# 重点看: commitLogDirCapacity

# Step 2: 查看消息保留配置
mqadmin brokerConfig -n localhost:9876 -b <broker-addr> | grep fileReservedTime

# Step 3: 降低消息保留时长（从72h降到48h）
mqadmin updateBrokerConfig -n localhost:9876 -b <broker-addr> \
  -k fileReservedTime -v 48

# Step 4: 检查是否有Consumer严重落后导致无法清理
mqadmin consumerProgress -n localhost:9876
# 如果某Consumer积压严重且长时间不消费，考虑skipAccumulateSubscription

# Step 5: 验证配置已生效
mqadmin brokerConfig -n localhost:9876 -b <broker-addr> | grep fileReservedTime
```

### 场景4：重置消费位点（回溯消费）

```bash
# !! 生产环境必须先在测试环境验证幂等性 !!

# Step 1: 停止或暂停Consumer（降低consumeThreadMax到0，或停服）

# Step 2: 确认当前消费位点
mqadmin consumerProgress -n localhost:9876 -g MyConsumerGroup -t MyTopic

# Step 3: 执行重置（先用-f false，不强制）
mqadmin resetOffsetByTime \
  -n localhost:9876 \
  -g MyConsumerGroup \
  -t MyTopic \
  -s 20240115090000 \
  -f false

# Step 4: 验证Offset已重置
mqadmin consumerProgress -n localhost:9876 -g MyConsumerGroup -t MyTopic

# Step 5: 重启Consumer，观察消费日志

# Step 6: 10分钟后再次检查消费进度，确认正常
mqadmin consumerProgress -n localhost:9876 -g MyConsumerGroup -t MyTopic
```

---

## AdminApiDemo 运行方法

```bash
cd /Users/yuliang/Documents/rocketmq/docs/learning/lesson-09/demo

# 编译
mvn compile

# 运行（需要RocketMQ集群已启动）
mvn exec:java -Dexec.mainClass="demo.AdminApiDemo"
```

**预期输出：**
```
========== 1. topicList ==========
集群共有 12 个Topic:
  - LessonTopic
  - OrderTopic
  - ...

========== 2. clusterList ==========
集群名称             | Broker名称        | Master地址                | Slave地址
--------------------------------------------------------------------------------
DefaultCluster       | broker-a          | 192.168.1.100:10911       | 192.168.1.101:10921

========== 3. topicStatus ==========
Topic: LessonTopic
Queue | BrokerName           | MinOffset  | MaxOffset  | LastUpdateTime
--------------------------------------------------------------------------------
0     | broker-a             | 0          | 12500      | Mon Jan 15 10:30:45 CST 2024
...

========== 4. consumerProgress (积压量) ==========
ConsumerGroup: LessonConsumerGroup
Queue | BrokerOffset | ConsumerOffset | 积压量(Diff) | 积压时长(ms)
------------------------------------------------------------------------------------------
Queue0  | 12500        | 12500          | 0            | 150
...
总积压量: 0 条
✓  无积压，消费正常
```
