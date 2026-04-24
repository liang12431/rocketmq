# Apache RocketMQ 100 讲 · 完整大纲

> 每讲固定产出：**Demo + 讲义 README + Mermaid 图 + 架构师 3 问**。
> 源码基线：本仓库 `apache/rocketmq`（5.x，含 controller / proxy / tieredstore / auth）。

---

## 阶段一 · 入门与全局观（01–10）

| # | 标题 | 核心产出 |
| --- | --- | --- |
| 01 | 为什么需要消息中间件：从单体到异步解耦 | 同步 vs 异步对比 Demo；MQ 三大价值图 |
| 02 | RocketMQ 全景图：NameServer / Broker / Producer / Consumer / Proxy | 全景架构图；模块职责表 |
| 03 | 核心概念：Topic / Queue / Tag / Group / Offset | 概念关系图；一图看懂"一条消息的一生" |
| 04 | 部署形态对比：单机 / 主从 / DLedger / Controller / Proxy | 5 种部署拓扑图 |
| 05 | 源码工程结构：24 个模块都在干什么 | 模块依赖图；导读清单 |
| 06 | 搭建开发环境：IDEA 调试 NameServer + Broker | 一键启动脚本；断点调试视频脚本 |
| 07 | 第一个 Producer：同步 / 异步 / 单向发送 | 3 种发送模式 Demo |
| 08 | 第一个 Consumer：Push / Pull / Lite Pull | 3 种消费模式 Demo |
| 09 | 用 `mqadmin` 看清集群：topicList / clusterList / consumerProgress | 常用命令速查表 |
| 10 | 架构师视角：MQ 选型方法论（Kafka / RabbitMQ / Pulsar / RocketMQ） | 选型决策树 |

## 阶段二 · 通信与协议（11–20）

| # | 标题 | 核心产出 |
| --- | --- | --- |
| 11 | Netty 基础回顾：Reactor 线程模型 | 手写 EchoServer |
| 12 | `remoting` 模块总览：NettyRemotingServer / Client | 类图 |
| 13 | RemotingCommand 协议格式：header + body + 序列化 | 抓包解析 Demo |
| 14 | RequestCode：一张表看懂 Broker 对外 API | RequestCode 分类表 |
| 15 | 同步 / 异步 / Oneway 三种 RPC 实现原理 | 时序图 + 源码走读 |
| 16 | NettyEventExecutor 与业务线程池隔离 | 线程模型图 |
| 17 | 半包/粘包处理：LengthFieldBasedFrameDecoder | 故障复现 Demo |
| 18 | TLS / SSL 通道加密如何接入 | 开关配置 Demo |
| 19 | Remoting 的扩展点：RPCHook / ChannelEventListener | 自定义 Hook Demo |
| 20 | 架构师视角：自研一个轻量 RPC 要做哪些事 | "小 Remoting"骨架代码 |

## 阶段三 · NameServer 与路由（21–27）

| # | 标题 | 核心产出 |
| --- | --- | --- |
| 21 | 为什么 RocketMQ 不用 ZooKeeper | AP vs CP 对比表 |
| 22 | NameServer 启动流程源码走读 | 启动时序图 |
| 23 | Broker 注册与心跳：RouteInfoManager 数据结构 | 五张 HashMap 解剖图 |
| 24 | 客户端如何拉取路由 & 本地缓存刷新 | 路由拉取流程图 |
| 25 | Topic 路由变更的传播延迟与一致性问题 | 故障实验 Demo |
| 26 | 动手实现一个 mini NameServer | 200 行 Demo |
| 27 | 架构师视角：注册中心的 8 个设计维度 | 对比 ZK / Nacos / Eureka |

## 阶段四 · Producer 与 Consumer（28–42）

| # | 标题 | 核心产出 |
| --- | --- | --- |
| 28 | DefaultMQProducer 初始化源码 | 启动状态机图 |
| 29 | 消息发送三部曲：路由 → 选队列 → 网络发送 | 源码时序图 |
| 30 | 队列选择策略：轮询 / 故障延迟 / 自定义 Selector | 故障延迟机制图 + Demo |
| 31 | 批量发送与消息压缩 | 性能对比 Demo |
| 32 | 发送失败重试与幂等设计 | 幂等落表 Demo |
| 33 | DefaultMQPushConsumer 启动流程 | 启动图 |
| 34 | Rebalance 算法：平均 / 环形 / 一致性哈希 | 3 种算法推演图 |
| 35 | PullMessageService 与长轮询 | 长轮询时序图 |
| 36 | 消费位点管理：本地 vs 远程（广播 vs 集群） | Offset 存储结构图 |
| 37 | 消费线程模型与并发控制 | 线程池参数调优表 |
| 38 | 消费重试：%RETRY% 与 %DLQ% 主题揭秘 | 重试链路图 + Demo |
| 39 | LitePullConsumer vs PushConsumer 对比 | 场景选型 Demo |
| 40 | POP 消费模式（5.x 新）：无状态消费 | POP 协议图 |
| 41 | 客户端可观测性：traceId、指标、日志 | 埋点 Demo |
| 42 | 架构师视角：SDK 设计的"五个一"原则 | 自研客户端骨架 |

## 阶段五 · Broker 与存储引擎（43–60）—— 核心灵魂

| # | 标题 | 核心产出 |
| --- | --- | --- |
| 43 | Broker 启动全流程 | 启动时序大图 |
| 44 | DefaultMessageStore 总体结构 | 存储层类图 |
| 45 | CommitLog：为什么所有消息混写一个文件 | 文件布局图 |
| 46 | MappedFile 与 mmap：零拷贝是什么 | 手写 mmap Demo |
| 47 | MappedFileQueue：文件滚动与预分配 | AllocateMappedFileService 图 |
| 48 | 消息写入：PutMessageLock（自旋 vs 可重入）选型 | 锁竞争压测 Demo |
| 49 | 刷盘机制：同步刷盘 vs 异步刷盘 vs 组提交 | GroupCommitService 图 |
| 50 | 页缓存 PageCache 与 warm-up 预热 | 冷启动抖动复现 Demo |
| 51 | ConsumeQueue：消费索引的数据结构 | 20 字节定长条目图 |
| 52 | IndexFile：按 Key / MsgId 查询原理（HashSlot + LinkedList） | 结构图 + Demo |
| 53 | ReputMessageService：CommitLog → ConsumeQueue/Index 的分发 | Dispatcher 图 |
| 54 | 消息拉取：PullMessageProcessor 全链路 | 长轮询 + 读文件路径 |
| 55 | 事务消息存储：Half 队列与 OP 队列 | 状态机图 |
| 56 | 定时消息 5.x：TimerWheel + TimerLog | 时间轮结构图 |
| 57 | 文件清理：FileReservedTime 与磁盘水位 | CleanCommitLogService 图 |
| 58 | Broker 限流与快速失败（osPageCacheBusy / broker busy） | 保护机制图 |
| 59 | Broker 配置全量梳理（broker.conf 200+ 参数） | 分类速查表 |
| 60 | 架构师视角：如果让你从零设计一个存储引擎 | 设计清单 + 对比 Kafka Segment |

## 阶段六 · 高可用与一致性（61–72）

| # | 标题 | 核心产出 |
| --- | --- | --- |
| 61 | 传统 Master-Slave 同步：HAService 源码 | 主从复制时序图 |
| 62 | 同步双写 vs 异步复制：数据 RTO/RPO 对比 | 对比矩阵 |
| 63 | 从节点读：slaveReadEnable 与读写分离 | 路径图 |
| 64 | DLedger 模式：Raft 在 RocketMQ 中的落地 | Raft 三阶段图 |
| 65 | DLedger CommitLog：日志复制细节 | 源码走读 |
| 66 | Leader 选举与 pre-vote | 选举时序图 |
| 67 | Controller 模式（5.x）：自动主从切换 | Controller 架构图 |
| 68 | BrokerIdentity 与 Epoch：脑裂防护 | 故障演练 Demo |
| 69 | 跨机房部署：同城双活 / 两地三中心 | 拓扑图 |
| 70 | 数据一致性的 7 个级别在 MQ 中的映射 | 对照表 |
| 71 | 故障演练：Kill -9 / 网络分区 / 磁盘满 | Chaos 脚本 |
| 72 | 架构师视角：HA 设计中的 CAP 取舍 | 决策框架 |

## 阶段七 · 高级特性（73–86）

| # | 标题 | 核心产出 |
| --- | --- | --- |
| 73 | 事务消息：两阶段提交协议在 MQ 的实现 | 流程图 + Demo |
| 74 | 事务回查 TransactionCheckService | 回查时序图 |
| 75 | 定时/延迟消息（旧 18 级） vs 5.x 任意时刻 | 对比表 + Demo |
| 76 | 顺序消息：全局顺序 vs 分区顺序 | 队列锁机制图 |
| 77 | 消息过滤：Tag 过滤 vs SQL92 表达式 | Filter 编译 Demo |
| 78 | 消息轨迹 Trace：内嵌 Topic 设计 | 链路图 + 查询 Demo |
| 79 | 死信队列与重试队列深入 | 故障恢复剧本 |
| 80 | ACL 权限控制（旧 aclv1） | 配置 + Demo |
| 81 | Auth 模块（5.x 新）：RBAC + 鉴权链 | Auth 组件图 |
| 82 | 多语言客户端：gRPC proto 定义 | proto 解读 |
| 83 | Proxy 模式：gRPC + Remoting 双栈 | Proxy 架构图 |
| 84 | Tiered Storage：冷热分层到 OSS/S3 | 分层图 + Demo |
| 85 | POP 消费协议深入 | POP 状态机图 |
| 86 | 架构师视角：特性如何与成本/复杂度平衡 | 特性价值矩阵 |

## 阶段八 · 云原生与架构思维（87–100）

| # | 标题 | 核心产出 |
| --- | --- | --- |
| 87 | Proxy 在云原生中的价值：Sidecar / Gateway 形态 | 部署图 |
| 88 | Kubernetes 上部署 RocketMQ：Operator 设计 | YAML + 图 |
| 89 | 可观测性体系：Metrics（Prometheus）+ Trace + Log | 监控大盘 Demo |
| 90 | 容量规划：TPS / 存储 / 网络 的估算模型 | 容量计算器 Excel |
| 91 | 性能压测方法论：openmessaging-benchmark | 压测脚本 |
| 92 | 性能调优 Checklist：JVM / OS / Broker 三层 | 调优表 |
| 93 | 故障案例复盘 1：Broker busy 风暴 | 复盘报告模板 |
| 94 | 故障案例复盘 2：消费堆积与追赶策略 | 应急剧本 |
| 95 | 故障案例复盘 3：主从切换数据丢失 | 根因图 |
| 96 | 与 Flink / Spark / Kafka Connect 集成 | 连接器 Demo |
| 97 | 事件驱动架构（EDA）与 RocketMQ 的定位 | EDA 蓝图 |
| 98 | DDD + 消息：领域事件落地模式 | 代码骨架 |
| 99 | 综合实战：从 0 到 1 设计一个百万 TPS 消息平台 | 架构设计文档 |
| 100 | 架构师的心法：如何持续学习开源中间件 | 学习方法论 |

---

## 每讲结构模板

```
lesson-XX/
  README.md          # 讲义（下述六段式）
  demo/              # Maven 子工程或 shell 脚本
  diagrams/          # *.mmd Mermaid 源
```

**README 七段式**：
1. 🎯 学习目标（3 条可验证目标）
2. 🧭 抽象心象（用生活类比 + 把系统压缩成一个已知数据结构）
3. 🏗️ 架构拆解（Mermaid 图 + **源码本质伪代码**：把几千行源码压成 30 行骨架 + 源码坐标）
4. 🧪 Demo 演练（可复现步骤）
5. 🧠 架构师 3 问 · **附参考答案**（不是开放题，必须给出可落地的答案 + 思维点评）
6. 💎 架构师思维升华（本讲要放进"思维卡片盒"的 3–5 条口诀）
7. 📚 延伸阅读（论文 / Issue / PR / 博客）
