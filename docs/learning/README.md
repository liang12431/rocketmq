# Apache RocketMQ 架构师之路 · 100 讲

> 从 Java 开发进阶到消息中间件架构师的系统学习路径。
> 覆盖 `apache/rocketmq` 5.x 源码，基于当前仓库（含 controller / proxy / tieredstore / auth 等新模块）。

## 为什么是 100 讲

消息中间件是"分布式系统的缩影"——网络、存储、一致性、高可用、可观测性、性能工程一个不少。
讲透 RocketMQ，等于把一个架构师该会的骨架走了一遍。

每一讲统一交付：
- **Demo**：能跑的最小代码（放在 `lesson-XX/demo/`）
- **文档**：`README.md`，原理 + 源码导读 + 思维扩展
- **图**：Mermaid 图，直观理解结构与流程
- **架构师视角**："如果让你设计，会踩哪些坑 / 做哪些权衡"

## 学习路径（8 个阶段）

| 阶段 | 讲次 | 主题 | 核心能力 |
| --- | --- | --- | --- |
| 一 · 入门与全局观 | 01–10 | 消息模型、部署形态、代码结构、第一个 Demo | 建立"地图" |
| 二 · 通信与协议 | 11–20 | Netty、Remoting、RequestCode、序列化 | 通信框架设计 |
| 三 · NameServer 与路由 | 21–27 | 轻量注册中心、路由算法、客户端缓存 | 注册中心设计哲学 |
| 四 · Producer 与 Consumer | 28–42 | 发送模式、负载均衡、Push/Pull、Rebalance、Offset | 客户端 SDK 设计 |
| 五 · Broker 与存储引擎 | 43–60 | CommitLog、ConsumeQueue、IndexFile、MappedFile、刷盘 | 存储引擎设计（本课程灵魂） |
| 六 · 高可用与一致性 | 61–72 | Master-Slave、DLedger、Controller 模式、故障切换 | 一致性与 HA 设计 |
| 七 · 高级特性 | 73–86 | 事务消息、定时消息、顺序消息、SQL92 过滤、消息轨迹、ACL/Auth | 业务场景落地 |
| 八 · 云原生与架构思维 | 87–100 | Proxy、gRPC、tiered storage、POP 消费、可观测性、容量规划、故障演练、综合实战 | 架构师终局 |

## 目录约定

```
docs/learning/
  README.md                    # 你正在看的这份
  SYLLABUS.md                  # 100 讲完整大纲（含每讲目标/产出）
  assets/                      # 公共图片/图表
  lesson-01/
    README.md                  # 讲义正文
    demo/                      # 可运行 Demo（Maven 子模块或独立 main）
    diagrams/                  # 本讲专属 Mermaid 源文件
  lesson-02/
  ...
```

## 怎么跟着学

1. 按顺序读 `lesson-XX/README.md`
2. 跑一遍 `lesson-XX/demo/`
3. 对照源码导读翻 `apache/rocketmq` 的代码
4. 回答每讲末尾的"架构师 3 问"

## 前置准备

- JDK 8+（推荐 JDK 11）
- Maven 3.6+
- 能 `mvn -Prelease-all -DskipTests clean install -U` 跑通本仓库
- 本地有 RocketMQ 5.x 可启动（NameServer + Broker）

---

> 版权：讲义原创，代码引用遵循 Apache License 2.0。
