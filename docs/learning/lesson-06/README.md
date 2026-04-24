# 第 06 讲 · 搭建开发环境：IDEA 调试 NameServer + Broker

> 阶段一 · 入门与全局观 · 6/10
> 源码基线：`apache/rocketmq`（本仓库）

---

## 🎯 学习目标（学完要能做到的三件事）

1. 能在 IDEA 中以 **Debug 模式** 独立启动 NameServer 和 Broker，在 `NamesrvController.initialize()` 和 `BrokerController.registerBrokerAll()` 处成功命中断点。
2. 能用一句话解释 **NameServer 启动链路**（`NamesrvStartup → NamesrvController → initialize → start`）和 **Broker 启动链路**（`BrokerStartup → BrokerController → initialize → start → registerBrokerAll`），并能在源码中指出对应文件位置。
3. 能给出 NameServer 和 Broker 在本地调试时的**具体 JVM 参数**，并解释每个参数的取舍依据。

---

## 🧭 抽象心象：调试环境是"给火箭装上玻璃舱壁"

想象把一台航天飞机的控制舱换成透明玻璃：引擎还在运转，推力还在产生，但你现在能看清每一根电缆怎么走、每一个继电器何时闭合。

**IDEA Debug 模式就是给 RocketMQ 换上玻璃舱壁**：

- `NamesrvStartup.main()` 是点火按钮
- `NamesrvController.initialize()` 是各系统自检
- Netty Server 的 `bind(9876)` 是发射架锁定解除
- `registerBrokerAll()` 是Broker 向地面控制台（NameServer）报到

没有玻璃舱壁（没有断点），你只能看到外面的火焰和速度表；有了它，你能看到每个毫秒发生了什么。

### 把启动流程抽象成一个数据结构

> 一句话定义：**RocketMQ 启动 = 两个守护进程的顺序初始化，NameServer 是无状态路由中心，Broker 是有状态存储节点，Broker 启动的最后一步是向 NameServer 注册自己。**

```
启动顺序 ≈ 拓扑排序（有向无环图）

NameServer 先启动
    │
    └──→ 监听 9876 端口（Netty Server）
    └──→ 启动定时扫描（每 10s 清理死亡 Broker）

Broker 后启动
    │
    └──→ 加载配置（BrokerConfig / MessageStoreConfig）
    └──→ 初始化存储（DefaultMessageStore → CommitLog / ConsumeQueue）
    └──→ 启动 Netty Server（10911 / 10909）
    └──→ registerBrokerAll() → 向所有 NameServer 发 RegisterBroker 请求
    └──→ 定时任务：每 30s 重新注册（心跳）
```

**架构师习惯**：任何分布式系统，先问"谁先启动、谁注册谁、心跳周期多少"，这三个问题的答案决定了系统的可用性和故障恢复时间。

---

## 🏗️ 架构拆解

### NameServer + Broker 启动时序图

参见 `diagrams/startup-sequence.mmd`

```mermaid
sequenceDiagram
    participant IDEA
    participant NamesrvStartup
    participant NamesrvController
    participant NettyServer
    participant BrokerStartup
    participant BrokerController
    participant RegisterClient

    Note over IDEA,NettyServer: 第一阶段：启动 NameServer
    IDEA->>NamesrvStartup: main(args)
    NamesrvStartup->>NamesrvController: createNamesrvController(args)
    NamesrvController->>NamesrvController: initialize()
    NamesrvController->>NettyServer: start() → 监听 9876
    Note over IDEA,RegisterClient: 第二阶段：启动 Broker
    IDEA->>BrokerStartup: main(args) -n localhost:9876
    BrokerController->>BrokerController: initialize()
    BrokerController->>RegisterClient: registerBrokerAll()
    RegisterClient->>NamesrvController: RegisterBroker 请求
    NamesrvController-->>RegisterClient: RegisterBrokerResult
    loop 每 30 秒
        BrokerController->>RegisterClient: registerBrokerAll() 心跳
    end
```

### IDEA Debug 配置流程图

参见 `diagrams/idea-debug-flow.mmd`

### NameServer 启动：源码本质伪代码

> 源码坐标：`namesrv/src/main/java/org/apache/rocketmq/namesrv/NamesrvStartup.java`

```java
// ===== NamesrvStartup.java 骨架（约 30 行核心逻辑）=====

public static void main(String[] args) {
    main0(args);
}

public static NamesrvController main0(String[] args) {
    // 1. 解析命令行参数，构建 NamesrvController
    NamesrvController controller = createNamesrvController(args);

    // 2. 初始化：加载 KV 配置、初始化 Netty Server、注册处理器
    boolean initResult = controller.initialize();
    // initialize() 内部做了什么：
    //   this.kvConfigManager.load();                      // 从磁盘加载 KV 配置
    //   this.remotingServer = new NettyRemotingServer(    // 创建 Netty Server
    //       this.nettyServerConfig, this.channelEventListener);
    //   this.remotingExecutor = Executors.newFixedThreadPool(  // 创建线程池
    //       nettyServerConfig.getServerWorkerThreads(), ...);
    //   this.registerProcessor();                         // 注册 DefaultRequestProcessor
    //   this.scheduledExecutorService.scheduleAtFixedRate(// 定时扫描 inactive Broker
    //       this::scanNotActiveBroker, 5, 10, TimeUnit.SECONDS);
    //   this.scheduledExecutorService.scheduleAtFixedRate(// 定时打印 KV 配置
    //       this::printAllPeriodically, 1, 10, TimeUnit.MINUTES);

    // 3. 注册 JVM 关闭钩子
    Runtime.getRuntime().addShutdownHook(new Thread(controller::shutdown));

    // 4. 启动：Netty Server bind(9876) + 开始接收请求
    controller.start();
    return controller;
}
```

**关键类关系**：

| 类名 | 职责 | 源码位置 |
|------|------|----------|
| `NamesrvStartup` | 入口，解析参数，串联初始化 | `namesrv/src/main/java/org/apache/rocketmq/namesrv/NamesrvStartup.java` |
| `NamesrvController` | 核心控制器，持有所有组件引用 | `namesrv/src/main/java/org/apache/rocketmq/namesrv/NamesrvController.java` |
| `RouteInfoManager` | 路由信息存储（内存中的 HashMap） | `namesrv/src/main/java/org/apache/rocketmq/namesrv/routeinfo/RouteInfoManager.java` |
| `KVConfigManager` | KV 配置持久化 | `namesrv/src/main/java/org/apache/rocketmq/namesrv/kvconfig/KVConfigManager.java` |
| `DefaultRequestProcessor` | 处理 RegisterBroker / GetRouteInfo 等请求 | `namesrv/src/main/java/org/apache/rocketmq/namesrv/processor/DefaultRequestProcessor.java` |

### Broker 启动：源码本质伪代码

> 源码坐标：`broker/src/main/java/org/apache/rocketmq/broker/BrokerStartup.java`
> 源码坐标：`broker/src/main/java/org/apache/rocketmq/broker/BrokerController.java`

```java
// ===== BrokerStartup.java 骨架 =====

public static void main(String[] args) {
    main0(args);
}

public static BrokerController main0(String[] args) {
    // 1. 解析参数：-n localhost:9876 -c conf/broker.conf
    BrokerController controller = createBrokerController(args);

    // createBrokerController 内部：
    //   BrokerConfig brokerConfig = new BrokerConfig();
    //   MessageStoreConfig storeConfig = new MessageStoreConfig();
    //   NettyServerConfig nettyServerConfig = new NettyServerConfig();
    //   nettyServerConfig.setListenPort(10911);  // Broker 监听端口
    //   // 解析 -n 参数，设置 NameServer 地址列表
    //   brokerConfig.setNamesrvAddr("localhost:9876");

    // 2. 初始化（最复杂的一步）
    boolean initResult = controller.initialize();
    // initialize() 内部主要做了：
    //   this.messageStore = new DefaultMessageStore(...)  // 存储引擎
    //   this.messageStore.load()                          // 恢复 CommitLog
    //   new NettyRemotingServer(nettyServerConfig)         // 对 Producer/Consumer 的 Netty
    //   new NettyRemotingServer(fastServerConfig)          // 快速通道 10909
    //   初始化各种线程池（send / pull / heartbeat / admin...）
    //   注册 SendMessageProcessor / PullMessageProcessor 等
    //   初始化事务消息服务（TransactionalMessageService）
    //   初始化 ACL / 过滤器

    // 3. 启动
    controller.start();
    // start() 内部：
    //   this.messageStore.start()       // 启动存储（CommitLog dispatch / flush / HA）
    //   this.remotingServer.start()     // 启动 Netty 10911
    //   this.fastRemotingServer.start() // 启动 Netty 10909
    //   this.brokerOuterAPI.start()     // 启动对外 API（用于调 NameServer）
    //   this.pullRequestHoldService.start()
    //   this.clientHouseKeepingService.start()
    //   this.filterServerManager.start()

    //   // 关键！向所有 NameServer 注册自己
    //   this.registerBrokerAll(true, false, true);

    //   // 定时任务：每 30s 重新注册（心跳保活）
    //   this.scheduledExecutorService.scheduleAtFixedRate(
    //       () -> this.registerBrokerAll(true, false, brokerConfig.isForceRegister()),
    //       1000 * 10, 1000 * 30, TimeUnit.MILLISECONDS);

    Runtime.getRuntime().addShutdownHook(new Thread(controller::shutdown));
    return controller;
}
```

**registerBrokerAll 的核心逻辑**：

```java
// BrokerController.java
public synchronized void registerBrokerAll(boolean checkOrderConfig,
                                           boolean oneway, boolean forceRegister) {
    // 构建要注册的 Topic 配置集合
    TopicConfigSerializeWrapper topicConfigWrapper = ...;

    // 遍历所有 NameServer 地址（支持多 NameServer）
    List<String> nameServerAddressList = this.brokerOuterAPI.getNameServerAddressList();

    // 对每个 NameServer 发起注册请求
    List<RegisterBrokerResult> registerBrokerResultList =
        this.brokerOuterAPI.registerBrokerAll(
            this.brokerConfig.getBrokerClusterName(),  // 集群名
            this.getBrokerAddr(),                       // 本 Broker 地址 IP:10911
            this.brokerConfig.getBrokerName(),          // Broker 名
            this.brokerConfig.getBrokerId(),            // 0=Master, 1,2,..=Slave
            this.getHAServerAddr(),                     // HA 地址 IP:10912
            topicConfigWrapper,
            this.filterServerManager.buildNewFilterServerList(),
            oneway,
            this.brokerConfig.getRegisterBrokerTimeoutMills(),  // 默认 6000ms
            this.brokerConfig.isCompressedRegister()
        );
    // 处理注册结果（主要是更新 masterAddr）
}
```

### NameServer 路由信息数据结构

> 源码坐标：`namesrv/src/main/java/org/apache/rocketmq/namesrv/routeinfo/RouteInfoManager.java`

```java
// RouteInfoManager 内部核心数据结构
// 全部用 ReadWriteLock 保护，读多写少场景下性能极好

// Topic → Queue 列表（生产者/消费者查路由用这个）
HashMap<String/* topic */, Map<String, QueueData>> topicQueueTable;

// BrokerName → Broker 地址（主从地址集合）
HashMap<String/* brokerName */, BrokerData> brokerAddrTable;

// 集群名 → BrokerName 集合
HashMap<String/* clusterName */, Set<String/* brokerName */>> clusterAddrTable;

// 每个 Broker 实例的活跃状态（心跳时间戳）
HashMap<String/* brokerAddr */, BrokerLiveInfo> brokerLiveTable;

// Broker → Filter Server 列表
HashMap<String/* brokerAddr */, List<String>/* filterServer */> filterServerTable;
```

---

## 🧪 Demo 演练

### 准备工作

**环境要求**：
- JDK 8 或 JDK 11（推荐 JDK 8，与官方发行版一致）
- Maven 3.6+
- IntelliJ IDEA 2022.1+（Community 版即可）
- 内存：至少 4GB 可用（NameServer 512m + Broker 1g + IDEA 本身）

### Step 1：克隆并构建

```bash
# 克隆源码（本仓库即是）
cd /path/to/apache/rocketmq

# 构建关键模块（跳过测试加速）
mvn clean install -DskipTests \
    -pl namesrv,broker,store,remoting,common,client,filter,acl,srvutil,logging \
    -am

# 验证构建产物
ls namesrv/target/rocketmq-namesrv-*.jar
ls broker/target/rocketmq-broker-*.jar
```

### Step 2：创建必要目录和配置

```bash
PROJECT_ROOT=$(pwd)

# 创建目录（IDEA Debug 时 RocketMQ 会在这里写日志和数据）
mkdir -p ${PROJECT_ROOT}/logs/rocketmqlogs
mkdir -p ${PROJECT_ROOT}/store
mkdir -p ${PROJECT_ROOT}/conf

# 如果 distribution/conf 存在，复制配置文件
if [ -d distribution/conf ]; then
    cp distribution/conf/logback_namesrv.xml conf/
    cp distribution/conf/logback_broker.xml conf/
fi
```

### Step 3：配置 IDEA 运行 NamesrvStartup

1. 打开 IDEA → 菜单栏 **Run** → **Edit Configurations...**
2. 点击左上角 **+** → 选择 **Application**
3. 填写配置：

```
Name:               NamesrvStartup
Main class:         org.apache.rocketmq.namesrv.NamesrvStartup
VM options:         -Drocketmq.home.dir=/path/to/rocketmq
                    -DROCKETMQ_HOME=/path/to/rocketmq
                    -Xmx512m
                    -Xms256m
                    -Xss256k
                    -XX:+UseG1GC
                    -Dlogback.configurationFile=/path/to/rocketmq/conf/logback_namesrv.xml
Environment vars:   ROCKETMQ_HOME=/path/to/rocketmq
Use classpath of:   namesrv（选择 namesrv 模块）
```

> **注意**：将 `/path/to/rocketmq` 替换为你的实际路径，例如 `/Users/yourname/IdeaProjects/rocketmq`

### Step 4：在关键位置打断点

在 IDEA 中打开以下文件并添加断点：

**断点 1：`NamesrvController.java`**

```
文件路径：namesrv/src/main/java/org/apache/rocketmq/namesrv/NamesrvController.java
方法：    initialize()
建议行：  this.kvConfigManager.load(); 这一行（大约第 95 行）
观察目的：看 Netty Server 配置，理解端口绑定前的初始化过程
```

**断点 2：`RouteInfoManager.java`**

```
文件路径：namesrv/src/main/java/org/apache/rocketmq/namesrv/routeinfo/RouteInfoManager.java
方法：    registerBroker()
建议行：  方法入口第一行
观察目的：当 Broker 注册时，观察路由表是如何被更新的
```

### Step 5：以 Debug 模式启动 NameServer

1. 在 IDEA 右上角选择 **NamesrvStartup** 配置
2. 点击 🐛（Debug）按钮，**不要**点普通运行按钮
3. 断点命中后，在 **Variables** 面板观察：
   - `this.nettyServerConfig.listenPort` = `9876`
   - `this.namesrvConfig.rocketmqHome` = 你设置的路径
4. 按 **F9**（Resume Program）放行，等待日志输出：
   ```
   The Name Server boot success. serializeType=JSON
   ```

### Step 6：配置 IDEA 运行 BrokerStartup

1. 再次打开 **Edit Configurations** → **+** → **Application**
2. 填写配置：

```
Name:               BrokerStartup
Main class:         org.apache.rocketmq.broker.BrokerStartup
VM options:         -Drocketmq.home.dir=/path/to/rocketmq
                    -DROCKETMQ_HOME=/path/to/rocketmq
                    -Xmx1g
                    -Xms512m
                    -Xss512k
                    -XX:+UseG1GC
                    -XX:G1HeapRegionSize=16m
                    -Dlogback.configurationFile=/path/to/rocketmq/conf/logback_broker.xml
Program arguments:  -n localhost:9876 -c /path/to/rocketmq/conf/broker.conf
Environment vars:   ROCKETMQ_HOME=/path/to/rocketmq
Use classpath of:   broker（选择 broker 模块）
```

### Step 7：创建 broker.conf

```bash
cat > /path/to/rocketmq/conf/broker.conf << 'EOF'
# 本地开发用 Broker 配置
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0
brokerIP1=127.0.0.1
namesrvAddr=localhost:9876
autoCreateTopicEnable=true
autoCreateSubscriptionGroup=true
storePathRootDir=/path/to/rocketmq/store
storePathCommitLog=/path/to/rocketmq/store/commitlog
flushDiskType=ASYNC_FLUSH
brokerRole=ASYNC_MASTER
listenPort=10911
aclEnable=false
EOF
```

### Step 8：在 BrokerController 注册处打断点

```
文件路径：broker/src/main/java/org/apache/rocketmq/broker/BrokerController.java
方法：    registerBrokerAll()
建议行：  List<RegisterBrokerResult> registerBrokerResultList = ... 这一行
观察目的：查看 brokerAddr、brokerName、topicConfigWrapper 的内容
          单步进入可看到 Netty 请求如何发出
```

### Step 9：以 Debug 模式启动 Broker

1. 在 IDEA 右上角切换到 **BrokerStartup** 配置
2. 点击 🐛（Debug）按钮
3. 断点命中 `registerBrokerAll` 时，在 Variables 面板观察：
   - `this.brokerConfig.brokerName` = `broker-a`
   - `this.brokerConfig.namesrvAddr` = `localhost:9876`
4. **F7**（Step Into）进入 `brokerOuterAPI.registerBrokerAll()`，可以看到遍历 NameServer 列表并逐一发送请求
5. **F9** 放行，观察日志：
   ```
   The broker[broker-a, 127.0.0.1:10911] boot success...
   ```

### Step 10：验证环境正常

```bash
# 方式一：使用 CLI 工具
sh bin/mqadmin clusterList -n localhost:9876

# 期望输出类似：
# #Cluster Name     #Broker Name     #BID  #Addr                  #Version
# DefaultCluster    broker-a         0     127.0.0.1:10911        V5_3_0

# 方式二：发一条测试消息
sh bin/mqadmin sendMsgStatus -n localhost:9876 -t TopicTest -a 127.0.0.1:10911

# 方式三：使用 RocketMQ Dashboard（可选）
# 参考：https://github.com/apache/rocketmq-dashboard
```

### 也可以直接运行 LocalStartup.java

如果你不想分别配置两个 Run Configuration，可以直接运行 `demo/LocalStartup.java`（前提是已经 `mvn compile`）：

```
Main class:   demo.LocalStartup
VM options:   -Drocketmq.home.dir=/path/to/rocketmq -Xmx1g
```

`LocalStartup` 会自动：
1. 在后台线程启动 NameServer
2. 等待 9876 端口就绪
3. 再启动 Broker
4. 注册 JVM 关闭钩子（Ctrl+C 时优雅停机）

---

## 🧠 架构师 3 问 · 附参考答案

### Q1：NameServer 为什么不用 ZooKeeper 做注册中心？

**答（具体，不绕弯子）**：

RocketMQ 在设计之初（2012 年，当时还叫 MetaQ）用过 ZooKeeper，后来在 3.x 版本彻底替换掉了。替换原因有三层：

**① 性能层面**：
ZooKeeper 的写操作必须通过 Paxos/ZAB 协议达成集群共识，一次 RegisterBroker 需要 Quorum 节点全部落盘才能返回。在 Broker 数量多（几百个）、注册频繁（每 30s 一次）的场景下，ZooKeeper 的写吞吐会成为瓶颈。NameServer 的注册操作只是往内存 HashMap 里写一条记录，加上 ReadWriteLock，吞吐比 ZooKeeper 高 1-2 个数量级。

**② 运维层面**：
ZooKeeper 需要奇数个节点（3 或 5 个）才能保证高可用，这额外增加了 3-5 台机器的运维成本，还需要运维人员掌握 ZooKeeper 的运维知识（脑裂处理、数据清理、Leader 选举超时等）。NameServer 可以部署 2 个节点，Broker 和 Client 连接所有 NameServer，任一存活即可正常工作，运维极简。

**③ CAP 取舍层面**：
ZooKeeper 选择 CP（一致性 + 分区容错），Leader 选举期间（通常 30s 内）整个注册中心不可用。RocketMQ 的设计者认为注册中心的**可用性比一致性更重要**——即使各个 NameServer 之间数据短暂不一致（某个 NameServer 还不知道某个 Broker 下线），也比注册中心整体不可用强。Client 侧的路由缓存 + Broker 故障重试机制，可以在 NameServer 数据不一致期间兜底。

> **一句话总结**：NameServer 用的是 AP 模型，通过最终一致性和客户端容错换来极简运维和超高可用，ZooKeeper 的 CP 模型在这个场景下是"杀鸡用牛刀"。

---

### Q2：Broker 启动时 registerBrokerAll 是同步还是异步？失败如何处理？

**答（给出具体代码路径）**：

**是同步调用，但有超时保护，不会影响 Broker 启动。**

具体代码路径（以 5.x 版本为例）：

```
BrokerController.start()
    └──→ this.registerBrokerAll(true, false, true)           // 同步调用
         └──→ BrokerOuterAPI.registerBrokerAll(...)
              └──→ 遍历 nameServerAddressList（支持多 NameServer）
                   └──→ BrokerOuterAPI.registerBroker(...)
                        └──→ remotingClient.invokeSync(
                                 namesrvAddr,
                                 request,
                                 timeoutMills=6000)          // 默认超时 6 秒
```

**源码位置**：
- `broker/src/main/java/org/apache/rocketmq/broker/out/BrokerOuterAPI.java`
- 方法：`registerBrokerAll()` → `registerBroker()`

**失败处理机制**：

1. **单次注册超时**：`invokeSync` 超时（6s）会抛 `RemotingTimeoutException`，被 `registerBroker()` catch 住，记录日志，不抛出，继续处理下一个 NameServer。
2. **所有 NameServer 都失败**：`registerBrokerAll()` 返回空列表，但不会抛异常，也不会阻止 Broker 启动——Broker 仍然会正常对 Producer/Consumer 提供服务。
3. **定时重试（30s 心跳）兜底**：即使第一次注册失败，30 秒后的定时任务会再次调用 `registerBrokerAll()`。只要 NameServer 在这期间恢复，Broker 就能最终注册成功。

```java
// BrokerController.java  start() 方法中的定时任务
this.scheduledExecutorService.scheduleAtFixedRate(
    new AbstractBrokerRunnable(this.getBrokerIdentity()) {
        @Override
        public void run2() {
            try {
                if (System.currentTimeMillis() < shouldStartTime) {
                    BrokerController.this.registerBrokerAll(true, false, false);
                    return;
                }
                BrokerController.this.registerBrokerAll(true, false,
                    brokerConfig.isForceRegister());
            } catch (Throwable e) {
                log.error("registerBrokerAll Exception", e);
            }
        }
    }, 1000 * 10, Math.max(10000,
        Math.min(brokerConfig.getRegisterNameServerPeriod(), 60000)),
    TimeUnit.MILLISECONDS);
```

**关键结论**：
- 注册是**同步**的（等待 NameServer 响应），但单个失败**不影响整体**
- 注册失败不会导致 Broker 启动失败，靠**心跳重试**最终一致
- 生产环境建议：部署 2 台以上 NameServer，降低注册失败概率

---

### Q3：本地调试时 Broker 和 NameServer 的 JVM 内存应该设多大？给出具体参数

**答（给出具体参数和理由）**：

**NameServer 推荐参数**：

```
-Xmx512m
-Xms256m
-Xss256k
-XX:+UseG1GC
-XX:MaxGCPauseMillis=200
```

**理由**：
- NameServer 是**纯内存路由中心**，数据量极小：1000 个 Topic × 每 Topic 8 个队列 × 每条路由记录约 500 字节 ≈ 4MB，加上 Netty 的 DirectBuffer，512m 绰绰有余。
- `-Xms256m`（初始堆 256m）而非直接拉满 512m，是为了节省本地资源，JVM 会按需扩展。
- `-Xss256k` 而非默认 1m，因为 NameServer 调用栈浅，节省线程栈内存。

**Broker 推荐参数**：

```
-Xmx1g
-Xms512m
-Xss512k
-XX:+UseG1GC
-XX:G1HeapRegionSize=16m
-XX:G1ReservePercent=25
-XX:InitiatingHeapOccupancyPercent=30
-XX:SoftRefLRUPolicyMSPerMB=0
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/path/to/rocketmq/logs/broker_heapdump.hprof
```

**理由**：
- Broker 的内存消耗主要有三块：**堆内存**（对象）+ **堆外 DirectBuffer**（Netty IO）+ **PageCache**（mmap CommitLog 文件）。
- `-Xmx1g`：CommitLog 的 mmap 是堆外内存，不算在 JVM 堆里。1g 堆内存足够本地调试，不会影响 PageCache 占用。
- 生产环境 Broker 通常设置 `-Xmx8g`，机器 32g 内存，剩余给 PageCache。本地调试不需要这么大。
- `-XX:G1HeapRegionSize=16m`：Broker 消息对象可能较大（最大 4MB），增大 Region 避免 Humongous 对象分配。
- `-XX:SoftRefLRUPolicyMSPerMB=0`：让 JVM 积极回收软引用，避免内存占用过高。
- `-XX:InitiatingHeapOccupancyPercent=30`：堆使用率 30% 就触发并发标记，提前 GC 避免 Full GC。

**整机最低要求**（跑 IDEA + NameServer + Broker）：
```
IDEA:       2g（通常 IDEA 本身需要 2g 堆）
NameServer: 512m
Broker:     1g 堆 + 约 512m PageCache
合计:       至少 4g 可用内存，推荐 8g
```

---

## 💎 架构师思维升华

学完这一讲，请把下面 5 条放进你的"思维卡片盒"：

1. **"先跑起来再读源码"**：调试环境搭好之前，不要急着读 `BrokerController.java` 的每一行。先让它在你眼前跑起来，断点停下来，用 Variables 面板看变量值，比看注释有效 10 倍。

2. **"注册中心的选型 = CAP 的选型"**：NameServer 选 AP 是一个深思熟虑的取舍，不是随手写的。任何时候你做注册中心选型，第一个问题是："我的业务能容忍短暂的路由不一致吗？"能容忍就选 AP，不能就选 CP（ZooKeeper/etcd）。

3. **"失败不抛异常 = 靠重试最终一致"**：`registerBrokerAll()` 失败不抛异常，靠 30s 心跳重试。这是分布式系统的标准套路——**不要让单点失败变成全局崩溃**。学会识别代码里的这种模式。

4. **"内存设置 = 理解内存去哪了"**：Broker 的内存预算包括：JVM 堆 + JVM 栈 + Netty DirectBuffer + OS PageCache。只设 `-Xmx` 是不够的，还要知道堆外内存的来源。生产事故中有相当比例是堆外内存泄漏导致 OOM，而 JVM 堆监控显示正常。

5. **"启动顺序 = 依赖关系的拓扑排序"**：NameServer 必须先于 Broker 启动，这是依赖关系决定的。学会用"谁依赖谁"来推导分布式系统的启动顺序和关闭顺序（关闭顺序一般相反：先 Broker 再 NameServer）。

---

## 📚 延伸阅读

- 官方文档架构介绍：<https://rocketmq.apache.org/docs/domainModel/01main>
- NameServer 设计文档：`docs/cn/namesrv_design.md`（本仓库内）
- Broker 设计文档：`docs/cn/design.md`（本仓库内）
- Netty 在 RocketMQ 中的使用：`remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyRemotingServer.java`
- 本讲 Demo 目录：`docs/learning/lesson-06/demo/`
  - `LocalStartup.java`：一键启动 NameServer + Broker
  - `start-namesrv.sh` / `start-broker.sh`：Shell 方式启动
  - `stop-all.sh`：停止所有进程
- 上一讲：**05 · 消息过滤**
- 下一讲：**07 · Producer 发送消息全链路**

> ✍️ 记录你的"顿悟时刻"：第一次在 IDEA 里命中 `registerBrokerAll` 断点，看到 Broker 的 IP 和端口出现在 Variables 面板时，你理解了什么？写在 `NOTES.md`。
