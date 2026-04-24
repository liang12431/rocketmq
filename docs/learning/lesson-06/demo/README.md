# Lesson 06 Demo · IDEA 调试 NameServer + Broker

> 本 Demo 提供两种本地启动方式：
> 1. **Shell 脚本方式**（适合日常开发）
> 2. **Java 程序方式**（`LocalStartup.java`，适合单步调试）

---

## 前置条件

| 工具 | 最低版本 | 说明 |
|------|---------|------|
| JDK | 8 | 推荐 JDK 8，与 RocketMQ 官方发行版一致。JDK 11 也可用 |
| Maven | 3.6 | 用于构建源码，管理依赖 |
| IntelliJ IDEA | 2022.1 | Community 版即可；用于 Debug |
| 内存 | 4GB 可用 | IDEA 本身约 2g，NameServer 512m，Broker 1g |
| 操作系统 | macOS / Linux | Windows 用户需将 .sh 脚本替换为等效操作 |

---

## 第一步：克隆和构建

```bash
# 1. 确认你在 apache/rocketmq 源码根目录
cd /path/to/apache/rocketmq
ls pom.xml  # 应该能看到这个文件

# 2. 全量构建（第一次约 5-10 分钟，需要下载依赖）
mvn clean install -DskipTests

# 如果网络慢，可以只构建关键模块：
mvn clean install -DskipTests \
    -pl namesrv,broker,store,remoting,common,client,filter,acl,srvutil,logging \
    -am

# 3. 验证构建产物
ls namesrv/target/rocketmq-namesrv-*.jar  # 必须存在
ls broker/target/rocketmq-broker-*.jar    # 必须存在
echo "构建完成 ✅"
```

> **常见问题**：如果构建失败提示 `package does not exist`，通常是因为 `-pl` 模式没有包含完整的依赖模块。建议首次先用 `mvn clean install -DskipTests` 全量构建。

---

## 第二步：准备目录和配置

```bash
PROJECT_ROOT=$(pwd)  # 以源码根目录为基准

# 创建 RocketMQ 运行时需要的目录
mkdir -p ${PROJECT_ROOT}/logs/rocketmqlogs
mkdir -p ${PROJECT_ROOT}/store/commitlog
mkdir -p ${PROJECT_ROOT}/store/consumequeue
mkdir -p ${PROJECT_ROOT}/store/index

# 复制日志配置（从 distribution 模块）
if [ -d distribution/conf ]; then
    cp distribution/conf/logback_namesrv.xml conf/
    cp distribution/conf/logback_broker.xml conf/
    echo "日志配置已复制 ✅"
else
    echo "未找到 distribution/conf，请手动创建 conf/logback_namesrv.xml"
fi
```

---

## 第三步：配置 IDEA Run/Debug Configuration（NamesrvStartup）

### 3.1 打开配置窗口

菜单栏 → **Run** → **Edit Configurations...** → 左上角 **+** → **Application**

### 3.2 填写 NamesrvStartup 配置

```
配置项              值（将 PROJECT_ROOT 替换为实际路径）
─────────────────────────────────────────────────────────
Name:               NamesrvStartup
Module:             rocketmq-namesrv（或选择有 namesrv 的模块）
Main class:         org.apache.rocketmq.namesrv.NamesrvStartup
```

**VM options（每行一个选项，在 IDEA 中粘贴时合并成一行）**：

```
-Drocketmq.home.dir=PROJECT_ROOT
-DROCKETMQ_HOME=PROJECT_ROOT
-Xmx512m
-Xms256m
-Xss256k
-XX:+UseG1GC
-XX:MaxGCPauseMillis=200
-Dlogback.configurationFile=PROJECT_ROOT/conf/logback_namesrv.xml
-Djava.util.logging.config.file=PROJECT_ROOT/conf/logback_namesrv.xml
```

**Environment variables**：

```
ROCKETMQ_HOME=PROJECT_ROOT
```

> **小技巧**：IDEA 2022+ 支持在 VM options 里使用 `$PROJECT_DIR$` 宏，它会自动替换为项目根目录。如果你在 IDEA 中用的是 Maven 多模块，可能需要在 Run Configuration 中勾选 **Include dependencies with "Provided" scope**。

### 3.3 配置截图指引

```
[Run/Debug Configurations 窗口布局]

左侧面板                右侧面板
─────────────────────  ──────────────────────────────────────────
▼ Application          Name: [NamesrvStartup                    ]
  • NamesrvStartup     Build and run:
  • BrokerStartup          java 8  [rocketmq-namesrv ▼]
                           Main class: [org.apache.rocketmq.namesrv.NamesrvStartup]
                       VM options: [-Drocketmq.home.dir=... -Xmx512m ...]
                       Program arguments: [                              ]
                       Working directory: [PROJECT_ROOT                  ]
                       Environment variables: [ROCKETMQ_HOME=...         ]
```

---

## 第四步：配置 IDEA Run/Debug Configuration（BrokerStartup）

同样点击 **+** → **Application**，填写：

```
配置项              值
─────────────────────────────────────────────────────────
Name:               BrokerStartup
Module:             rocketmq-broker
Main class:         org.apache.rocketmq.broker.BrokerStartup
```

**VM options**：

```
-Drocketmq.home.dir=PROJECT_ROOT
-DROCKETMQ_HOME=PROJECT_ROOT
-Xmx1g
-Xms512m
-Xss512k
-XX:+UseG1GC
-XX:G1HeapRegionSize=16m
-XX:G1ReservePercent=25
-XX:InitiatingHeapOccupancyPercent=30
-XX:SoftRefLRUPolicyMSPerMB=0
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=PROJECT_ROOT/logs/rocketmqlogs/broker_heapdump.hprof
-Dlogback.configurationFile=PROJECT_ROOT/conf/logback_broker.xml
```

**Program arguments（关键！）**：

```
-n localhost:9876 -c PROJECT_ROOT/conf/broker.conf
```

**Environment variables**：

```
ROCKETMQ_HOME=PROJECT_ROOT
```

---

## 第五步：创建 broker.conf

```bash
cat > PROJECT_ROOT/conf/broker.conf << 'EOF'
# RocketMQ Broker 本地开发配置
# ==============================

# 集群和 Broker 标识
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0

# 本机 IP（本地开发固定 127.0.0.1，避免绑定到网卡 IP 导致外部无法访问）
brokerIP1=127.0.0.1

# NameServer 地址（本地调试）
namesrvAddr=localhost:9876

# 开发环境便利配置（生产环境关闭！）
autoCreateTopicEnable=true
autoCreateSubscriptionGroup=true

# 存储路径（本地开发存放在源码目录的 store 子目录）
storePathRootDir=PROJECT_ROOT/store
storePathCommitLog=PROJECT_ROOT/store/commitlog
storePathConsumerQueue=PROJECT_ROOT/store/consumequeue
storePathIndex=PROJECT_ROOT/store/index
storeCheckpoint=PROJECT_ROOT/store/checkpoint
abortFile=PROJECT_ROOT/store/abort

# 本地调试减小 CommitLog 文件大小（默认 1g，本地改小加快启动）
mapedFileSizeCommitLog=134217728

# 刷盘策略：开发环境用异步（ASYNC_FLUSH），生产同步（SYNC_FLUSH）
flushDiskType=ASYNC_FLUSH

# 主从角色（单机调试用 ASYNC_MASTER）
brokerRole=ASYNC_MASTER

# 监听端口
listenPort=10911

# 关闭 ACL（本地不需要权限校验）
aclEnable=false

# 关闭消息轨迹（本地不需要）
traceTopicEnable=false
EOF
```

> 记得将 `PROJECT_ROOT` 替换为实际绝对路径。

---

## 第六步：设置断点

### 断点位置 1：理解 NameServer 初始化

```
文件：namesrv/src/main/java/org/apache/rocketmq/namesrv/NamesrvController.java
方法：public boolean initialize()
行号：约第 92-130 行

推荐在 this.kvConfigManager.load() 处打断点
Variables 面板观察：
  • this.nettyServerConfig.listenPort = 9876
  • this.namesrvConfig.rocketmqHome   = 你设置的 PROJECT_ROOT
  • this.namesrvConfig.kvConfigPath   = PROJECT_ROOT/conf/kvConfig.json
```

### 断点位置 2：理解路由注册

```
文件：namesrv/src/main/java/org/apache/rocketmq/namesrv/routeinfo/RouteInfoManager.java
方法：public RegisterBrokerResult registerBroker(...)
行号：方法入口

在 Broker 启动后，NameServer 侧会命中此断点
Variables 面板观察：
  • clusterName = "DefaultCluster"
  • brokerAddr  = "127.0.0.1:10911"
  • brokerName  = "broker-a"
  • brokerId    = 0
观察内部 HashMap 的变化：
  • this.brokerAddrTable.put(brokerName, brokerData)
  • this.brokerLiveTable.put(brokerAddr, new BrokerLiveInfo(...))
```

### 断点位置 3：理解 Broker 注册请求发送

```
文件：broker/src/main/java/org/apache/rocketmq/broker/out/BrokerOuterAPI.java
方法：public RegisterBrokerResult registerBroker(...)
行号：约第 80-120 行

推荐在 remotingClient.invokeSync(...) 处打断点
Variables 面板观察：
  • namesrvAddr = "localhost:9876"
  • request.code = RequestCode.REGISTER_BROKER
  • timeoutMills = 6000
```

---

## 第七步：启动和验证

### 7.1 Debug 启动 NameServer

1. IDEA 右上角下拉菜单选择 **NamesrvStartup**
2. 点击 🐛 图标（Debug）
3. 等待断点命中 → 观察变量 → F9 放行
4. 观察 Console 输出：

```
The Name Server boot success. serializeType=JSON
```

### 7.2 Debug 启动 Broker

1. IDEA 右上角切换到 **BrokerStartup**（NameServer 还在运行）
2. 点击 🐛 图标
3. 等待断点命中 → 观察 `registerBrokerAll` 中的变量 → F9 放行
4. 观察 Console 输出：

```
The broker[broker-a, 127.0.0.1:10911] boot success...
```

### 7.3 CLI 验证

```bash
# 查看集群状态
sh bin/mqadmin clusterList -n localhost:9876

# 期望输出：
# #Cluster Name     #Broker Name  #BID  #Addr               #Version
# DefaultCluster    broker-a      0     127.0.0.1:10911     V5_3_0

# 查看 Topic 列表
sh bin/mqadmin topicList -n localhost:9876

# 测试发送消息（需要先创建 Topic 或开启 autoCreateTopicEnable=true）
sh bin/mqadmin updateTopic -n localhost:9876 -t TestTopic -c DefaultCluster
```

---

## 使用 Shell 脚本方式启动（不需要 IDEA）

```bash
cd docs/learning/lesson-06/demo

# 赋予脚本执行权限（仅第一次）
chmod +x start-namesrv.sh start-broker.sh stop-all.sh

# 启动 NameServer
./start-namesrv.sh /path/to/rocketmq

# 启动 Broker
./start-broker.sh /path/to/rocketmq localhost:9876

# 查看日志
tail -f /path/to/rocketmq/logs/rocketmqlogs/namesrv.log
tail -f /path/to/rocketmq/logs/rocketmqlogs/broker.log

# 停止所有进程
./stop-all.sh /path/to/rocketmq
```

---

## 使用 LocalStartup.java 一键启动

如果你希望在一个进程内同时运行 NameServer 和 Broker（适合写代码演示、单元测试场景）：

### 方式一：在 IDEA 中直接运行

```
Main class:         demo.LocalStartup
VM options:         -Drocketmq.home.dir=/path/to/rocketmq
                    -Xmx1g
                    -Xms512m
Working directory:  /path/to/rocketmq
```

### 方式二：命令行运行

```bash
# 先编译 LocalStartup.java
javac -cp "namesrv/target/rocketmq-namesrv-*.jar:broker/target/rocketmq-broker-*.jar:..." \
    docs/learning/lesson-06/demo/LocalStartup.java -d /tmp/classes

# 运行
java -Drocketmq.home.dir=$(pwd) -Xmx1g \
    -cp "...完整classpath..." \
    demo.LocalStartup
```

---

## 常见问题排查

### 问题 1：启动报错 `Please set the ROCKETMQ_HOME variable`

```
原因：JVM 找不到 rocketmq.home.dir 或 ROCKETMQ_HOME
解决：
  • 检查 VM options 中 -Drocketmq.home.dir= 后面的路径是否正确（绝对路径）
  • 检查 Environment variables 中是否设置了 ROCKETMQ_HOME
  • 路径中不能有空格（macOS/Linux 均如此）
```

### 问题 2：Broker 启动报错 `Connect to 127.0.0.1:9876 failed`

```
原因：NameServer 还未启动，或者 9876 端口未监听
解决：
  • 确认 NamesrvStartup 已经启动并输出 "boot success"
  • 执行 lsof -i:9876 确认端口已被监听
  • 检查防火墙或安全组规则
```

### 问题 3：IDEA 提示 `Error running 'NamesrvStartup': Command line is too long`

```
原因：Windows 系统 classpath 过长
解决（Windows）：
  在 Run Configuration 中将 "Shorten command line" 设置为 "JAR manifest" 或 "classpath file"
解决（macOS/Linux）：
  通常不会出现此问题；如果出现，可以将 classpath 写入文件并用 @argfile 引用
```

### 问题 4：Broker 启动后日志报 `No route info of this topic`

```
原因：Topic 不存在，Consumer 拉消息失败
解决：
  确认 broker.conf 中 autoCreateTopicEnable=true
  或手动创建：sh bin/mqadmin updateTopic -n localhost:9876 -t YourTopic -c DefaultCluster
```

### 问题 5：`java.lang.OutOfMemoryError: GC overhead limit exceeded`

```
原因：JVM 堆内存设置过小
解决：
  NameServer: 将 -Xmx512m 改为 -Xmx1g
  Broker:     将 -Xmx1g 改为 -Xmx2g
  确认机器有足够内存（建议 8g 以上）
```

### 问题 6：`store/commitlog` 目录已有数据，启动报错

```
原因：上次运行未正常退出，store 目录有脏数据
解决：
  rm -rf PROJECT_ROOT/store
  mkdir -p PROJECT_ROOT/store/commitlog
  重新启动 Broker
  注意：这会删除所有本地消息数据，仅用于开发环境
```

---

## 理解日志输出

### NameServer 正常启动日志

```
[main] INFO  rocketmqRemoting - Server is running in TLS permissive mode
[main] INFO  RocketmqNamesrv  - kvConfig load ok
[main] INFO  rocketmqRemoting - SSLContext created for server
[main] INFO  rocketmqRemoting - Netty server started, listening on 9876
[main] INFO  RocketmqNamesrv  - The Name Server boot success. serializeType=JSON
```

### Broker 正常注册日志

```
[main] INFO  RocketmqBroker   - Start transaction service!
[main] INFO  rocketmqRemoting - Netty server started, listening on 10911
[BrokerControllerScheduledThread1] INFO  RocketmqBroker - register broker[0]to name server localhost:9876 OK
[main] INFO  RocketmqBroker   - The broker[broker-a, 127.0.0.1:10911] boot success...
```

### NameServer 收到注册请求的日志

```
[RemotingExecutorThread_1] INFO  RocketmqNamesrv - new broker registered, 127.0.0.1:10911 HAServer: 127.0.0.1:10912
```

---

## 下一步

环境搭好之后，建议：

1. **在 `DefaultRequestProcessor.java` 的 `processRequest()` 方法打断点**，发送一条消息，观察 NameServer 如何处理 `GET_ROUTEINFO_BY_TOPIC` 请求。
2. **在 `SendMessageProcessor.java` 的 `processRequest()` 打断点**，用 Producer 发消息，观察消息是如何到达 Broker 的。
3. **阅读下一讲**：07 · Producer 发送消息全链路
