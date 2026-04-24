# 第04讲 Demo · 使用说明

## 环境要求

| 依赖 | 版本 |
|------|------|
| JDK | 8 或 11+ |
| Maven | 3.6+ |
| RocketMQ（可选） | 5.3.0（离线模式无需运行中的集群） |

---

## 快速运行

```bash
# 1. 编译打包
cd lesson-04/demo
mvn clean package -DskipTests -q

# 2a. 有 RocketMQ 集群：检测集群部署形态
java -jar target/lesson-04-demo-1.0.0.jar 127.0.0.1:9876

# 2b. 无 RocketMQ：离线查看各部署形态说明
java -jar target/lesson-04-demo-1.0.0.jar fake:9999
```

---

## 各部署形态快速搭建（本地验证）

### 单机模式

```bash
# 1. 启动 NameServer
nohup mqnamesrv &

# 2. 编辑 broker.conf
cat > /tmp/broker-standalone.conf << 'EOF'
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0
brokerRole=ASYNC_MASTER
flushDiskType=ASYNC_FLUSH
namesrvAddr=127.0.0.1:9876
autoCreateTopicEnable=true
storePathRootDir=/tmp/rmq-standalone
EOF

# 3. 启动 Broker
nohup mqbroker -n 127.0.0.1:9876 -c /tmp/broker-standalone.conf &

# 4. 检测
java -jar target/lesson-04-demo-1.0.0.jar 127.0.0.1:9876
# 预期输出：【单机模式】
```

### 主从模式（本地双进程模拟）

```bash
# Master 配置
cat > /tmp/broker-master.conf << 'EOF'
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0
brokerRole=ASYNC_MASTER
haListenPort=10912
flushDiskType=ASYNC_FLUSH
namesrvAddr=127.0.0.1:9876
slaveReadEnable=true
storePathRootDir=/tmp/rmq-master
listenPort=10911
EOF

# Slave 配置
cat > /tmp/broker-slave.conf << 'EOF'
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=1
brokerRole=SLAVE
haMasterAddress=127.0.0.1:10912
namesrvAddr=127.0.0.1:9876
storePathRootDir=/tmp/rmq-slave
listenPort=10921
EOF

# 分别启动（两个终端）
nohup mqbroker -n 127.0.0.1:9876 -c /tmp/broker-master.conf &
nohup mqbroker -n 127.0.0.1:9876 -c /tmp/broker-slave.conf &

# 等待 5s 后检测
sleep 5 && java -jar target/lesson-04-demo-1.0.0.jar 127.0.0.1:9876
# 预期输出：【主从模式（传统）】
```

### DLedger 模式（3 节点，本地模拟）

> 注意：本地模拟需要足够内存（建议 4GB+），3 个进程同时运行。

```bash
for i in 0 1 2; do
cat > /tmp/broker-dledger-n${i}.conf << EOF
brokerClusterName=DefaultCluster
brokerName=RaftNode00
listenPort=1091${i}
namesrvAddr=127.0.0.1:9876
storePathRootDir=/tmp/rmq-dledger/n${i}
enableDLegerCommitLog=true
dLegerGroup=RaftNode00
dLegerPeers=n0-127.0.0.1:40900;n1-127.0.0.1:40901;n2-127.0.0.1:40902
dLegerSelfId=n${i}
sendMessageThreadPoolNums=4
EOF
done

# 启动 3 个节点
for i in 0 1 2; do
  nohup mqbroker -n 127.0.0.1:9876 -c /tmp/broker-dledger-n${i}.conf \
    > /tmp/rmq-dledger-n${i}.log 2>&1 &
done

# 等待选主
sleep 10 && java -jar target/lesson-04-demo-1.0.0.jar 127.0.0.1:9876
# 预期输出：【DLedger 模式】
```

### Controller 模式（5.x 推荐，3 节点）

```bash
# Step 1: 配置 Controller（内嵌在 NameServer 中）
cat > /tmp/controller.conf << 'EOF'
controllerDLegerGroup=controllerGroup
controllerDLegerPeers=n0-127.0.0.1:9878;n1-127.0.0.1:9879;n2-127.0.0.1:9880
controllerDLegerSelfId=n0
controllerStorePath=/tmp/rmq-controller
enableElectUncleanMaster=false
notifyBrokerRoleChanged=true
EOF

# 启动带 Controller 的 NameServer（仅演示单节点 Controller）
nohup mqcontroller -c /tmp/controller.conf &

# Step 2: 配置 Broker
cat > /tmp/broker-controller.conf << 'EOF'
brokerClusterName=DefaultCluster
brokerName=broker-a
enableControllerMode=true
controllerAddr=127.0.0.1:9878
namesrvAddr=127.0.0.1:9876
storePathRootDir=/tmp/rmq-ctrl-broker
listenPort=10911
EOF

nohup mqbroker -n 127.0.0.1:9876 -c /tmp/broker-controller.conf &

sleep 5 && java -jar target/lesson-04-demo-1.0.0.jar 127.0.0.1:9876
# 预期输出：【Controller 模式】
```

### Proxy 模式（在任意集群之上叠加）

```bash
# 在已有集群之上，额外启动 Proxy
nohup mqproxy -n 127.0.0.1:9876 &

# 使用 gRPC 客户端（端口 8081）或 Remoting 客户端（端口 8080）
# Proxy 会自动发现后端 Broker 拓扑
```

---

## 输出示例解读

```
╔═══════════════════════════════════════════════════════╗
║   RocketMQ 100讲 · 第04讲：部署形态检测工具           ║
╚═══════════════════════════════════════════════════════╝
连接 NameServer: 127.0.0.1:9876

  📦 Broker 组: broker-a
    ├─ Master/Leader → 127.0.0.1:10911
    ├─ Slave/Follower(id=1) → 127.0.0.1:10921

═══════════════════════════════════════════════════════
  📊 诊断报告
═══════════════════════════════════════════════════════
  部署形态: 【主从模式（传统）】
  描    述: 静态主从，Master 宕机需人工切换
  Broker 组数: 1
  Broker 节点总数: 2

  🔧 关键配置项：
    broker-a#0#brokerRole                              = ASYNC_MASTER
    broker-a#0#brokerVersion                           = V5_3_0
    broker-a#1#brokerRole                              = SLAVE

  💡 架构建议：
    ⚠️  传统主从：Master 宕机需人工介入切换。
    → 升级路径：考虑迁移到 Controller 模式以支持自动故障转移。
    → 短期加固：slaveReadEnable=true 让 Slave 分担读流量。
═══════════════════════════════════════════════════════
```

---

## 排查 Checklist

| 问题 | 排查步骤 |
|------|---------|
| 检测到"单机"但配置了 Slave | Slave 可能未连上 Master，检查 `haMasterAddress` 和防火墙 |
| 检测到"主从"但期望 DLedger | Broker 未配置 `enableDLegerCommitLog=true` |
| 检测到"未知"形态 | 检查 AdminAPI 权限，或手动查看 broker.conf |
| DLedger 迟迟无 Leader | 检查 `dLegerPeers` 地址和 DLedger 专用端口（40900~）连通性 |
