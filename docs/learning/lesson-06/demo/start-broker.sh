#!/bin/bash
# 启动 RocketMQ Broker（本地开发环境）
# 使用方法: ./start-broker.sh [ROCKETMQ_HOME] [NAMESRV_ADDR]
# 示例:     ./start-broker.sh /path/to/rocketmq localhost:9876

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="${1:-$(cd "${SCRIPT_DIR}/../../../.." && pwd)}"
NAMESRV_ADDR="${2:-localhost:9876}"

export ROCKETMQ_HOME="${PROJECT_ROOT}"

echo "========================================"
echo " RocketMQ Broker 本地启动脚本"
echo " ROCKETMQ_HOME  = ${ROCKETMQ_HOME}"
echo " NAMESRV_ADDR   = ${NAMESRV_ADDR}"
echo "========================================"

# 检查 ROCKETMQ_HOME
if [ ! -d "${ROCKETMQ_HOME}" ]; then
    echo "[ERROR] ROCKETMQ_HOME 目录不存在: ${ROCKETMQ_HOME}"
    exit 1
fi

# 创建必要目录
echo "[INFO] 创建必要目录..."
mkdir -p "${ROCKETMQ_HOME}/logs/rocketmqlogs"
mkdir -p "${ROCKETMQ_HOME}/store/commitlog"
mkdir -p "${ROCKETMQ_HOME}/store/consumequeue"
mkdir -p "${ROCKETMQ_HOME}/store/index"
mkdir -p "${ROCKETMQ_HOME}/conf"

# 确认 NameServer 已启动
echo "[INFO] 检查 NameServer 连通性..."
if ! nc -z localhost 9876 2>/dev/null && ! lsof -i:9876 >/dev/null 2>&1; then
    echo "[ERROR] NameServer 未启动，请先执行: ./start-namesrv.sh"
    exit 1
fi
echo "[INFO] NameServer 连接正常"

# 生成 broker.conf（如果不存在）
BROKER_CONF="${ROCKETMQ_HOME}/conf/broker.conf"
if [ ! -f "${BROKER_CONF}" ]; then
    echo "[INFO] 生成默认 broker.conf..."
    cat > "${BROKER_CONF}" << EOF
# RocketMQ Broker 本地开发配置
# 自动生成于: $(date)

# Broker 基础配置
brokerClusterName=DefaultCluster
brokerName=broker-a
brokerId=0

# 本地 IP（本地调试固定为 127.0.0.1，防止绑定到外网 IP）
brokerIP1=127.0.0.1

# NameServer 地址
namesrvAddr=${NAMESRV_ADDR}

# 自动创建 Topic（开发环境开启，生产环境关闭）
autoCreateTopicEnable=true
autoCreateSubscriptionGroup=true

# 存储路径（本地开发存放在源码目录下的 store）
storePathRootDir=${ROCKETMQ_HOME}/store
storePathCommitLog=${ROCKETMQ_HOME}/store/commitlog
storePathConsumerQueue=${ROCKETMQ_HOME}/store/consumequeue
storePathIndex=${ROCKETMQ_HOME}/store/index
storeCheckpoint=${ROCKETMQ_HOME}/store/checkpoint
abortFile=${ROCKETMQ_HOME}/store/abort

# 本地调试：减小文件大小加快启动
mapedFileSizeCommitLog=134217728
mapedFileSizeConsumeQueue=300000

# 刷盘策略：本地开发用异步刷盘（性能好）
flushDiskType=ASYNC_FLUSH

# 主从复制（单机不需要）
brokerRole=ASYNC_MASTER

# 监听端口
listenPort=10911

# 开发环境关闭权限校验
aclEnable=false
EOF
    echo "[INFO] broker.conf 已生成: ${BROKER_CONF}"
else
    echo "[INFO] 使用已有 broker.conf: ${BROKER_CONF}"
fi

# 复制 logback 配置
if [ ! -f "${ROCKETMQ_HOME}/conf/logback_broker.xml" ]; then
    CONF_SOURCE="${ROCKETMQ_HOME}/distribution/conf"
    if [ -d "${CONF_SOURCE}" ]; then
        cp "${CONF_SOURCE}/logback_broker.xml" "${ROCKETMQ_HOME}/conf/" 2>/dev/null || true
    fi
fi

# 检查 Broker jar
BROKER_JAR="${ROCKETMQ_HOME}/broker/target/rocketmq-broker-*.jar"
if ! ls ${BROKER_JAR} >/dev/null 2>&1; then
    echo "[ERROR] 未找到 rocketmq-broker jar，请先执行:"
    echo "  cd ${ROCKETMQ_HOME} && mvn clean install -DskipTests"
    exit 1
fi

# 组装 classpath
STORE_JAR="${ROCKETMQ_HOME}/store/target/rocketmq-store-*.jar"
COMMON_JAR="${ROCKETMQ_HOME}/common/target/rocketmq-common-*.jar"
REMOTING_JAR="${ROCKETMQ_HOME}/remoting/target/rocketmq-remoting-*.jar"
LOGGING_JAR="${ROCKETMQ_HOME}/logging/target/rocketmq-logging-*.jar"
FILTER_JAR="${ROCKETMQ_HOME}/filter/target/rocketmq-filter-*.jar"
ACL_JAR="${ROCKETMQ_HOME}/acl/target/rocketmq-acl-*.jar"

CLASSPATH=""
for jar_pattern in "${BROKER_JAR}" "${STORE_JAR}" "${COMMON_JAR}" "${REMOTING_JAR}" "${LOGGING_JAR}" "${FILTER_JAR}" "${ACL_JAR}"; do
    if ls ${jar_pattern} >/dev/null 2>&1; then
        FIRST=$(ls ${jar_pattern} | head -1)
        CLASSPATH="${CLASSPATH}:${FIRST}"
    fi
done

# 追加 Maven 本地仓库中的依赖
M2_DEPS=$(mvn -f "${ROCKETMQ_HOME}/broker/pom.xml" dependency:build-classpath -Dmdep.outputFile=/dev/stdout -q 2>/dev/null || true)
if [ -n "${M2_DEPS}" ]; then
    CLASSPATH="${CLASSPATH}:${M2_DEPS}"
fi

# 去掉开头的冒号
CLASSPATH="${CLASSPATH#:}"

# JVM 参数（本地调试适当调小内存）
JVM_OPTS="-server"
JVM_OPTS="${JVM_OPTS} -Xmx1g -Xms512m -Xss512k"
JVM_OPTS="${JVM_OPTS} -XX:+UseG1GC -XX:G1HeapRegionSize=16m"
JVM_OPTS="${JVM_OPTS} -XX:G1ReservePercent=25 -XX:InitiatingHeapOccupancyPercent=30"
JVM_OPTS="${JVM_OPTS} -XX:SoftRefLRUPolicyMSPerMB=0"
JVM_OPTS="${JVM_OPTS} -XX:+HeapDumpOnOutOfMemoryError"
JVM_OPTS="${JVM_OPTS} -XX:HeapDumpPath=${ROCKETMQ_HOME}/logs/rocketmqlogs/broker_heapdump.hprof"
JVM_OPTS="${JVM_OPTS} -Drocketmq.home.dir=${ROCKETMQ_HOME}"
JVM_OPTS="${JVM_OPTS} -Duser.home=${ROCKETMQ_HOME}"
JVM_OPTS="${JVM_OPTS} -Dlogback.configurationFile=${ROCKETMQ_HOME}/conf/logback_broker.xml"

LOG_FILE="${ROCKETMQ_HOME}/logs/rocketmqlogs/broker.log"

echo "[INFO] 启动 BrokerStartup..."
echo "[INFO] 连接 NameServer: ${NAMESRV_ADDR}"
echo "[INFO] 日志文件: ${LOG_FILE}"
echo ""

# 检查 10911 端口
if lsof -i:10911 >/dev/null 2>&1; then
    echo "[WARN] 端口 10911 已被占用，Broker 可能已在运行"
    exit 1
fi

# 启动 Broker
nohup java ${JVM_OPTS} \
    -cp "${CLASSPATH}" \
    org.apache.rocketmq.broker.BrokerStartup \
    -n "${NAMESRV_ADDR}" \
    -c "${BROKER_CONF}" \
    >> "${LOG_FILE}" 2>&1 &

BROKER_PID=$!
echo "[INFO] Broker 启动中... PID=${BROKER_PID}"
echo "${BROKER_PID}" > "${ROCKETMQ_HOME}/logs/broker.pid"

# 等待 Broker 注册到 NameServer
echo -n "[INFO] 等待 Broker 就绪"
for i in $(seq 1 40); do
    sleep 1
    echo -n "."
    if lsof -i:10911 >/dev/null 2>&1; then
        echo ""
        echo "[INFO] ✅ Broker 启动成功！监听端口 10911"
        echo "[INFO] PID: ${BROKER_PID}"
        echo "[INFO] 验证命令: sh ${ROCKETMQ_HOME}/bin/mqadmin clusterList -n ${NAMESRV_ADDR}"
        echo "[INFO] 日志: tail -f ${LOG_FILE}"
        exit 0
    fi
    if ! kill -0 "${BROKER_PID}" 2>/dev/null; then
        echo ""
        echo "[ERROR] Broker 进程意外退出，请查看日志:"
        echo "  tail -100 ${LOG_FILE}"
        exit 1
    fi
done

echo ""
echo "[WARN] 等待超时，请手动检查日志: tail -f ${LOG_FILE}"
