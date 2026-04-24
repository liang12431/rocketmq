#!/bin/bash
# 启动 RocketMQ NameServer（本地开发环境）
# 使用方法: ./start-namesrv.sh [ROCKETMQ_HOME]

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="${1:-$(cd "${SCRIPT_DIR}/../../../.." && pwd)}"

export ROCKETMQ_HOME="${PROJECT_ROOT}"

echo "========================================"
echo " RocketMQ NameServer 本地启动脚本"
echo " ROCKETMQ_HOME = ${ROCKETMQ_HOME}"
echo "========================================"

# 检查 ROCKETMQ_HOME 是否存在
if [ ! -d "${ROCKETMQ_HOME}" ]; then
    echo "[ERROR] ROCKETMQ_HOME 目录不存在: ${ROCKETMQ_HOME}"
    exit 1
fi

# 创建必要的目录
echo "[INFO] 创建必要目录..."
mkdir -p "${ROCKETMQ_HOME}/logs/rocketmqlogs"
mkdir -p "${ROCKETMQ_HOME}/store"
mkdir -p "${ROCKETMQ_HOME}/conf"

# 检查 conf 目录下是否有 logback 配置（NameServer 需要）
if [ ! -f "${ROCKETMQ_HOME}/conf/logback_namesrv.xml" ]; then
    echo "[WARN] 未找到 logback_namesrv.xml，使用源码目录中的配置..."
    CONF_SOURCE="${ROCKETMQ_HOME}/distribution/conf"
    if [ -d "${CONF_SOURCE}" ]; then
        cp "${CONF_SOURCE}/logback_namesrv.xml" "${ROCKETMQ_HOME}/conf/" 2>/dev/null || true
    fi
fi

# 从 Maven 构建输出中组装 classpath
echo "[INFO] 组装 classpath..."

NAMESRV_JAR="${ROCKETMQ_HOME}/namesrv/target/rocketmq-namesrv-*.jar"
COMMON_JAR="${ROCKETMQ_HOME}/common/target/rocketmq-common-*.jar"
REMOTING_JAR="${ROCKETMQ_HOME}/remoting/target/rocketmq-remoting-*.jar"
LOGGING_JAR="${ROCKETMQ_HOME}/logging/target/rocketmq-logging-*.jar"
SRVUTIL_JAR="${ROCKETMQ_HOME}/srvutil/target/rocketmq-srvutil-*.jar"

# 检查关键 jar 是否存在
if ! ls ${NAMESRV_JAR} >/dev/null 2>&1; then
    echo "[ERROR] 未找到 rocketmq-namesrv jar，请先执行:"
    echo "  cd ${ROCKETMQ_HOME} && mvn clean install -DskipTests -pl namesrv,common,remoting,logging,srvutil"
    exit 1
fi

# 使用 Maven 本地仓库中的依赖
M2_REPO="${HOME}/.m2/repository"
NETTY_JAR=$(find "${M2_REPO}" -name "netty-all-*.jar" 2>/dev/null | head -1)
FASTJSON_JAR=$(find "${M2_REPO}" -name "fastjson2-*.jar" 2>/dev/null | head -1)
COMMONS_LANG_JAR=$(find "${M2_REPO}" -name "commons-lang3-*.jar" 2>/dev/null | head -1)
SLF4J_JAR=$(find "${M2_REPO}" -name "slf4j-api-*.jar" 2>/dev/null | head -1)
LOGBACK_CORE=$(find "${M2_REPO}" -name "logback-core-*.jar" 2>/dev/null | head -1)
LOGBACK_CLASSIC=$(find "${M2_REPO}" -name "logback-classic-*.jar" 2>/dev/null | head -1)

# 构建 classpath：先用 Maven dependency plugin 更可靠
CLASSPATH=$(mvn -f "${ROCKETMQ_HOME}/namesrv/pom.xml" dependency:build-classpath -Dmdep.outputFile=/dev/stdout -q 2>/dev/null || true)

if [ -z "${CLASSPATH}" ]; then
    echo "[WARN] 无法通过 Maven 获取 classpath，尝试手动组装..."
    CLASSPATH="${NAMESRV_JAR}:${COMMON_JAR}:${REMOTING_JAR}:${LOGGING_JAR}:${SRVUTIL_JAR}"
    CLASSPATH="${CLASSPATH}:${NETTY_JAR}:${FASTJSON_JAR}:${COMMONS_LANG_JAR}"
    CLASSPATH="${CLASSPATH}:${SLF4J_JAR}:${LOGBACK_CORE}:${LOGBACK_CLASSIC}"
fi

# 添加本模块的 jar
for jar in ${NAMESRV_JAR} ${COMMON_JAR} ${REMOTING_JAR} ${LOGGING_JAR} ${SRVUTIL_JAR}; do
    if ls ${jar} >/dev/null 2>&1; then
        FIRST_JAR=$(ls ${jar} | head -1)
        CLASSPATH="${FIRST_JAR}:${CLASSPATH}"
    fi
done

# JVM 参数
JVM_OPTS="-server"
JVM_OPTS="${JVM_OPTS} -Xmx512m -Xms256m -Xss256k"
JVM_OPTS="${JVM_OPTS} -XX:+UseG1GC"
JVM_OPTS="${JVM_OPTS} -XX:+HeapDumpOnOutOfMemoryError"
JVM_OPTS="${JVM_OPTS} -XX:HeapDumpPath=${ROCKETMQ_HOME}/logs/rocketmqlogs/namesrv_heapdump.hprof"
JVM_OPTS="${JVM_OPTS} -Drocketmq.home.dir=${ROCKETMQ_HOME}"
JVM_OPTS="${JVM_OPTS} -Duser.home=${ROCKETMQ_HOME}"
JVM_OPTS="${JVM_OPTS} -Dlogback.configurationFile=${ROCKETMQ_HOME}/conf/logback_namesrv.xml"

LOG_FILE="${ROCKETMQ_HOME}/logs/rocketmqlogs/namesrv.log"

echo "[INFO] 启动 NamesrvStartup..."
echo "[INFO] JVM 参数: ${JVM_OPTS}"
echo "[INFO] 日志文件: ${LOG_FILE}"
echo ""

# 检查 9876 端口是否已被占用
if lsof -i:9876 >/dev/null 2>&1; then
    echo "[WARN] 端口 9876 已被占用，NameServer 可能已在运行"
    echo "[WARN] 如需重启，请先执行: ./stop-all.sh"
    exit 1
fi

# 启动 NameServer
nohup java ${JVM_OPTS} \
    -cp "${CLASSPATH}" \
    org.apache.rocketmq.namesrv.NamesrvStartup \
    >> "${LOG_FILE}" 2>&1 &

NAMESRV_PID=$!
echo "[INFO] NameServer 启动中... PID=${NAMESRV_PID}"
echo "${NAMESRV_PID}" > "${ROCKETMQ_HOME}/logs/namesrv.pid"

# 等待启动完成（最多 30 秒）
echo -n "[INFO] 等待 NameServer 就绪"
for i in $(seq 1 30); do
    sleep 1
    echo -n "."
    if lsof -i:9876 >/dev/null 2>&1; then
        echo ""
        echo "[INFO] ✅ NameServer 启动成功！监听端口 9876"
        echo "[INFO] PID: ${NAMESRV_PID}"
        echo "[INFO] 日志: tail -f ${LOG_FILE}"
        exit 0
    fi
    # 检查进程是否意外退出
    if ! kill -0 "${NAMESRV_PID}" 2>/dev/null; then
        echo ""
        echo "[ERROR] NameServer 进程意外退出，请查看日志:"
        echo "  tail -50 ${LOG_FILE}"
        exit 1
    fi
done

echo ""
echo "[WARN] 等待超时，请手动检查日志: tail -f ${LOG_FILE}"
