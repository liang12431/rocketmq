#!/bin/bash
# 停止所有本地 RocketMQ 进程

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="${1:-$(cd "${SCRIPT_DIR}/../../../.." && pwd)}"

echo "========================================"
echo " 停止本地 RocketMQ 进程"
echo "========================================"

STOPPED=0

# 先停止 Broker（让它有机会从 NameServer 注销）
BROKER_PID=$(pgrep -f "BrokerStartup" 2>/dev/null || echo "")
if [ -n "${BROKER_PID}" ]; then
    echo "[INFO] 停止 Broker (PID: ${BROKER_PID})..."
    kill "${BROKER_PID}"
    # 等待优雅退出
    for i in $(seq 1 15); do
        sleep 1
        if ! kill -0 "${BROKER_PID}" 2>/dev/null; then
            echo "[INFO] ✅ Broker 已停止"
            STOPPED=$((STOPPED + 1))
            break
        fi
        echo -n "."
    done
    # 如果还没退出，强制杀死
    if kill -0 "${BROKER_PID}" 2>/dev/null; then
        echo ""
        echo "[WARN] Broker 未能优雅退出，强制终止..."
        kill -9 "${BROKER_PID}" 2>/dev/null || true
        echo "[INFO] Broker 已强制终止"
        STOPPED=$((STOPPED + 1))
    fi
else
    echo "[INFO] 未发现运行中的 Broker 进程"
fi

# 清理 pid 文件
PID_FILE="${PROJECT_ROOT}/logs/broker.pid"
if [ -f "${PID_FILE}" ]; then
    rm -f "${PID_FILE}"
fi

echo ""
sleep 1

# 再停止 NameServer
NAMESRV_PID=$(pgrep -f "NamesrvStartup" 2>/dev/null || echo "")
if [ -n "${NAMESRV_PID}" ]; then
    echo "[INFO] 停止 NameServer (PID: ${NAMESRV_PID})..."
    kill "${NAMESRV_PID}"
    for i in $(seq 1 10); do
        sleep 1
        if ! kill -0 "${NAMESRV_PID}" 2>/dev/null; then
            echo "[INFO] ✅ NameServer 已停止"
            STOPPED=$((STOPPED + 1))
            break
        fi
        echo -n "."
    done
    if kill -0 "${NAMESRV_PID}" 2>/dev/null; then
        echo ""
        echo "[WARN] NameServer 未能优雅退出，强制终止..."
        kill -9 "${NAMESRV_PID}" 2>/dev/null || true
        echo "[INFO] NameServer 已强制终止"
        STOPPED=$((STOPPED + 1))
    fi
else
    echo "[INFO] 未发现运行中的 NameServer 进程"
fi

# 清理 pid 文件
PID_FILE="${PROJECT_ROOT}/logs/namesrv.pid"
if [ -f "${PID_FILE}" ]; then
    rm -f "${PID_FILE}"
fi

echo ""
echo "========================================"
if [ "${STOPPED}" -gt 0 ]; then
    echo " ✅ 已停止 ${STOPPED} 个进程"
else
    echo " ℹ️  没有发现需要停止的进程"
fi
echo "========================================"

# 验证端口是否已释放
sleep 1
if lsof -i:9876 >/dev/null 2>&1 || lsof -i:10911 >/dev/null 2>&1; then
    echo "[WARN] 部分端口仍被占用，请手动检查:"
    lsof -i:9876 -i:10911 2>/dev/null || true
fi
