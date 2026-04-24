package org.apache.rocketmq.learning.lesson04;

import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.protocol.body.ClusterInfo;
import org.apache.rocketmq.common.protocol.body.KVTable;
import org.apache.rocketmq.common.protocol.route.BrokerData;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;
import org.apache.rocketmq.tools.admin.MQAdminExt;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * 第04讲 Demo：RocketMQ 集群部署形态检测工具
 *
 * <p>功能：连接一个运行中的 RocketMQ 集群，通过 AdminAPI 查询：
 * <ol>
 *   <li>集群整体拓扑（有哪些 Broker 组、每组几个节点）</li>
 *   <li>每个 Broker 的角色（Master/Slave/Leader/Follower）</li>
 *   <li>判断当前部署形态（单机/主从/DLedger/Controller）</li>
 *   <li>输出关键配置项用于诊断</li>
 * </ol>
 *
 * <p>使用方式：
 * <pre>
 *   mvn package -DskipTests
 *   java -jar target/lesson-04-demo-1.0.0.jar 127.0.0.1:9876
 * </pre>
 */
public class DeploymentChecker {

    // ──────────────────────────────────────────────────────────────────
    // 部署形态枚举
    // ──────────────────────────────────────────────────────────────────
    enum DeploymentMode {
        STANDALONE("单机模式", "适合开发/测试，无 HA 能力"),
        MASTER_SLAVE("主从模式（传统）", "静态主从，Master 宕机需人工切换"),
        DLEDGER("DLedger 模式", "Raft 选主，CommitLog 即 Raft log，自动切换"),
        CONTROLLER("Controller 模式", "独立 Controller + 自动主从切换，5.x 推荐"),
        PROXY("Proxy 模式（+以上任意）", "Proxy 层负责协议转换，Broker 层为以上形态之一"),
        UNKNOWN("未知/混合模式", "请人工核查配置");

        final String name;
        final String desc;

        DeploymentMode(String name, String desc) {
            this.name = name;
            this.desc = desc;
        }
    }

    // ──────────────────────────────────────────────────────────────────
    // 诊断结果
    // ──────────────────────────────────────────────────────────────────
    static class DiagnosticResult {
        DeploymentMode mode;
        int brokerGroupCount;
        int totalBrokerNodes;
        Map<String, String> brokerRoles = new TreeMap<>();  // brokerAddr -> role
        Map<String, String> keyConfigs = new TreeMap<>();   // config key -> value
        StringBuilder report = new StringBuilder();
    }

    // ──────────────────────────────────────────────────────────────────
    // 主入口
    // ──────────────────────────────────────────────────────────────────
    public static void main(String[] args) throws Exception {
        String namesrvAddr = args.length > 0 ? args[0] : "127.0.0.1:9876";
        System.out.println("╔═══════════════════════════════════════════════════════╗");
        System.out.println("║   RocketMQ 100讲 · 第04讲：部署形态检测工具           ║");
        System.out.println("╚═══════════════════════════════════════════════════════╝");
        System.out.println("连接 NameServer: " + namesrvAddr);
        System.out.println();

        DefaultMQAdminExt adminExt = new DefaultMQAdminExt();
        adminExt.setNamesrvAddr(namesrvAddr);
        adminExt.setAdminExtGroup("DeploymentChecker-" + System.currentTimeMillis());

        try {
            adminExt.start();
            DiagnosticResult result = diagnose(adminExt);
            printReport(result);
        } catch (MQClientException e) {
            System.err.println("❌ 无法连接到 RocketMQ: " + e.getMessage());
            System.err.println("请确保 RocketMQ NameServer 正在运行，并检查地址是否正确。");
            System.err.println();
            System.out.println("─── 离线模式：输出各部署形态说明 ───");
            printDeploymentGuide();
        } finally {
            adminExt.shutdown();
        }
    }

    // ──────────────────────────────────────────────────────────────────
    // 核心诊断逻辑
    // ──────────────────────────────────────────────────────────────────
    static DiagnosticResult diagnose(MQAdminExt adminExt) throws Exception {
        DiagnosticResult result = new DiagnosticResult();

        // 1. 获取集群信息
        ClusterInfo clusterInfo = adminExt.examineBrokerClusterInfo();
        Map<String, BrokerData> brokerAddrTable = clusterInfo.getBrokerAddrTable();

        result.brokerGroupCount = brokerAddrTable.size();
        result.totalBrokerNodes = 0;

        // 2. 遍历每个 Broker 组
        for (Map.Entry<String, BrokerData> entry : brokerAddrTable.entrySet()) {
            String brokerName = entry.getKey();
            BrokerData brokerData = entry.getValue();
            HashMap<Long, String> brokerAddrs = brokerData.getBrokerAddrs();

            result.totalBrokerNodes += brokerAddrs.size();

            System.out.println("  📦 Broker 组: " + brokerName);
            for (Map.Entry<Long, String> addrEntry : brokerAddrs.entrySet()) {
                long brokerId = addrEntry.getKey();
                String brokerAddr = addrEntry.getValue();
                String roleLabel = (brokerId == 0L) ? "Master/Leader" : "Slave/Follower(id=" + brokerId + ")";
                result.brokerRoles.put(brokerAddr, roleLabel);
                System.out.println("    ├─ " + roleLabel + " → " + brokerAddr);

                // 3. 从每个 Broker 拉取关键配置
                fetchBrokerKeyConfig(adminExt, brokerAddr, brokerName, brokerId, result);
            }
        }

        // 4. 推断部署形态
        result.mode = inferDeploymentMode(result);
        return result;
    }

    // ──────────────────────────────────────────────────────────────────
    // 从 Broker 拉取关键配置项
    // ──────────────────────────────────────────────────────────────────
    static void fetchBrokerKeyConfig(MQAdminExt adminExt, String brokerAddr,
                                     String brokerName, long brokerId,
                                     DiagnosticResult result) {
        try {
            KVTable kvTable = adminExt.fetchBrokerRuntimeStats(brokerAddr);
            if (kvTable == null || kvTable.getTable() == null) return;

            Map<String, String> stats = kvTable.getTable();
            String[] interestingKeys = {
                "brokerRole",
                "enableDLegerCommitLog",
                "dLegerSelfId",
                "dLegerPeers",
                "enableControllerMode",
                "controllerAddr",
                "haMaxGapNotInSync",
                "brokerVersion",
                "msgPutTotalTodayNow",
                "msgGetTotalTodayNow",
                "commitLogDirCapacity",
                "remainTimeBeforeOSPageCacheBusy"
            };

            String prefix = brokerName + "#" + brokerId + "#";
            for (String key : interestingKeys) {
                if (stats.containsKey(key)) {
                    result.keyConfigs.put(prefix + key, stats.get(key));
                }
            }
        } catch (Exception e) {
            result.keyConfigs.put(brokerAddr + "#fetchError", e.getMessage());
        }
    }

    // ──────────────────────────────────────────────────────────────────
    // 推断部署形态
    // ──────────────────────────────────────────────────────────────────
    static DeploymentMode inferDeploymentMode(DiagnosticResult result) {
        boolean hasDLedger = result.keyConfigs.values().stream()
            .anyMatch(v -> "true".equalsIgnoreCase(v));
        boolean hasDLedgerKey = result.keyConfigs.keySet().stream()
            .anyMatch(k -> k.contains("enableDLegerCommitLog"));
        boolean hasControllerKey = result.keyConfigs.keySet().stream()
            .anyMatch(k -> k.contains("enableControllerMode"));

        // DLedger 判断：enableDLegerCommitLog=true
        boolean isDLedger = result.keyConfigs.entrySet().stream()
            .anyMatch(e -> e.getKey().contains("enableDLegerCommitLog")
                          && "true".equalsIgnoreCase(e.getValue()));

        // Controller 判断：enableControllerMode=true
        boolean isController = result.keyConfigs.entrySet().stream()
            .anyMatch(e -> e.getKey().contains("enableControllerMode")
                          && "true".equalsIgnoreCase(e.getValue()));

        if (isDLedger) {
            return DeploymentMode.DLEDGER;
        }
        if (isController) {
            return DeploymentMode.CONTROLLER;
        }
        if (result.brokerGroupCount == 1 && result.totalBrokerNodes == 1) {
            return DeploymentMode.STANDALONE;
        }
        if (result.totalBrokerNodes > 1) {
            return DeploymentMode.MASTER_SLAVE;
        }
        return DeploymentMode.UNKNOWN;
    }

    // ──────────────────────────────────────────────────────────────────
    // 打印诊断报告
    // ──────────────────────────────────────────────────────────────────
    static void printReport(DiagnosticResult result) {
        System.out.println();
        System.out.println("═══════════════════════════════════════════════════════");
        System.out.println("  📊 诊断报告");
        System.out.println("═══════════════════════════════════════════════════════");
        System.out.printf("  部署形态: 【%s】%n", result.mode.name);
        System.out.printf("  描    述: %s%n", result.mode.desc);
        System.out.printf("  Broker 组数: %d%n", result.brokerGroupCount);
        System.out.printf("  Broker 节点总数: %d%n", result.totalBrokerNodes);
        System.out.println();

        System.out.println("  🔧 关键配置项：");
        if (result.keyConfigs.isEmpty()) {
            System.out.println("    （未能获取配置，请检查权限）");
        } else {
            result.keyConfigs.forEach((k, v) -> System.out.printf("    %-55s = %s%n", k, v));
        }

        System.out.println();
        System.out.println("  💡 架构建议：");
        printRecommendation(result.mode);
        System.out.println("═══════════════════════════════════════════════════════");
    }

    static void printRecommendation(DeploymentMode mode) {
        switch (mode) {
            case STANDALONE:
                System.out.println("    ⚠️  单机无 HA，仅适合本地开发/测试。");
                System.out.println("    → 生产环境请切换到 Controller 模式 + 多副本。");
                break;
            case MASTER_SLAVE:
                System.out.println("    ⚠️  传统主从：Master 宕机需人工介入切换。");
                System.out.println("    → 升级路径：考虑迁移到 Controller 模式以支持自动故障转移。");
                System.out.println("    → 短期加固：slaveReadEnable=true 让 Slave 分担读流量。");
                break;
            case DLEDGER:
                System.out.println("    ✅ DLedger 支持自动 Leader 选举，无需人工切换。");
                System.out.println("    ⚠️  注意：DLedger 模式下 CommitLog 格式与普通模式不兼容。");
                System.out.println("    → 5.x 新项目推荐使用 Controller 模式（更轻量，存储兼容）。");
                break;
            case CONTROLLER:
                System.out.println("    ✅ Controller 模式：自动选主 + SyncStateSet 动态副本管理。");
                System.out.println("    ✅ 存储格式与传统主从兼容，可平滑升级。");
                System.out.println("    → 搭配 Proxy 层可实现多协议接入（gRPC + Remoting）。");
                break;
            case PROXY:
                System.out.println("    ✅ Proxy 模式：多语言客户端友好，无状态横向扩展。");
                System.out.println("    → 检查 Broker 层自身的 HA 形态（Controller/DLedger）。");
                break;
            default:
                System.out.println("    ❓ 无法自动判断，请人工核查 broker.conf 配置。");
        }
    }

    // ──────────────────────────────────────────────────────────────────
    // 离线模式：打印各部署形态说明（无 RocketMQ 时也能学习）
    // ──────────────────────────────────────────────────────────────────
    static void printDeploymentGuide() {
        System.out.println();
        System.out.println("╔═══════════════════════════════════════════════════════════╗");
        System.out.println("║          RocketMQ 5.x 五种部署形态对比速查               ║");
        System.out.println("╠═════════════╦═══════════╦═══════════╦══════════╦══════════╣");
        System.out.println("║  特性       ║ 单机      ║ 主从      ║ DLedger  ║Controller║");
        System.out.println("╠═════════════╬═══════════╬═══════════╬══════════╬══════════╣");
        System.out.println("║ 自动选主    ║     ✗     ║     ✗     ║    ✅    ║    ✅    ║");
        System.out.println("║ 存储格式    ║  普通CL   ║  普通CL   ║ DLedger  ║  普通CL  ║");
        System.out.println("║ 最小节点数  ║     1     ║     2     ║    3     ║    3     ║");
        System.out.println("║ 额外组件    ║    无     ║    无     ║   无     ║Controller║");
        System.out.println("║ 适合场景    ║ 开发测试  ║ 历史项目  ║ 5.0过渡  ║ 5.x推荐  ║");
        System.out.println("╚═════════════╩═══════════╩═══════════╩══════════╩══════════╝");
        System.out.println();

        System.out.println("【单机模式】关键配置：");
        System.out.println("  brokerRole=ASYNC_MASTER");
        System.out.println("  brokerId=0");
        System.out.println("  启动：mqbroker -n 127.0.0.1:9876 -c conf/broker.conf");
        System.out.println();

        System.out.println("【主从模式】关键配置（Master）：");
        System.out.println("  brokerRole=ASYNC_MASTER   # 或 SYNC_MASTER");
        System.out.println("  brokerId=0");
        System.out.println("  haListenPort=10912");
        System.out.println("  slaveReadEnable=true      # 允许消费者从 Slave 读");
        System.out.println("（Slave 配置）：");
        System.out.println("  brokerRole=SLAVE");
        System.out.println("  brokerId=1");
        System.out.println("  haMasterAddress=<masterIP>:10912");
        System.out.println();

        System.out.println("【DLedger 模式】关键配置：");
        System.out.println("  enableDLegerCommitLog=true");
        System.out.println("  dLegerGroup=RaftNode00");
        System.out.println("  dLegerPeers=n0-<ip0>:40911;n1-<ip1>:40911;n2-<ip2>:40911");
        System.out.println("  dLegerSelfId=n0   # 各节点不同");
        System.out.println("  storePathRootDir=/data/rocketmq/dledger-n0");
        System.out.println();

        System.out.println("【Controller 模式】关键配置（Controller）：");
        System.out.println("  # controller.conf");
        System.out.println("  controllerDLegerGroup=controllerGroup");
        System.out.println("  controllerDLegerPeers=n0-<ip0>:9878;n1-<ip1>:9878;n2-<ip2>:9878");
        System.out.println("  controllerDLegerSelfId=n0");
        System.out.println("（Broker 配置）：");
        System.out.println("  enableControllerMode=true");
        System.out.println("  controllerAddr=<ct1>:9878;<ct2>:9878;<ct3>:9878");
        System.out.println();

        System.out.println("【Proxy 模式】启动命令：");
        System.out.println("  mqproxy -n 127.0.0.1:9876");
        System.out.println("  # gRPC 端口 8081，Remoting 端口 8080 默认开启");
        System.out.println("  # 客户端只需连接 Proxy 地址，无需关心 Broker 拓扑");
    }
}
