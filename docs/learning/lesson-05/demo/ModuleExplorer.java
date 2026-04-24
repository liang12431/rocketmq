package org.apache.rocketmq.learning.lesson05;

import org.apache.rocketmq.client.impl.MQClientManager;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.ResponseCode;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 第05讲 Demo：RocketMQ 模块结构探索工具
 *
 * <p>本工具通过反射手段，帮助读者在不启动 RocketMQ 的情况下，直观地看到各关键类的
 * 结构，从而建立"源码地图"。包含以下演示：
 *
 * <ol>
 *   <li>列出所有 RequestCode（Broker 处理哪些请求类型）</li>
 *   <li>列出 MessageExt 的所有字段（消息的完整数据结构）</li>
 *   <li>打印各模块的包路径（展示 24 个模块的包结构）</li>
 *   <li>列出 MixAll 中的关键常量（系统 Topic、偏移量等）</li>
 *   <li>探索 DefaultMQProducer 的公开 API 方法</li>
 * </ol>
 *
 * <p>使用方式：
 * <pre>
 *   mvn package -DskipTests
 *   java -jar target/lesson-05-demo-1.0.0.jar
 *   java -jar target/lesson-05-demo-1.0.0.jar requestcodes    # 只看请求码
 *   java -jar target/lesson-05-demo-1.0.0.jar messagefields   # 只看消息字段
 *   java -jar target/lesson-05-demo-1.0.0.jar modules         # 只看模块说明
 *   java -jar target/lesson-05-demo-1.0.0.jar constants       # 只看系统常量
 *   java -jar target/lesson-05-demo-1.0.0.jar producerapi     # 只看 Producer API
 * </pre>
 */
public class ModuleExplorer {

    // ─────────────────────────────────────────────────────────────────
    // 24 个模块的元数据（内容来自 apache/rocketmq 仓库 pom.xml + 源码分析）
    // ─────────────────────────────────────────────────────────────────
    static final List<ModuleInfo> MODULES = new ArrayList<>();

    static {
        // 基础层
        reg("common",       "公共层",   "消息定义、配置类、工具方法、枚举常量",
            "org.apache.rocketmq.common",
            "MessageExt / BrokerConfig / MixAll / RemotingHelper",
            "被几乎所有模块依赖，改动风险最高");
        reg("remoting",     "公共层",   "Netty 网络通信层，RequestCode + Processor 分发框架",
            "org.apache.rocketmq.remoting",
            "NettyRemotingServer / NettyRemotingClient / RemotingCommand",
            "Broker、NameServer、Client 均依赖此模块发消息");
        reg("logging",      "公共层",   "SLF4J 日志门面适配，InternalLogger 接口",
            "org.apache.rocketmq.logging",
            "InternalLoggerFactory / Slf4jLoggerFactory",
            "屏蔽具体日志实现，模块内部均通过此层打日志");
        reg("srvutil",      "公共层",   "服务器工具：命令行参数解析、ServerUtil.createCommandOption",
            "org.apache.rocketmq.srvutil",
            "ServerUtil / ServiceThread",
            "ServiceThread 是 Broker 内部众多后台线程的基类");

        // 核心服务层
        reg("namesrv",      "核心服务", "NameServer 注册中心，维护 Broker 路由表（内存），无持久化",
            "org.apache.rocketmq.namesrv",
            "NamesrvController / RouteInfoManager / DefaultRequestProcessor",
            "RouteInfoManager 的 brokerAddrTable 是路由信息的核心数据结构");
        reg("store",        "核心服务", "存储引擎：CommitLog + ConsumeQueue + IndexFile + MappedFile",
            "org.apache.rocketmq.store",
            "DefaultMessageStore / CommitLog / ConsumeQueue / IndexFile / MappedFile",
            "存储是 RocketMQ 性能的核心，顺序写 + mmap + PageCache 三件套");
        reg("filter",       "核心服务", "SQL92 过滤表达式编译，BloomFilter 加速订阅匹配",
            "org.apache.rocketmq.filter",
            "SqlFilter / ConsumerFilterManager / ExpressionMessageFilter",
            "Tag 过滤在客户端完成，SQL92 过滤在 Broker 侧编译执行");
        reg("broker",       "核心服务", "Broker 核心：请求处理（Processor）+ HA + 事务消息 + 定时消息",
            "org.apache.rocketmq.broker",
            "BrokerController / SendMessageProcessor / PullMessageProcessor / HAService",
            "最大的模块，包含约 200 个类；入口是 BrokerController.start()");

        // 安全层
        reg("acl",          "安全层",   "aclv1 访问控制：IP 白名单 + 签名验证 + 主题权限",
            "org.apache.rocketmq.acl",
            "PlainPermissionManager / PlainPermissionLoader / AclClientRPCHook",
            "acl 配置在 conf/plain_acl.yml，热更新无需重启");
        reg("auth",         "安全层",   "5.x 新版 RBAC 鉴权：用户/角色/策略三层模型",
            "org.apache.rocketmq.auth",
            "AuthenticationMetadataManager / AuthorizationMetadataManager / PolicyManager",
            "与 acl 并存，逐步替代 acl；Proxy 层鉴权走 auth 模块");

        // 5.x 新模块
        reg("proxy",        "5.x新模块", "gRPC + Remoting 双协议代理；PopCK 管理；协议翻译层",
            "org.apache.rocketmq.proxy",
            "ProxyStartup / GrpcMessagingActivity / RemotingProxyOutClient",
            "PopCK 是关键：Proxy 持有消息\"借条\"，超时未 Ack 自动重投");
        reg("tieredstore",  "5.x新模块", "冷热分层存储：将历史消息卸载到 OSS/S3/MinIO",
            "org.apache.rocketmq.tieredstore",
            "TieredMessageStore / TieredContainerManager / TieredFlatFile",
            "接入点是 MessageStorePluginContext，对 Broker 透明");
        reg("controller",   "5.x新模块", "自动主从切换控制器；SyncStateSet 动态副本集管理",
            "org.apache.rocketmq.controller",
            "ControllerManager / DLedgerController / ReplicasInfoManager",
            "SyncStateSet 是关键状态：只有在集合内的 Slave 才能被选为新 Master");
        reg("container",    "5.x新模块", "多 Broker 容器：一个 JVM 进程内运行多个 BrokerController",
            "org.apache.rocketmq.container",
            "BrokerContainer / InnerBrokerController",
            "资源复用场景：测试环境或轻量部署");

        // 客户端与工具层
        reg("client",       "客户端",   "Producer / Consumer SDK 核心；MQClientInstance 单例管理",
            "org.apache.rocketmq.client",
            "DefaultMQProducer / DefaultMQPushConsumer / MQClientInstance / RebalanceImpl",
            "MQClientInstance 是进程内的\"连接池管理器\"，按 clientId 单例");
        reg("tools",        "工具层",   "mqadmin 命令行工具；DefaultMQAdminExt 实现",
            "org.apache.rocketmq.tools",
            "DefaultMQAdminExt / UpdateTopicSubCommand / ClusterListSubCommand",
            "生产运维必备；源码是学习 AdminAPI 的最佳参考");
        reg("example",      "工具层",   "官方示例代码：基础生产/消费 + 事务 + 顺序 + 延迟消息",
            "org.apache.rocketmq.example",
            "QuickStart / TransactionProducer / OrderedProducer",
            "新手入门起点，API 用法一览无遗");
        reg("openmessaging", "工具层",  "OpenMessaging 标准适配层，提供厂商无关的消息 API",
            "org.apache.rocketmq.openmessaging",
            "RocketMQMessaging / RocketMQProducer",
            "OpenMessaging 标准已不活跃，生产项目建议直接用原生 API");

        // 构建与基础设施
        reg("distribution", "构建层",   "打包发布配置：生成 binary 包、conf 目录模板",
            "(无 Java 源码，为 Maven 打包配置)",
            "conf/broker.conf / conf/logback_broker.xml",
            "mvn package -pl distribution -am 生成完整 binary 包");
        reg("test",         "构建层",   "集成测试：EmbeddedBroker + ContainerTestBase",
            "org.apache.rocketmq.test",
            "BaseConf / RMQNormalProducer / RMQNormalConsumer",
            "内嵌 Broker 测试是 RocketMQ 的核心测试策略，无需外部依赖");
        reg("dev",          "构建层",   "开发工具脚本：checkstyle 白名单、代码生成工具",
            "(脚本文件，无 Java 源码)",
            "style/checkstyle.xml / style/rocketmq-checkstyle-suppression.xml",
            "checkstyle 强制规范：行长 ≤ 120，禁止 System.out");
        reg("style",        "构建层",   "Checkstyle 规则配置文件目录",
            "(XML 配置)",
            "checkstyle.xml",
            "提交 PR 前 mvn checkstyle:check 验证，CI 会自动执行");
        reg("bazel",        "构建层",   "Bazel 构建支持（实验性），适合大型 monorepo 构建加速",
            "(BUILD 文件)",
            "WORKSPACE / BUILD",
            "生产项目通常用 Maven，Bazel 支持尚在完善中");
        reg("docs",         "文档层",   "文档目录：架构设计文档、API 参考、部署指南",
            "(Markdown 文件)",
            "docs/en/controller/design.md / docs/cn/",
            "你现在正在阅读的这个目录 😄");
    }

    // ─────────────────────────────────────────────────────────────────
    // 主入口
    // ─────────────────────────────────────────────────────────────────
    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0].toLowerCase() : "all";

        printBanner();

        switch (mode) {
            case "requestcodes":
                exploreRequestCodes();
                break;
            case "messagefields":
                exploreMessageFields();
                break;
            case "modules":
                exploreModules();
                break;
            case "constants":
                exploreConstants();
                break;
            case "producerapi":
                exploreProducerAPI();
                break;
            default:
                exploreModules();
                System.out.println();
                exploreRequestCodes();
                System.out.println();
                exploreMessageFields();
                System.out.println();
                exploreConstants();
                System.out.println();
                exploreProducerAPI();
        }
    }

    // ─────────────────────────────────────────────────────────────────
    // 1. 列出所有 RequestCode（来自 remoting 模块）
    // ─────────────────────────────────────────────────────────────────
    static void exploreRequestCodes() throws Exception {
        println("═", 70);
        System.out.println("  📡 RequestCode 全览（remoting 模块）");
        System.out.println("  源码坐标：remoting/src/main/java/org/apache/rocketmq/remoting/protocol/RequestCode.java");
        println("─", 70);

        // 按值分组：Send / Pull / Admin / HA 等类别
        Map<String, List<String>> grouped = new LinkedHashMap<>();
        grouped.put("消息发送/消费", new ArrayList<>());
        grouped.put("主题管理", new ArrayList<>());
        grouped.put("消费者管理", new ArrayList<>());
        grouped.put("Broker 管理", new ArrayList<>());
        grouped.put("HA 同步", new ArrayList<>());
        grouped.put("事务消息", new ArrayList<>());
        grouped.put("其他", new ArrayList<>());

        Field[] fields = RequestCode.class.getDeclaredFields();
        for (Field f : fields) {
            if (!Modifier.isStatic(f.getModifiers())) continue;
            f.setAccessible(true);
            int code = f.getInt(null);
            String name = f.getName();
            String entry = String.format("  %-45s = %d", name, code);

            if (name.contains("SEND") || name.contains("PULL") || name.contains("POP")
                    || name.contains("ACK") || name.contains("CONSUME")) {
                grouped.get("消息发送/消费").add(entry);
            } else if (name.contains("TOPIC") || name.contains("SUBSCRIPTION")) {
                grouped.get("主题管理").add(entry);
            } else if (name.contains("CONSUMER") || name.contains("GROUP")) {
                grouped.get("消费者管理").add(entry);
            } else if (name.contains("BROKER") || name.contains("CLUSTER")
                    || name.contains("CONFIG") || name.contains("STATS")) {
                grouped.get("Broker 管理").add(entry);
            } else if (name.contains("HA") || name.contains("REPLICA")
                    || name.contains("CONTROLLER") || name.contains("LEADER")) {
                grouped.get("HA 同步").add(entry);
            } else if (name.contains("TRANSACTION") || name.contains("END_TRANSACTION")
                    || name.contains("CHECK")) {
                grouped.get("事务消息").add(entry);
            } else {
                grouped.get("其他").add(entry);
            }
        }

        for (Map.Entry<String, List<String>> g : grouped.entrySet()) {
            if (!g.getValue().isEmpty()) {
                System.out.println("\n【" + g.getKey() + "】");
                g.getValue().forEach(System.out::println);
            }
        }

        long totalCount = Arrays.stream(fields)
            .filter(f -> Modifier.isStatic(f.getModifiers())).count();
        System.out.println();
        System.out.println("  📌 合计 RequestCode 数量：" + totalCount);
        System.out.println("  💡 每个 RequestCode 对应 Broker 中的一个 Processor.processRequest() 分支");
    }

    // ─────────────────────────────────────────────────────────────────
    // 2. 探索 MessageExt 字段（来自 common 模块）
    // ─────────────────────────────────────────────────────────────────
    static void exploreMessageFields() {
        println("═", 70);
        System.out.println("  📨 MessageExt 完整字段结构（common 模块）");
        System.out.println("  源码坐标：common/src/main/java/org/apache/rocketmq/common/message/MessageExt.java");
        println("─", 70);

        // 按层次展示：Message → MessageExt → MessageExtBrokerInner
        Map<String, String> fieldAnnotations = new HashMap<>();
        fieldAnnotations.put("topic",           "消息主题（必填）");
        fieldAnnotations.put("body",             "消息体字节数组（最大 4MB）");
        fieldAnnotations.put("flag",             "用户自定义 flag（低 3 位系统保留）");
        fieldAnnotations.put("properties",       "扩展属性 Map（TAG/KEY/DELAY_LEVEL 等存此处）");
        fieldAnnotations.put("transactionId",    "事务 ID（仅 Half 消息有值）");
        fieldAnnotations.put("msgId",            "全局唯一消息 ID（由 Broker IP+端口+offset 生成）");
        fieldAnnotations.put("offsetMsgId",      "物理 offset 编码的消息 ID（可用于直接定位 CommitLog）");
        fieldAnnotations.put("commitLogOffset",  "在 CommitLog 文件中的物理偏移量（核心位置信息）");
        fieldAnnotations.put("queueId",          "消息所在的 Queue 编号（0~writeQueueNums-1）");
        fieldAnnotations.put("queueOffset",      "在 ConsumeQueue 中的逻辑偏移量（消费进度追踪依据）");
        fieldAnnotations.put("sysFlag",          "系统标志位（压缩/多队列/事务类型）");
        fieldAnnotations.put("bornTimestamp",    "消息生产时间戳（Producer 端）");
        fieldAnnotations.put("bornHost",         "Producer 的 IP+Port（SocketAddress）");
        fieldAnnotations.put("storeTimestamp",   "Broker 存储时间戳（精确到 ms）");
        fieldAnnotations.put("storeHost",        "Broker 的 IP+Port");
        fieldAnnotations.put("reconsumeTimes",   "重试次数（超过 maxReconsumeTimes 进死信队列）");
        fieldAnnotations.put("bodyCRC",          "消息体 CRC32 校验值");
        fieldAnnotations.put("preparedTransactionOffset", "事务 Half 消息的 CommitLog offset");

        System.out.println();
        System.out.printf("  %-35s %-10s %s%n", "字段名", "层次", "含义");
        println("─", 70);

        Class<?>[] hierarchy = {
            org.apache.rocketmq.common.message.Message.class,
            MessageExt.class
        };
        String[] layerNames = {"Message（用户可见）", "MessageExt（Broker 内部）"};

        for (int i = 0; i < hierarchy.length; i++) {
            System.out.println("  [" + layerNames[i] + "]");
            for (Field f : hierarchy[i].getDeclaredFields()) {
                if (Modifier.isStatic(f.getModifiers())) continue;
                String annotation = fieldAnnotations.getOrDefault(f.getName(), "");
                System.out.printf("    %-33s %-6s  %s%n",
                    f.getType().getSimpleName() + " " + f.getName(),
                    "",
                    annotation);
            }
        }

        System.out.println();
        System.out.println("  💡 关键：msgId 和 offsetMsgId 都是\"消息ID\"，区别在于：");
        System.out.println("     - msgId: 由 Producer 或 Broker 生成，全局唯一，无法直接定位存储位置");
        System.out.println("     - offsetMsgId: 编码了 Broker IP + CommitLog offset，可直接 seek 到存储位置");
        System.out.println("  → 用 mqadmin queryMsgById 时，优先使用 offsetMsgId 速度更快");
    }

    // ─────────────────────────────────────────────────────────────────
    // 3. 打印 24 个模块说明
    // ─────────────────────────────────────────────────────────────────
    static void exploreModules() {
        println("═", 70);
        System.out.println("  📦 RocketMQ 5.x 24 个模块导读清单");
        println("─", 70);

        String currentCategory = "";
        for (ModuleInfo m : MODULES) {
            if (!m.category.equals(currentCategory)) {
                System.out.println();
                System.out.println("  【" + m.category + "】");
                currentCategory = m.category;
            }
            System.out.printf("  %-15s %s%n", m.name, m.oneLineSummary);
            System.out.printf("  %-15s 包路径: %s%n", "", m.packagePath);
            System.out.printf("  %-15s 关键类: %s%n", "", m.keyClasses);
            System.out.printf("  %-15s 💡 %s%n", "", m.tip);
            System.out.println();
        }

        System.out.println("  📊 统计：");
        Map<String, Long> categoryCounts = new TreeMap<>();
        for (ModuleInfo m : MODULES) {
            categoryCounts.merge(m.category, 1L, Long::sum);
        }
        categoryCounts.forEach((cat, cnt) ->
            System.out.printf("    %-12s %d 个模块%n", cat, cnt));
        System.out.println("    ─────────────────");
        System.out.printf("    %-12s %d 个模块%n", "合计", MODULES.size());
    }

    // ─────────────────────────────────────────────────────────────────
    // 4. 探索 MixAll 关键常量
    // ─────────────────────────────────────────────────────────────────
    static void exploreConstants() throws Exception {
        println("═", 70);
        System.out.println("  🔑 MixAll 关键常量（common 模块）");
        System.out.println("  源码坐标：common/src/main/java/org/apache/rocketmq/common/MixAll.java");
        println("─", 70);

        Field[] fields = MixAll.class.getDeclaredFields();
        System.out.println();
        System.out.printf("  %-45s %s%n", "常量名", "值");
        println("─", 70);

        for (Field f : fields) {
            if (!Modifier.isStatic(f.getModifiers()) || !Modifier.isFinal(f.getModifiers())) continue;
            if (!f.getType().equals(String.class) && !f.getType().equals(long.class)
                    && !f.getType().equals(int.class)) continue;
            f.setAccessible(true);
            Object val = f.get(null);
            System.out.printf("  %-45s %s%n", f.getName(), val);
        }

        System.out.println();
        System.out.println("  💡 常用常量解读：");
        System.out.println("     RETRY_GROUP_TOPIC_PREFIX (%RETRY%)   → 消费失败重试队列前缀");
        System.out.println("     DLQ_GROUP_TOPIC_PREFIX   (%DLQ%)     → 死信队列前缀");
        System.out.println("     MASTER_ID = 0                        → brokerId=0 的节点即为 Master");
        System.out.println("     DEFAULT_CONSUMER_GROUP              → 默认消费者组名");
        System.out.println("     BENCHMARK_TOPIC                     → 性能压测专用 Topic");
    }

    // ─────────────────────────────────────────────────────────────────
    // 5. 探索 DefaultMQProducer 公开 API
    // ─────────────────────────────────────────────────────────────────
    static void exploreProducerAPI() {
        println("═", 70);
        System.out.println("  👤 DefaultMQProducer 公开方法一览（client 模块）");
        System.out.println("  源码坐标：client/src/main/java/org/apache/rocketmq/client/producer/DefaultMQProducer.java");
        println("─", 70);

        Method[] methods = DefaultMQProducer.class.getMethods();
        Map<String, List<String>> grouped = new LinkedHashMap<>();
        grouped.put("生命周期", new ArrayList<>());
        grouped.put("同步发送", new ArrayList<>());
        grouped.put("异步发送", new ArrayList<>());
        grouped.put("单向发送", new ArrayList<>());
        grouped.put("批量发送", new ArrayList<>());
        grouped.put("查询与运维", new ArrayList<>());
        grouped.put("配置 Getter/Setter", new ArrayList<>());

        for (Method m : methods) {
            if (m.getDeclaringClass().equals(Object.class)) continue;
            String sig = m.getReturnType().getSimpleName() + " " + m.getName()
                + "(" + summarizeParams(m) + ")";

            String name = m.getName();
            if (name.equals("start") || name.equals("shutdown")) {
                grouped.get("生命周期").add("  " + sig);
            } else if (name.startsWith("send") && !hasParam(m, "SendCallback")) {
                if (hasParam(m, "Collection") || hasParam(m, "List")) {
                    grouped.get("批量发送").add("  " + sig);
                } else {
                    grouped.get("同步发送").add("  " + sig);
                }
            } else if (name.startsWith("send") && hasParam(m, "SendCallback")) {
                grouped.get("异步发送").add("  " + sig);
            } else if (name.startsWith("sendOneway")) {
                grouped.get("单向发送").add("  " + sig);
            } else if (name.startsWith("query") || name.startsWith("fetch")
                    || name.startsWith("search") || name.startsWith("view")) {
                grouped.get("查询与运维").add("  " + sig);
            } else if (name.startsWith("get") || name.startsWith("set") || name.startsWith("is")) {
                grouped.get("配置 Getter/Setter").add("  " + sig);
            } else {
                grouped.get("同步发送").add("  " + sig);
            }
        }

        for (Map.Entry<String, List<String>> g : grouped.entrySet()) {
            if (!g.getValue().isEmpty()) {
                System.out.println("\n  【" + g.getKey() + "】");
                g.getValue().stream().distinct().sorted().forEach(System.out::println);
            }
        }

        System.out.println();
        System.out.println("  💡 API 设计要点：");
        System.out.println("     同步 send()     → 等待 Broker ACK，适合对可靠性要求高的场景");
        System.out.println("     异步 send(cb)   → 回调通知，适合高吞吐、不阻塞主线程场景");
        System.out.println("     sendOneway()    → 发完不管，日志场景；可能丢消息");
        System.out.println("     批量 send(list) → 同一 Topic 同一 Queue，合并网络 RTT");
    }

    // ─────────────────────────────────────────────────────────────────
    // 工具方法
    // ─────────────────────────────────────────────────────────────────
    static void printBanner() {
        System.out.println("╔══════════════════════════════════════════════════════════════════════╗");
        System.out.println("║   RocketMQ 100讲 · 第05讲：源码工程结构探索工具                      ║");
        System.out.println("║   用法: java -jar lesson-05-demo.jar [modules|requestcodes|...]      ║");
        System.out.println("╚══════════════════════════════════════════════════════════════════════╝");
        System.out.println();
    }

    static void println(String ch, int n) {
        StringBuilder sb = new StringBuilder("  ");
        for (int i = 0; i < n; i++) sb.append(ch);
        System.out.println(sb);
    }

    static String summarizeParams(Method m) {
        Class<?>[] types = m.getParameterTypes();
        if (types.length == 0) return "";
        if (types.length > 3) return types.length + " params";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < types.length; i++) {
            if (i > 0) sb.append(", ");
            sb.append(types[i].getSimpleName());
        }
        return sb.toString();
    }

    static boolean hasParam(Method m, String typeName) {
        for (Class<?> t : m.getParameterTypes()) {
            if (t.getSimpleName().contains(typeName)) return true;
        }
        return false;
    }

    static void reg(String name, String category, String summary,
                    String pkg, String keyClasses, String tip) {
        MODULES.add(new ModuleInfo(name, category, summary, pkg, keyClasses, tip));
    }

    // ─────────────────────────────────────────────────────────────────
    // 模块元数据类
    // ─────────────────────────────────────────────────────────────────
    static class ModuleInfo {
        final String name;
        final String category;
        final String oneLineSummary;
        final String packagePath;
        final String keyClasses;
        final String tip;

        ModuleInfo(String name, String category, String oneLineSummary,
                   String packagePath, String keyClasses, String tip) {
            this.name = name;
            this.category = category;
            this.oneLineSummary = oneLineSummary;
            this.packagePath = packagePath;
            this.keyClasses = keyClasses;
            this.tip = tip;
        }
    }
}
