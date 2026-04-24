import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.impl.MQClientAPIImpl;
import org.apache.rocketmq.client.impl.factory.MQClientInstance;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.common.protocol.body.ClusterInfo;
import org.apache.rocketmq.common.protocol.route.BrokerData;
import org.apache.rocketmq.common.protocol.route.QueueData;
import org.apache.rocketmq.common.protocol.route.TopicRouteData;
import org.apache.rocketmq.remoting.exception.RemotingException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 第 02 讲 Demo：查询 Topic 路由信息
 *
 * 本 Demo 展示：
 * 1. 客户端如何连接 NameServer 并拉取路由数据
 * 2. TopicRouteData 的完整数据结构（brokerDatas + queueDatas）
 * 3. 从路由数据推导出可写 MessageQueue 列表（Producer 选队列的基础）
 * 4. BrokerId=0(Master) vs BrokerId>0(Slave) 的含义
 * 5. readQueueNums vs writeQueueNums 在扩缩容中的含义
 *
 * 运行方式：
 *   mvn compile exec:java -Dexec.args="localhost:9876 TopicTest"
 *
 * 源码对应：
 *   客户端路由拉取：client/.../MQClientAPIImpl.java#getTopicRouteInfoFromNameServer()
 *   路由数据结构：  common/.../route/TopicRouteData.java
 *   NameServer端：  namesrv/.../routeinfo/RouteInfoManager.java#pickupTopicRouteData()
 */
public class TopicRouteDemo {

    public static void main(String[] args) throws Exception {
        // 解析参数
        String namesrvAddr = args.length > 0 ? args[0] : "localhost:9876";
        String topic = args.length > 1 ? args[1] : "TopicTest";

        System.out.println("=== RocketMQ 全景图 Demo：查询 Topic 路由信息 ===");
        System.out.println();

        // 用 DefaultMQProducer 来访问底层的 MQClientInstance
        // 生产环境中客户端内部自动管理路由缓存，这里手动演示拉取过程
        DefaultMQProducer producer = new DefaultMQProducer("demo-producer-group");
        producer.setNamesrvAddr(namesrvAddr);
        producer.start();

        System.out.println("[NameServer] 连接地址: " + namesrvAddr);
        System.out.println("[路由查询]   Topic: " + topic);
        System.out.println();

        try {
            // ① 通过客户端实例直接查询路由（对应源码 MQClientAPIImpl#getTopicRouteInfoFromNameServer）
            MQClientInstance clientInstance = producer.getDefaultMQProducerImpl().getmQClientFactory();
            TopicRouteData routeData = clientInstance.getMQClientAPIImpl()
                    .getTopicRouteInfoFromNameServer(topic, 3000);

            printTopicRouteData(topic, routeData);

            // ② 推导可写 MessageQueue 列表（对应源码 MQClientInstance#topicRouteData2TopicPublishInfo）
            System.out.println();
            printWriteableQueues(topic, routeData);

            // ③ 推导可读 MessageQueue 列表（Consumer 使用）
            System.out.println();
            printReadableQueues(topic, routeData);

            // ④ 展示路由数据在 Producer 侧如何缓存
            System.out.println();
            printRouteCacheInfo(clientInstance, topic);

        } catch (MQClientException e) {
            if (e.getMessage() != null && e.getMessage().contains("No route info")) {
                System.out.println("[错误] Topic '" + topic + "' 路由不存在！");
                System.out.println("  → 请先创建 Topic：");
                System.out.println("     mqadmin createTopic -n " + namesrvAddr + " -t " + topic + " -c DefaultCluster");
                System.out.println();
                // 尝试查询一个系统 Topic 作为兜底演示
                System.out.println("[提示] 改为查询系统 Topic 'TBW102' 作为演示...");
                System.out.println();
                TopicRouteData systemRoute = clientInstance.getMQClientAPIImpl()
                        .getTopicRouteInfoFromNameServer("TBW102", 3000);
                printTopicRouteData("TBW102", systemRoute);
                printWriteableQueues("TBW102", systemRoute);
            } else {
                throw e;
            }
        } finally {
            producer.shutdown();
        }
    }

    /**
     * 格式化打印 TopicRouteData 完整结构
     * 对应源码：common/src/main/java/org/apache/rocketmq/common/protocol/route/TopicRouteData.java
     */
    private static void printTopicRouteData(String topic, TopicRouteData routeData) {
        System.out.println("╔══════════════════════════════════════════════════════════════╗");
        System.out.println("║        TopicRouteData 数据结构解析（NameServer 返回）          ║");
        System.out.println("╚══════════════════════════════════════════════════════════════╝");
        System.out.println();

        // ---- brokerDatas：Broker 集群信息 ----
        System.out.println("┌─ brokerDatas（Broker集群信息，来自 brokerAddrTable）");
        List<BrokerData> brokerDatas = routeData.getBrokerDatas();
        if (brokerDatas == null || brokerDatas.isEmpty()) {
            System.out.println("│  (空)");
        } else {
            for (BrokerData bd : brokerDatas) {
                System.out.println("│  BrokerName: " + bd.getBrokerName()
                        + "  (Cluster: " + bd.getCluster() + ")");
                // brokerAddrs: key=BrokerId, value=IP:Port
                // BrokerId=0 是 Master，BrokerId>0 是 Slave
                TreeMap<Long, String> sortedAddrs = new TreeMap<>(bd.getBrokerAddrs());
                for (Map.Entry<Long, String> entry : sortedAddrs.entrySet()) {
                    long brokerId = entry.getKey();
                    String role = brokerId == 0 ? "Master" : "Slave-" + brokerId;
                    System.out.printf("│    BrokerId=%-2d (%s): %s%n",
                            brokerId, role, entry.getValue());
                }
            }
        }
        System.out.println("│");

        // ---- queueDatas：队列分布信息 ----
        System.out.println("├─ queueDatas（队列分布，来自 topicQueueTable）");
        List<QueueData> queueDatas = routeData.getQueueDatas();
        if (queueDatas == null || queueDatas.isEmpty()) {
            System.out.println("│  (空)");
        } else {
            for (QueueData qd : queueDatas) {
                System.out.println("│  BrokerName: " + qd.getBrokerName());
                System.out.printf("│    readQueueNums:  %-3d  ← Consumer 可以读的队列数%n",
                        qd.getReadQueueNums());
                System.out.printf("│    writeQueueNums: %-3d  ← Producer 可以写的队列数%n",
                        qd.getWriteQueueNums());
                System.out.printf("│    perm:           %-3d  ← 权限位(%s)%n",
                        qd.getPerm(), permToString(qd.getPerm()));
                System.out.printf("│    topicSysFlag:   %-3d%n", qd.getTopicSysFlag());
            }
        }
        System.out.println("│");

        // ---- filterServerTable：过滤服务器 ----
        System.out.println("└─ filterServerTable（消息过滤服务器，通常为空）");
        Map<String, List<String>> filterTable = routeData.getFilterServerTable();
        if (filterTable == null || filterTable.isEmpty()) {
            System.out.println("  {}（未启用过滤服务器）");
        } else {
            for (Map.Entry<String, List<String>> e : filterTable.entrySet()) {
                System.out.println("  " + e.getKey() + " → " + e.getValue());
            }
        }
    }

    /**
     * 推导可写 MessageQueue 列表（这就是 Producer 看到的"选队列候选集"）
     * 对应源码：client/.../MQClientInstance.java#topicRouteData2TopicPublishInfo()
     */
    private static void printWriteableQueues(String topic, TopicRouteData routeData) {
        System.out.println("┌──────────────────────────────────────────────────────────────┐");
        System.out.println("│  可写 MessageQueue 列表（Producer 轮询发送的候选集）            │");
        System.out.println("└──────────────────────────────────────────────────────────────┘");

        List<MessageQueue> writeQueues = new ArrayList<>();

        // 构建 brokerName → brokerAddr(Master) 映射
        Map<String, String> brokerMasterAddrMap = new TreeMap<>();
        if (routeData.getBrokerDatas() != null) {
            for (BrokerData bd : routeData.getBrokerDatas()) {
                // BrokerId=0 是 Master
                String masterAddr = bd.getBrokerAddrs().get(0L);
                if (masterAddr != null) {
                    brokerMasterAddrMap.put(bd.getBrokerName(), masterAddr);
                }
            }
        }

        // 按 queueData 生成 MessageQueue
        if (routeData.getQueueDatas() != null) {
            for (QueueData qd : routeData.getQueueDatas()) {
                // 只有 perm 有写权限（bit 1 = 写）才可写
                if ((qd.getPerm() & 2) > 0) {
                    for (int i = 0; i < qd.getWriteQueueNums(); i++) {
                        MessageQueue mq = new MessageQueue(topic, qd.getBrokerName(), i);
                        writeQueues.add(mq);
                    }
                }
            }
        }

        System.out.printf("  共 %d 个可写队列（Producer 轮询发到这些队列）:%n", writeQueues.size());
        for (int i = 0; i < writeQueues.size(); i++) {
            MessageQueue mq = writeQueues.get(i);
            String masterAddr = brokerMasterAddrMap.getOrDefault(mq.getBrokerName(), "(未知)");
            System.out.printf("  [%2d] %s Queue-%d → %s%n",
                    i, mq.getBrokerName(), mq.getQueueId(), masterAddr);
        }
        System.out.println();
        System.out.println("  [架构要点] Producer 默认轮询选队列：第1条→Queue0, 第2条→Queue1, ...");
        System.out.println("             失败时 MQFaultStrategy 规避故障 Broker（30s~10min）");
    }

    /**
     * 推导可读 MessageQueue 列表（Consumer 的候选集）
     */
    private static void printReadableQueues(String topic, TopicRouteData routeData) {
        System.out.println("┌──────────────────────────────────────────────────────────────┐");
        System.out.println("│  可读 MessageQueue 列表（Consumer RebalanceImpl 分配的候选集）  │");
        System.out.println("└──────────────────────────────────────────────────────────────┘");

        int totalReadQueues = 0;
        if (routeData.getQueueDatas() != null) {
            for (QueueData qd : routeData.getQueueDatas()) {
                if ((qd.getPerm() & 4) > 0) { // bit 2 = 读
                    System.out.printf("  Broker: %s → %d 个可读队列（Queue-0 到 Queue-%d）%n",
                            qd.getBrokerName(), qd.getReadQueueNums(), qd.getReadQueueNums() - 1);
                    totalReadQueues += qd.getReadQueueNums();
                }
            }
        }
        System.out.println();
        System.out.printf("  [架构要点] 最大消费并发度 = min(%d个可读Queue, Consumer实例数)%n", totalReadQueues);
        System.out.println("             Consumer实例数超过Queue数时，多余实例永远空闲！");
    }

    /**
     * 展示路由数据的缓存机制
     * 对应源码：client/.../MQClientInstance.java#topicRouteTable（HashMap）
     */
    private static void printRouteCacheInfo(MQClientInstance clientInstance, String topic) {
        System.out.println("┌──────────────────────────────────────────────────────────────┐");
        System.out.println("│  客户端路由缓存机制                                            │");
        System.out.println("└──────────────────────────────────────────────────────────────┘");
        System.out.println("  缓存结构（源码：MQClientInstance.topicRouteTable）：");
        System.out.println("    HashMap<String /*topic*/, TopicRouteData> topicRouteTable");
        System.out.println();
        System.out.println("  缓存刷新策略（源码：MQClientInstance#startScheduledTask()）：");
        System.out.println("    定时任务：每 30 秒拉一次 NameServer（pollNameServerInterval=30000ms）");
        System.out.println("    触发条件：第一次发消息 or 定时刷新");
        System.out.println("    NameServer 变更到客户端感知：最长 30s（定时间隔）+ 120s（Broker心跳超时）= 150s");
        System.out.println();
        System.out.println("  [架构要点] 150秒内：路由短暂陈旧 → 发到已下线Broker → 失败 → SDK自动重试");
        System.out.println("             这就是 NameServer 选择"最终一致"而非"强一致"的代价");

        // 查询当前缓存状态
        TopicRouteData cached = clientInstance.getTopicRouteTable().get(topic);
        System.out.println();
        System.out.printf("  当前 '%s' 路由缓存状态: %s%n",
                topic, cached != null ? "已缓存（" + cached.getQueueDatas().size() + " 个 Broker 的队列数据）" : "未缓存");
    }

    /**
     * 将 perm 数字转为可读字符串
     * perm 是位掩码：bit2=读(4), bit1=写(2)
     */
    private static String permToString(int perm) {
        StringBuilder sb = new StringBuilder();
        if ((perm & 4) > 0) sb.append("可读");
        if ((perm & 2) > 0) {
            if (sb.length() > 0) sb.append("+");
            sb.append("可写");
        }
        if (sb.length() == 0) sb.append("无权限");
        return sb.toString();
    }
}
