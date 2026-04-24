package demo;

import org.apache.rocketmq.common.admin.ConsumeStats;
import org.apache.rocketmq.common.admin.OffsetWrapper;
import org.apache.rocketmq.common.admin.TopicStatsTable;
import org.apache.rocketmq.common.admin.TopicOffset;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.common.protocol.body.ClusterInfo;
import org.apache.rocketmq.common.protocol.body.TopicList;
import org.apache.rocketmq.common.protocol.route.BrokerData;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;

import java.util.Map;
import java.util.Set;

/**
 * AdminApiDemo: 使用MQAdminExt API编程查询RocketMQ集群信息
 * 等同于通过代码执行 mqadmin 命令
 * 适用于：监控系统集成、自动化运维、巡检工具
 *
 * 对应mqadmin命令：
 *   topicList    -> admin.fetchAllTopicList()
 *   clusterList  -> admin.examineBrokerClusterInfo()
 *   topicStatus  -> admin.examineTopicStats(topic)
 *   consumerProgress -> admin.examineConsumeStats(consumerGroup)
 */
public class AdminApiDemo {
    private static final String NAME_SERVER = "localhost:9876";
    private static final String TOPIC = "LessonTopic";
    private static final String CONSUMER_GROUP = "LessonConsumerGroup";

    public static void main(String[] args) throws Exception {
        DefaultMQAdminExt admin = new DefaultMQAdminExt("AdminApiDemoGroup");
        admin.setNamesrvAddr(NAME_SERVER);
        admin.start();

        try {
            System.out.println("========== 1. topicList ==========");
            queryTopicList(admin);

            System.out.println("\n========== 2. clusterList ==========");
            queryClusterInfo(admin);

            System.out.println("\n========== 3. topicStatus ==========");
            queryTopicStatus(admin);

            System.out.println("\n========== 4. consumerProgress (积压量) ==========");
            queryConsumerProgress(admin);

        } finally {
            admin.shutdown();
        }
    }

    static void queryTopicList(DefaultMQAdminExt admin) throws Exception {
        TopicList topicList = admin.fetchAllTopicList();
        Set<String> topics = topicList.getTopicList();
        System.out.printf("集群共有 %d 个Topic:%n", topics.size());
        // 过滤系统Topic（以%开头）
        topics.stream()
            .filter(t -> !t.startsWith("%") && !t.startsWith("rmq_sys_"))
            .sorted()
            .forEach(t -> System.out.println("  - " + t));
    }

    static void queryClusterInfo(DefaultMQAdminExt admin) throws Exception {
        ClusterInfo clusterInfo = admin.examineBrokerClusterInfo();
        Map<String, BrokerData> brokerAddrTable = clusterInfo.getBrokerAddrTable();

        System.out.println("集群名称 | Broker名称 | Master地址 | Slave地址");
        System.out.println("-".repeat(80));

        Map<String, Set<String>> clusterAddrTable = clusterInfo.getClusterAddrTable();
        for (Map.Entry<String, Set<String>> clusterEntry : clusterAddrTable.entrySet()) {
            String clusterName = clusterEntry.getKey();
            for (String brokerName : clusterEntry.getValue()) {
                BrokerData brokerData = brokerAddrTable.get(brokerName);
                if (brokerData != null) {
                    String masterAddr = brokerData.getBrokerAddrs().get(0L); // BrokerID=0是Master
                    String slaveAddr = brokerData.getBrokerAddrs().get(1L);  // BrokerID=1是Slave
                    System.out.printf("%-20s | %-15s | %-20s | %s%n",
                        clusterName, brokerName,
                        masterAddr != null ? masterAddr : "N/A",
                        slaveAddr != null ? slaveAddr : "无Slave");
                }
            }
        }
    }

    static void queryTopicStatus(DefaultMQAdminExt admin) throws Exception {
        try {
            TopicStatsTable statsTable = admin.examineTopicStats(TOPIC);
            System.out.printf("Topic: %s%n", TOPIC);
            System.out.println("Queue | BrokerName | MinOffset | MaxOffset | LastUpdateTime");
            System.out.println("-".repeat(80));

            for (Map.Entry<MessageQueue, TopicOffset> entry : statsTable.getOffsetTable().entrySet()) {
                MessageQueue mq = entry.getKey();
                TopicOffset offset = entry.getValue();
                System.out.printf("%-5d | %-20s | %-10d | %-10d | %s%n",
                    mq.getQueueId(), mq.getBrokerName(),
                    offset.getMinOffset(), offset.getMaxOffset(),
                    new java.util.Date(offset.getLastUpdateTimestamp()));
            }
        } catch (Exception e) {
            System.out.println("Topic不存在或查询失败: " + e.getMessage());
        }
    }

    static void queryConsumerProgress(DefaultMQAdminExt admin) throws Exception {
        try {
            ConsumeStats stats = admin.examineConsumeStats(CONSUMER_GROUP);
            System.out.printf("ConsumerGroup: %s%n", CONSUMER_GROUP);
            System.out.println("Queue | BrokerOffset | ConsumerOffset | 积压量(Diff) | 积压时长(ms)");
            System.out.println("-".repeat(90));

            long totalDiff = 0;
            for (Map.Entry<MessageQueue, OffsetWrapper> entry : stats.getOffsetTable().entrySet()) {
                MessageQueue mq = entry.getKey();
                OffsetWrapper wrapper = entry.getValue();

                long brokerOffset = wrapper.getBrokerOffset();
                long consumerOffset = wrapper.getConsumerOffset();
                long diff = brokerOffset - consumerOffset;
                totalDiff += diff;

                System.out.printf("Queue%-2d | %-12d | %-14d | %-12d | %d%n",
                    mq.getQueueId(),
                    brokerOffset, consumerOffset, diff,
                    wrapper.getLastTimestamp() > 0 ?
                        System.currentTimeMillis() - wrapper.getLastTimestamp() : -1);
            }

            System.out.println("-".repeat(90));
            System.out.printf("总积压量: %d 条%n", totalDiff);

            if (totalDiff > 100000) {
                System.out.println("⚠️  警告：积压量超过10万，建议扩容Consumer实例！");
            } else if (totalDiff > 0) {
                System.out.println("✓  积压在正常范围内");
            } else {
                System.out.println("✓  无积压，消费正常");
            }
        } catch (Exception e) {
            System.out.println("ConsumerGroup不存在或查询失败: " + e.getMessage());
            System.out.println("提示：请先运行 lesson-08 的 PushConsumerDemo 创建消费组");
        }
    }
}
