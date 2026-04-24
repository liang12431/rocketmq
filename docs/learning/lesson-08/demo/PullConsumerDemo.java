package demo;

import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.PullResult;
import org.apache.rocketmq.client.consumer.PullStatus;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Pull Consumer Demo (Legacy API - 已废弃，仅供学习对比)
 * DefaultMQPullConsumer在RocketMQ 5.x中已废弃，推荐使用DefaultLitePullConsumer
 * 本Demo演示手动管理Offset的"苦"，从而理解LitePull的价值
 */
@SuppressWarnings("deprecation")
public class PullConsumerDemo {
    private static final String NAME_SERVER = "localhost:9876";
    private static final String TOPIC = "LessonTopic";
    private static final String GROUP = "LessonPullGroup";

    public static void main(String[] args) throws Exception {
        DefaultMQPullConsumer consumer = new DefaultMQPullConsumer(GROUP);
        consumer.setNamesrvAddr(NAME_SERVER);
        consumer.start();

        // 获取Topic的所有Queue
        Set<MessageQueue> mqs = consumer.fetchSubscribeMessageQueues(TOPIC);
        System.out.println("Topic " + TOPIC + " 的Queue列表: " + mqs);

        // 手动维护每个Queue的Offset（这是Pull Consumer的痛点）
        Map<MessageQueue, Long> offsetTable = new HashMap<>();

        for (MessageQueue mq : mqs) {
            // 从该Queue的最小Offset开始
            long offset = consumer.minOffset(mq);
            offsetTable.put(mq, offset);
            System.out.printf("Queue: %s, 起始Offset: %d%n", mq, offset);
        }

        // 手动拉取3轮
        for (int round = 0; round < 3; round++) {
            System.out.println("\n=== 第 " + (round + 1) + " 轮拉取 ===");
            for (MessageQueue mq : mqs) {
                long currentOffset = offsetTable.getOrDefault(mq, 0L);

                // 手动调用pullBlockIfNotFound，需要自己处理各种PullStatus
                PullResult pullResult = consumer.pullBlockIfNotFound(
                    mq,      // 目标Queue
                    "*",     // Tag过滤
                    currentOffset, // 从哪个Offset开始
                    32       // 最多拉取32条
                );

                System.out.printf("Queue=%s Status=%s 消息数=%d nextOffset=%d%n",
                    mq.getQueueId(),
                    pullResult.getPullStatus(),
                    pullResult.getMsgFoundList() != null ? pullResult.getMsgFoundList().size() : 0,
                    pullResult.getNextBeginOffset());

                if (pullResult.getPullStatus() == PullStatus.FOUND) {
                    for (MessageExt msg : pullResult.getMsgFoundList()) {
                        System.out.printf("  消息: body=%s offset=%d%n",
                            new String(msg.getBody()), msg.getQueueOffset());
                    }
                    // 必须手动更新Offset！(这是Pull Consumer的核心负担)
                    offsetTable.put(mq, pullResult.getNextBeginOffset());
                    // 手动持久化Offset到Broker（否则重启后从0开始）
                    consumer.updateConsumeOffset(mq, pullResult.getNextBeginOffset());
                }
            }
            Thread.sleep(1000);
        }

        consumer.shutdown();
        System.out.println("\n[总结] Pull Consumer需要手动管理Offset，代码复杂");
        System.out.println("[建议] 请使用 LitePullConsumerDemo.java 替代");
    }
}
