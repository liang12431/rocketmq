package demo;

import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;

import java.util.Collection;
import java.util.List;

/**
 * LitePull Consumer Demo
 * DefaultLitePullConsumer: RocketMQ 5.x 推荐的Pull风格Consumer
 * 提供类似Kafka Consumer的poll()接口，同时自动管理Rebalance和Offset
 *
 * 两种使用模式：
 * 1. Subscribe模式: 自动负载均衡，类似Push Consumer
 * 2. Assign模式: 手动指定Queue，精确控制，类似Kafka assign()
 */
public class LitePullConsumerDemo {
    private static final String NAME_SERVER = "localhost:9876";
    private static final String TOPIC = "LessonTopic";

    public static void main(String[] args) throws Exception {
        System.out.println("=== 演示1: Subscribe模式 (自动负载均衡) ===");
        demoSubscribeMode();

        Thread.sleep(2000);

        System.out.println("\n=== 演示2: Assign模式 (手动指定Queue) ===");
        demoAssignMode();
    }

    /**
     * Subscribe模式：指定Topic+Tag，框架自动分配Queue
     * 适合：普通业务消费，类似Push但用户控制poll时机
     */
    static void demoSubscribeMode() throws Exception {
        DefaultLitePullConsumer consumer = new DefaultLitePullConsumer("LitePullSubscribeGroup");
        consumer.setNamesrvAddr(NAME_SERVER);

        // Subscribe模式：订阅Topic和Tag
        consumer.subscribe(TOPIC, "*");

        // 可选：设置poll超时时间（默认5000ms）
        consumer.setPollTimeoutMillis(3000);
        // 可选：每次poll的最大消息数（默认500）
        consumer.setPullBatchSize(32);

        consumer.start();
        System.out.println("LitePull Consumer (Subscribe) 已启动");

        int totalConsumed = 0;
        int emptyRounds = 0;

        while (emptyRounds < 3) {  // 连续3次poll到空则退出
            // poll()是核心API：拉取消息，超时返回空列表
            List<MessageExt> msgs = consumer.poll(3000);

            if (msgs.isEmpty()) {
                emptyRounds++;
                System.out.println("Poll到空消息，空轮次: " + emptyRounds);
                continue;
            }
            emptyRounds = 0;

            for (MessageExt msg : msgs) {
                System.out.printf("[Subscribe] 消费: body=%s queueId=%d offset=%d%n",
                    new String(msg.getBody()),
                    msg.getQueueId(),
                    msg.getQueueOffset());
                totalConsumed++;
            }

            // 关键：autoCommit默认true，poll()返回后自动提交Offset
            // 若需手动控制，设置 consumer.setAutoCommit(false)
            // 然后在合适时机调用 consumer.commitSync()
        }

        System.out.println("Subscribe模式共消费: " + totalConsumed + " 条");
        consumer.shutdown();
    }

    /**
     * Assign模式：手动指定要消费的Queue
     * 适合：精确控制消费分区，流处理，回放历史数据
     */
    static void demoAssignMode() throws Exception {
        DefaultLitePullConsumer consumer = new DefaultLitePullConsumer("LitePullAssignGroup");
        consumer.setNamesrvAddr(NAME_SERVER);
        // Assign模式不调用subscribe()，直接assign
        consumer.start();

        // 获取Topic的Queue列表
        Collection<MessageQueue> mqs = consumer.fetchMessageQueues(TOPIC);
        System.out.println("可用Queue: " + mqs);

        // 手动Assign（只消费第一个Queue）
        MessageQueue targetMq = mqs.iterator().next();
        consumer.assign(List.of(targetMq));

        // 可以精确指定从哪个Offset开始消费（如：从头开始）
        consumer.seekToBegin(targetMq);
        // 也可以：consumer.seek(targetMq, specificOffset);
        // 也可以：consumer.seekToEnd(targetMq);  // 从最新消息开始

        System.out.printf("已Assign Queue: %s，从头开始消费%n", targetMq);

        int consumed = 0;
        int emptyRounds = 0;

        while (emptyRounds < 3) {
            List<MessageExt> msgs = consumer.poll(2000);
            if (msgs.isEmpty()) {
                emptyRounds++;
                continue;
            }
            emptyRounds = 0;
            for (MessageExt msg : msgs) {
                System.out.printf("[Assign] Queue=%d offset=%d body=%s%n",
                    msg.getQueueId(), msg.getQueueOffset(), new String(msg.getBody()));
                consumed++;
            }
        }

        System.out.println("Assign模式共消费: " + consumed + " 条");
        consumer.shutdown();
    }
}
