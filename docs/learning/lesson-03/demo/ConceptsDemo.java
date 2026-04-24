import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 第 03 讲 Demo：核心概念实战演示
 *
 * 本 Demo 依次演示：
 *   ① Topic / Queue / Tag 的关系：发送多 Tag 消息，观察消息分散到不同 Queue
 *   ② Consumer Group 隔离：两个不同 Group 用不同 Tag 订阅，验证 Offset 独立
 *   ③ Tag 两级过滤：Broker HashCode 粗筛 + Client 字符串精筛
 *   ④ Offset 查询：通过 AdminExt 查询两个 Group 的消费进度
 *   ⑤ 消费失败重试：返回 RECONSUME_LATER，观察 reconsumeTimes 递增
 *
 * 运行方式：
 *   mvn compile exec:java -Dexec.args="localhost:9876"
 *
 * 核心源码坐标：
 *   Tag存储：store/.../ConsumeQueue.java（每条20字节，含TagHashCode）
 *   Tag过滤：broker/.../filter/ExpressionMessageFilter.java
 *   Offset存储：broker/.../offset/ConsumerOffsetManager.java
 *   Queue分配：client/.../consumer/RebalanceImpl.java
 */
public class ConceptsDemo {

    /** 演示用 Topic，请提前创建：mqadmin createTopic -t order-events -c DefaultCluster -r 4 -w 4 */
    private static final String TOPIC = "order-events";

    /** Consumer Group A：订阅所有 Tag */
    private static final String GROUP_ALL = "order-group";

    /** Consumer Group B：只订阅 PAY Tag */
    private static final String GROUP_PAY = "pay-group";

    public static void main(String[] args) throws Exception {
        String namesrvAddr = args.length > 0 ? args[0] : "localhost:9876";
        boolean sendOnly = args.length > 1 && "send-only".equals(args[1]);

        System.out.println("╔══════════════════════════════════════════════════════════════╗");
        System.out.println("║    第 03 讲 Demo：Topic / Queue / Tag / Group / Offset         ║");
        System.out.println("╚══════════════════════════════════════════════════════════════╝");
        System.out.println();
        System.out.println("[配置] NameServer: " + namesrvAddr + "  Topic: " + TOPIC);
        System.out.println();

        // ═══ Phase 1：发送消息，展示 Topic/Queue/Tag ═══
        List<SendResult> sendResults = phase1_sendMessages(namesrvAddr);

        if (sendOnly) {
            System.out.println("[send-only 模式] 仅演示发送，跳过消费阶段。");
            return;
        }

        // ═══ Phase 2：两个 Consumer Group 分别消费，展示 Tag 过滤和 Group 隔离 ═══
        phase2_consumeWithTwoGroups(namesrvAddr);

        // ═══ Phase 3：查询 Offset，验证两个 Group 独立 ═══
        phase3_queryOffsets(namesrvAddr);

        // ═══ Phase 4：模拟消费失败重试 ═══
        phase4_retryDemo(namesrvAddr);

        System.out.println();
        System.out.println("╔══════════════════════════════════════════════════════════════╗");
        System.out.println("║                      Demo 演示完成！                          ║");
        System.out.println("╚══════════════════════════════════════════════════════════════╝");
    }

    /**
     * Phase 1：发送三条不同 Tag 的消息，观察它们分散到不同 Queue
     *
     * 关键点：
     *   - msgId 格式：{BrokerIP}{BrokerPort}{CommitLogOffset}（唯一定位消息）
     *   - queueOffset：消息在该 Queue 中的 ConsumeQueue 序号（从0开始）
     *   - 不同消息的 queueId 通常不同（轮询选队列）
     */
    private static List<SendResult> phase1_sendMessages(String namesrvAddr) throws Exception {
        System.out.println("═══════════════════════════════════════════════════════════════");
        System.out.println("  Phase 1：发送消息（展示 Topic / Queue / Tag 的关系）");
        System.out.println("═══════════════════════════════════════════════════════════════");
        System.out.println();

        DefaultMQProducer producer = new DefaultMQProducer("demo-producer-group");
        producer.setNamesrvAddr(namesrvAddr);
        producer.start();

        List<SendResult> results = new ArrayList<>();

        // 定义三种业务 Tag（订单生命周期的三个状态）
        String[][] messages = {
            {"CREATE", "ORDER-001", "{\"orderId\":\"ORDER-001\",\"amount\":199.00,\"event\":\"创建订单\"}"},
            {"PAY",    "ORDER-002", "{\"orderId\":\"ORDER-002\",\"amount\":299.00,\"event\":\"支付成功\"}"},
            {"CANCEL", "ORDER-003", "{\"orderId\":\"ORDER-003\",\"amount\":99.00, \"event\":\"取消订单\"}"},
        };

        System.out.printf("  %-10s %-12s %-10s %-10s %-40s%n",
                "Tag", "Key(业务ID)", "QueueId", "QueueOffset", "MsgId(截断)");
        System.out.println("  " + "─".repeat(80));

        for (String[] data : messages) {
            String tag = data[0];
            String key = data[1];
            String body = data[2];

            Message msg = new Message(TOPIC, tag, key, body.getBytes(StandardCharsets.UTF_8));

            SendResult result = producer.send(msg);
            results.add(result);

            String shortMsgId = result.getMsgId().length() > 20
                    ? result.getMsgId().substring(0, 20) + "..."
                    : result.getMsgId();

            System.out.printf("  %-10s %-12s %-10d %-10d %-40s%n",
                    tag, key, result.getMessageQueue().getQueueId(),
                    result.getQueueOffset(), shortMsgId);

            if (result.getSendStatus() != SendStatus.SEND_OK) {
                System.out.println("  [警告] 发送状态: " + result.getSendStatus());
            }
        }

        System.out.println();
        System.out.println("  [观察要点] 三条消息的 QueueId 通常不同 → Producer 轮询选队列");
        System.out.println("             这就是 Queue 作为'并发单位'的体现：不同 Queue 可被不同 Consumer 并行消费");
        System.out.println("  [架构提示] Tag 存储在 ConsumeQueue 的第3个字段（TagHashCode），用于 Broker 侧快速过滤");
        System.out.println("             源码：store/ConsumeQueue.java 每条记录 = [CommitLogOffset(8B)][Size(4B)][TagHashCode(8B)]");

        producer.shutdown();
        return results;
    }

    /**
     * Phase 2：两个 Consumer Group 用不同 Tag 订阅，验证：
     *   - order-group（tag=*）：收到所有3条消息
     *   - pay-group（tag=PAY）：只收到1条 PAY 消息
     *
     * 关键点：
     *   - 两个 Group 的 Offset 完全独立（同一 Queue 对两个 Group 各有一个游标）
     *   - Tag 过滤是两级漏斗：Broker HashCode + Client 字符串
     */
    private static void phase2_consumeWithTwoGroups(String namesrvAddr) throws Exception {
        System.out.println();
        System.out.println("═══════════════════════════════════════════════════════════════");
        System.out.println("  Phase 2：两个 Consumer Group 消费（验证 Tag 过滤 + Group 隔离）");
        System.out.println("═══════════════════════════════════════════════════════════════");
        System.out.println();

        // 用 CountDownLatch 等待两个 Group 都消费完
        // order-group 期望收到3条，pay-group 期望收到1条
        CountDownLatch latchAll = new CountDownLatch(3);
        CountDownLatch latchPay = new CountDownLatch(1);

        AtomicInteger orderGroupCount = new AtomicInteger(0);
        AtomicInteger payGroupCount = new AtomicInteger(0);

        // --- Consumer Group A：订阅所有 Tag ---
        DefaultMQPushConsumer consumerAll = createConsumer(namesrvAddr, GROUP_ALL, TOPIC, "*");
        consumerAll.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                int count = orderGroupCount.incrementAndGet();
                System.out.printf("  [%s] 收到消息 #%d: tag=%-8s key=%-12s queueId=%d offset=%d reconsumeTimes=%d%n",
                        GROUP_ALL, count,
                        msg.getTags(), msg.getKeys(),
                        msg.getQueueId(), msg.getQueueOffset(),
                        msg.getReconsumeTimes());
                latchAll.countDown();
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumerAll.start();

        // --- Consumer Group B：只订阅 PAY Tag ---
        DefaultMQPushConsumer consumerPay = createConsumer(namesrvAddr, GROUP_PAY, TOPIC, "PAY");
        consumerPay.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                int count = payGroupCount.incrementAndGet();
                System.out.printf("  [%s] 收到消息 #%d:  tag=%-8s key=%-12s queueId=%d offset=%d%n",
                        GROUP_PAY, count,
                        msg.getTags(), msg.getKeys(),
                        msg.getQueueId(), msg.getQueueOffset());
                latchPay.countDown();
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumerPay.start();

        // 等待消费（最多30秒）
        System.out.println("  [等待消费结果，最多30秒...]");
        System.out.println();

        boolean allDone = latchAll.await(30, TimeUnit.SECONDS);
        boolean payDone = latchPay.await(5, TimeUnit.SECONDS);

        System.out.println();
        System.out.println("  ─────────────────── 消费结果统计 ───────────────────");
        System.out.printf("  %-20s 收到 %d 条消息（预期 3，订阅 tag=*）%s%n",
                GROUP_ALL + ":", orderGroupCount.get(), allDone ? "✓" : "⚠ 超时");
        System.out.printf("  %-20s 收到 %d 条消息（预期 1，订阅 tag=PAY）%s%n",
                GROUP_PAY + ":", payGroupCount.get(), payDone ? "✓" : "⚠ 超时");
        System.out.println();
        System.out.println("  [观察要点]");
        System.out.println("    pay-group 只收到 PAY 消息，但其 Offset 也在推进 → Tag 过滤不是'不读'，是'读了再丢'");
        System.out.println("    两个 Group 收到的消息数量不同，但各自 Offset 独立 → 下一步 Phase 3 验证");
        System.out.println("  [架构提示]");
        System.out.println("    Broker侧过滤（ExpressionMessageFilter）：用 TagHashCode 快速匹配，避免读 CommitLog");
        System.out.println("    Client侧过滤（PullAPIWrapper）：字符串精确匹配，消除哈希碰撞");

        // 等待一下 Offset 提交
        Thread.sleep(3000);

        consumerAll.shutdown();
        consumerPay.shutdown();
    }

    /**
     * Phase 3：通过 AdminExt 查询两个 Group 的消费进度
     * 验证不同 Group 的 Offset 完全独立
     *
     * 关键点：
     *   - Offset 存储在 Broker 端：consumerOffset.json
     *   - 格式：{ "order-events@order-group": {"0": 10, "1": 8, "2": 9, "3": 7} }
     *   - 不同 Group 对同一 Queue 各有独立计数
     */
    private static void phase3_queryOffsets(String namesrvAddr) throws Exception {
        System.out.println();
        System.out.println("═══════════════════════════════════════════════════════════════");
        System.out.println("  Phase 3：查询 Offset（验证不同 Group 的消费进度独立）");
        System.out.println("═══════════════════════════════════════════════════════════════");
        System.out.println();

        DefaultMQAdminExt adminExt = new DefaultMQAdminExt();
        adminExt.setNamesrvAddr(namesrvAddr);
        adminExt.start();

        try {
            System.out.printf("  %-30s %-10s %-15s %-15s%n",
                    "Queue", "QueueId", GROUP_ALL, GROUP_PAY);
            System.out.println("  " + "─".repeat(75));

            // 获取 Topic 下的所有 Queue
            Set<MessageQueue> queues = adminExt.fetchSubscribeMessageQueues(TOPIC);
            for (MessageQueue mq : queues) {
                long offsetAll = queryOffset(adminExt, GROUP_ALL, mq);
                long offsetPay = queryOffset(adminExt, GROUP_PAY, mq);

                System.out.printf("  %-30s %-10d %-15s %-15s%n",
                        mq.getBrokerName(),
                        mq.getQueueId(),
                        formatOffset(offsetAll),
                        formatOffset(offsetPay));
            }

            System.out.println();
            System.out.println("  [观察要点]");
            System.out.println("    同一个 Queue，两个 Group 的 Offset 数字各自独立");
            System.out.println("    这就是'不同业务共用同一 Topic'的基础：Offset 不共享");
            System.out.println("  [架构提示]");
            System.out.println("    Offset 持久化到 Broker：broker/offset/ConsumerOffsetManager.java");
            System.out.println("    Key格式：\"order-events@order-group\" → {\"0\":100, \"1\":88, ...}");

        } catch (Exception e) {
            System.out.println("  [警告] Offset 查询失败（可能消费尚未提交）: " + e.getMessage());
            System.out.println("  [提示] Offset 每5秒自动提交一次（persistConsumerOffsetInterval=5000ms）");
        } finally {
            adminExt.shutdown();
        }
    }

    /**
     * Phase 4：模拟消费失败，演示重试机制
     * 第一次消费返回 RECONSUME_LATER，第二次成功
     *
     * 关键点：
     *   - 失败消息发到 %RETRY%{GroupName} Topic
     *   - reconsumeTimes 字段记录重试次数（从0开始）
     *   - 延时重试：10s → 30s → 1min → ...（18个等级）
     *   - 超过16次 → %DLQ%{GroupName}（死信）
     */
    private static void phase4_retryDemo(String namesrvAddr) throws Exception {
        System.out.println();
        System.out.println("═══════════════════════════════════════════════════════════════");
        System.out.println("  Phase 4：消费失败重试演示（RECONSUME_LATER → 延时重投）");
        System.out.println("═══════════════════════════════════════════════════════════════");
        System.out.println();

        String retryGroup = "retry-demo-group";
        CountDownLatch latch = new CountDownLatch(2); // 第1次失败 + 第2次成功 = 2次回调
        AtomicInteger consumeCount = new AtomicInteger(0);

        DefaultMQProducer producer = new DefaultMQProducer("retry-demo-producer");
        producer.setNamesrvAddr(namesrvAddr);
        producer.start();

        // 发送一条专门用于重试演示的消息
        Message retryMsg = new Message(TOPIC, "CANCEL", "RETRY-DEMO-001",
                "{\"orderId\":\"RETRY-DEMO-001\",\"event\":\"重试演示\"}".getBytes(StandardCharsets.UTF_8));
        SendResult retryResult = producer.send(retryMsg);
        System.out.println("  [发送] 重试演示消息: queueId=" + retryResult.getMessageQueue().getQueueId()
                + " offset=" + retryResult.getQueueOffset());
        System.out.println();
        producer.shutdown();

        // 创建专门的 Consumer 来演示重试
        DefaultMQPushConsumer consumer = createConsumer(namesrvAddr, retryGroup, TOPIC, "CANCEL");
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                // 只演示 RETRY-DEMO-001 这条消息的重试
                if (!"RETRY-DEMO-001".equals(msg.getKeys())) {
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                }

                int count = consumeCount.incrementAndGet();
                int reconsumeTimes = msg.getReconsumeTimes();

                if (reconsumeTimes == 0) {
                    // 第一次：模拟失败
                    System.out.printf("  [Consumer] 第%d次消费 key=%s reconsumeTimes=%d → 模拟业务失败，返回 RECONSUME_LATER%n",
                            count, msg.getKeys(), reconsumeTimes);
                    System.out.println("             → 消息将发到 %RETRY%" + retryGroup + " Topic，延时10秒后重投");
                    latch.countDown();
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                } else {
                    // 第二次（重试）：成功
                    System.out.printf("  [Consumer] 第%d次消费 key=%s reconsumeTimes=%d → 重试成功，返回 CONSUME_SUCCESS%n",
                            count, msg.getKeys(), reconsumeTimes);
                    System.out.println("             → 消息消费完成，Offset 提交");
                    latch.countDown();
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();

        System.out.println("  [等待重试演示，最多60秒（包含10秒延时重试等待）...]");
        boolean done = latch.await(60, TimeUnit.SECONDS);

        System.out.println();
        System.out.println("  [重试结果] " + (done ? "完成 ✓" : "超时（延时重试可能超出等待时间）"));
        System.out.println();
        System.out.println("  [观察要点]");
        System.out.println("    第1次：reconsumeTimes=0，返回 RECONSUME_LATER");
        System.out.println("    第2次：reconsumeTimes=1，消息从 %RETRY%retry-demo-group 重投回来");
        System.out.println("    延时时间：第1次重试=10秒，第2次=30秒，第3次=1分钟，...，第16次=2小时");
        System.out.println("  [架构提示]");
        System.out.println("    重试 Topic：%RETRY%" + retryGroup + "（每个 Group 独立）");
        System.out.println("    死信 Topic：%DLQ%" + retryGroup + "（超过16次重试后）");
        System.out.println("    幂等要求：相同消息被消费多次，业务结果必须相同（用 key 做去重）");

        consumer.shutdown();
    }

    /**
     * 创建 Consumer 实例的公共方法
     * 配置：从最新 Offset 开始消费（避免消费历史大量消息）
     */
    private static DefaultMQPushConsumer createConsumer(
            String namesrvAddr, String group, String topic, String tag)
            throws MQClientException {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(group);
        consumer.setNamesrvAddr(namesrvAddr);
        // 从最新位点开始消费（Demo 场景，避免消费旧消息干扰）
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET);
        // 订阅 Topic 和 Tag（tag="*" 表示订阅所有）
        consumer.subscribe(topic, tag);
        // 消费线程数（生产建议根据业务并发量调整）
        consumer.setConsumeThreadMin(2);
        consumer.setConsumeThreadMax(4);
        return consumer;
    }

    /** 查询指定 Group 在某个 Queue 的消费 Offset */
    private static long queryOffset(DefaultMQAdminExt adminExt, String group, MessageQueue mq) {
        try {
            return adminExt.queryConsumerOffset(mq.getBrokerName(), group, mq.getTopic(), mq.getQueueId());
        } catch (Exception e) {
            return -1; // -1 表示该 Group 尚未提交过 Offset（未消费过该 Queue）
        }
    }

    /** 格式化 Offset 显示 */
    private static String formatOffset(long offset) {
        if (offset < 0) return "(未消费)";
        return String.valueOf(offset);
    }
}
