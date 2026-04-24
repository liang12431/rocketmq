package demo;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.common.RemotingHelper;

import java.nio.charset.StandardCharsets;

/**
 * 第07讲 Demo 1：同步发送（Synchronous Send）
 *
 * 工作原理：
 *   Producer → Broker: SendMessage (SYNC)
 *   Broker  → Producer: SendResult (ACK)
 *   调用线程阻塞在 ResponseFuture.waitResponse(timeout) 直到收到 ACK。
 *
 * SendResult 包含的核心字段：
 *   - sendStatus     : SEND_OK / FLUSH_DISK_TIMEOUT / FLUSH_SLAVE_TIMEOUT / SLAVE_NOT_AVAILABLE
 *   - msgId          : 客户端生成的唯一ID（IP + PID + timestamp + counter），用于排查
 *   - offsetMsgId    : Broker 端生成（Broker IP + port + CommitLog offset），全局唯一
 *   - queueOffset    : 消息在 ConsumeQueue 中的逻辑偏移量
 *   - messageQueue   : 消息实际写入的队列（brokerName + topic + queueId）
 *
 * 适用场景：订单创建、支付扣款等需要强确认的核心链路
 * 吞吐量参考：单线程同步，局域网约 500-2000 msg/s（受 RTT 限制）
 *
 * 内部调用链：
 *   DefaultMQProducer.send(msg)
 *     → DefaultMQProducerImpl.sendDefaultImpl(msg, SYNC, null, timeout)
 *       → tryToFindTopicPublishInfo()   // 查路由缓存或请求 NameServer
 *       → selectOneMessageQueue()        // 轮询选队列，可规避故障 Broker
 *       → sendKernelImpl(msg, mq, SYNC, null, timeout)
 *         → MQClientAPIImpl.sendMessage(..., SYNC, null, ...)
 *           → NettyRemotingClient.invokeSync(addr, request, timeoutMs)
 */
public class SyncProducerDemo {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String TOPIC = "TopicTest";
    private static final String PRODUCER_GROUP = "lesson07-sync-group";
    private static final int MESSAGE_COUNT = 10;

    public static void main(String[] args) throws Exception {
        // ─────────────────────────────────────────────────
        // 1. 创建并配置 Producer
        //    producerGroup: 标识一组 Producer 实例（同一业务的多个实例用同一个 group）
        //    内部实现：MQClientInstance 以 clientId(IP@PID) 为 key 缓存单例
        // ─────────────────────────────────────────────────
        DefaultMQProducer producer = new DefaultMQProducer(PRODUCER_GROUP);
        producer.setNamesrvAddr(NAMESRV_ADDR);

        // 同步发送重试次数（默认 2，即最多发送 1+2=3 次）
        // 注意：重试可能导致消息重复，消费端必须实现幂等！
        producer.setRetryTimesWhenSendFailed(2);

        // 发送超时时间（毫秒），默认 3000ms
        producer.setSendMsgTimeout(3000);

        // ─────────────────────────────────────────────────
        // 2. 启动 Producer
        //    start() 内部依次做：
        //    a) 检查 producerGroup 不能是 "DEFAULT_PRODUCER"
        //    b) 启动 MQClientInstance（Netty 客户端、路由定时刷新、心跳）
        //    c) 向所有已知 Broker 发送心跳包
        // ─────────────────────────────────────────────────
        producer.start();
        System.out.println("✅ Producer 已启动，NameServer: " + NAMESRV_ADDR);
        System.out.println("   发送模式: 同步（SYNC）");
        System.out.println("   重试次数: " + producer.getRetryTimesWhenSendFailed());
        System.out.println("─".repeat(70));

        long totalStart = System.currentTimeMillis();
        int successCount = 0;

        try {
            for (int i = 0; i < MESSAGE_COUNT; i++) {
                // ─────────────────────────────────────────────────
                // 3. 构建消息
                //    Message 由 topic + tags + body 组成
                //    body 超过 4KB 时 Producer 会自动 ZLIB 压缩
                //    tags 用于消费端过滤（不走索引，走 ConsumeQueue 中的 tagsCode 比较）
                // ─────────────────────────────────────────────────
                String content = "【同步消息】第 " + (i + 1) + " 条 | 业务订单号: ORDER-2024-" + String.format("%05d", i + 1);
                Message msg = new Message(
                        TOPIC,
                        "TagSync",                                          // tag
                        ("KEY-" + System.currentTimeMillis()),              // keys（业务唯一键，用于 msgId 查询）
                        content.getBytes(StandardCharsets.UTF_8)            // body
                );

                // ─────────────────────────────────────────────────
                // 4. 同步发送 —— 此处阻塞直到 Broker ACK 或超时
                //    底层：NettyRemotingClient.invokeSync() 阻塞在
                //    ResponseFuture.waitResponse(timeoutMillis)
                // ─────────────────────────────────────────────────
                long sendStart = System.nanoTime();
                SendResult sendResult = producer.send(msg);
                long latencyUs = (System.nanoTime() - sendStart) / 1000;

                successCount++;

                // ─────────────────────────────────────────────────
                // 5. 解析并打印 SendResult
                // ─────────────────────────────────────────────────
                printSendResult(i + 1, sendResult, latencyUs);
            }
        } finally {
            // ─────────────────────────────────────────────────
            // 6. 关闭 Producer（必须！否则 Netty 线程不会退出）
            //    shutdown() 会注销心跳、关闭 Netty Channel、停止定时任务
            // ─────────────────────────────────────────────────
            producer.shutdown();
            System.out.println("─".repeat(70));

            long totalMs = System.currentTimeMillis() - totalStart;
            System.out.printf("📊 发送统计: 成功 %d/%d 条%n", successCount, MESSAGE_COUNT);
            System.out.printf("   总耗时: %d ms%n", totalMs);
            System.out.printf("   平均延迟: %.1f ms/条%n", (double) totalMs / MESSAGE_COUNT);
            System.out.printf("   吞吐量: %.1f msg/s（单线程同步受 RTT 限制）%n",
                    MESSAGE_COUNT * 1000.0 / totalMs);
            System.out.println("✅ Producer 已关闭");
        }
    }

    /**
     * 打印 SendResult 的所有核心字段
     */
    private static void printSendResult(int seq, SendResult result, long latencyUs) {
        SendStatus status = result.getSendStatus();
        String statusIcon = (status == SendStatus.SEND_OK) ? "✅" : "⚠️";

        System.out.printf("%s [%2d] 发送成功 | 耗时: %,d μs%n", statusIcon, seq, latencyUs);
        System.out.printf("     sendStatus  : %s%n", result.getSendStatus());
        // msgId: 客户端生成（IP + PID + timestamp + counter），格式如 7F000001...
        System.out.printf("     msgId       : %s  ← 客户端生成，用于查询轨迹%n", result.getMsgId());
        // offsetMsgId: Broker 写入时生成（BrokerIP:Port + CommitLog物理偏移量）
        System.out.printf("     offsetMsgId : %s  ← Broker生成，含CommitLog偏移%n", result.getOffsetMsgId());
        // queueOffset: 该消息是此 ConsumeQueue 的第几条（从0开始）
        System.out.printf("     queueOffset : %d%n", result.getQueueOffset());
        // messageQueue: 实际写入的队列信息
        System.out.printf("     brokerName  : %s | queueId: %d%n",
                result.getMessageQueue().getBrokerName(),
                result.getMessageQueue().getQueueId());
        System.out.println();
    }
}
