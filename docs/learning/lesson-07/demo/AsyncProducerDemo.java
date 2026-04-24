package demo;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 第07讲 Demo 2：异步发送（Asynchronous Send）
 *
 * 工作原理：
 *   Producer → Broker: SendMessage (ASYNC)  — 主线程立即返回
 *   Broker  → Producer: 通过 Netty I/O 线程回调 SendCallback
 *
 * 线程模型（关键！）：
 *   发送线程：用户主线程，调用 producer.send(msg, callback) 后立即返回
 *   回调线程：Netty I/O 线程（NettyClientHandler），收到 Broker 响应后
 *             触发 AsyncCallback → 内部调用用户的 SendCallback.onSuccess/onException
 *   ⚠️  因此 SendCallback 中不能做耗时操作，否则会阻塞 Netty I/O 线程影响吞吐！
 *
 * 吞吐量参考：
 *   同步发送单线程: ~500-2000 msg/s（受 RTT 限制，每条消息需等待一个 RTT）
 *   异步发送单线程: ~10万+ msg/s（可 pipeline，多条 in-flight，充分利用网络带宽）
 *
 * 适用场景：
 *   - 高吞吐业务事件（用户行为、曝光、点击）
 *   - 可接受最终一致性，需要结果通知但不需要阻塞主流程
 *
 * 内部调用链：
 *   DefaultMQProducer.send(msg, callback)
 *     → DefaultMQProducerImpl.sendDefaultImpl(msg, ASYNC, callback, timeout)
 *       → sendKernelImpl(msg, mq, ASYNC, callback, timeout)
 *         → MQClientAPIImpl.sendMessage(..., ASYNC, callback, ...)
 *           → NettyRemotingClient.invokeAsync(addr, request, timeout, asyncCallback)
 *             → channel.writeAndFlush(request)  // 非阻塞，立即返回
 *             // 稍后 I/O 线程收到响应：
 *             → asyncCallback.operationComplete()
 *               → 用户 SendCallback.onSuccess / onException
 */
public class AsyncProducerDemo {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String TOPIC = "TopicTest";
    private static final String PRODUCER_GROUP = "lesson07-async-group";
    private static final int MESSAGE_COUNT = 10;

    public static void main(String[] args) throws Exception {
        // ─────────────────────────────────────────────────
        // 1. 创建并配置 Producer
        // ─────────────────────────────────────────────────
        DefaultMQProducer producer = new DefaultMQProducer(PRODUCER_GROUP);
        producer.setNamesrvAddr(NAMESRV_ADDR);

        // 异步发送重试次数（默认 2）
        // 注意：异步重试在回调线程中发生，可能增加回调延迟
        // 为了 Demo 清晰，设置为 0（生产中根据业务决定）
        producer.setRetryTimesWhenSendAsyncFailed(0);

        producer.start();
        System.out.println("✅ Producer 已启动，NameServer: " + NAMESRV_ADDR);
        System.out.println("   发送模式: 异步（ASYNC）");
        System.out.println("   异步重试: " + producer.getRetryTimesWhenSendAsyncFailed() + " 次");
        System.out.println("─".repeat(70));

        // ─────────────────────────────────────────────────
        // 2. 用 CountDownLatch 等待所有回调完成
        //    异步发送的核心挑战：主线程不阻塞，但需要知道"所有消息都处理完了"
        //    生产中通常用：CountDownLatch / Semaphore / CompletableFuture
        // ─────────────────────────────────────────────────
        CountDownLatch latch = new CountDownLatch(MESSAGE_COUNT);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failCount = new AtomicInteger(0);

        long sendAllStart = System.currentTimeMillis();

        try {
            for (int i = 0; i < MESSAGE_COUNT; i++) {
                final int seq = i + 1;

                // ─────────────────────────────────────────────────
                // 3. 构建消息
                // ─────────────────────────────────────────────────
                String content = "【异步消息】第 " + seq + " 条 | 时间戳: " + System.currentTimeMillis();
                Message msg = new Message(
                        TOPIC,
                        "TagAsync",
                        ("ASYNC-KEY-" + System.currentTimeMillis()),
                        content.getBytes(StandardCharsets.UTF_8)
                );

                // ─────────────────────────────────────────────────
                // 4. 异步发送 —— 此处立即返回，不阻塞
                //    SendCallback 在 Netty I/O 线程中回调
                // ─────────────────────────────────────────────────
                long sendStart = System.nanoTime();
                producer.send(msg, new SendCallback() {

                    /**
                     * Broker 成功写入后，Netty I/O 线程调用此方法
                     * 注意：此处打印线程名，可观察到是 "NettyClientWorkerThread" 而非主线程
                     */
                    @Override
                    public void onSuccess(SendResult sendResult) {
                        long callbackLatencyUs = (System.nanoTime() - sendStart) / 1000;
                        successCount.incrementAndGet();

                        System.out.printf("✅ [%2d] 回调成功 | 回调线程: %-30s | 端到端延迟: %,d μs%n",
                                seq, Thread.currentThread().getName(), callbackLatencyUs);
                        System.out.printf("     msgId: %s | queueId: %d | queueOffset: %d%n",
                                sendResult.getMsgId(),
                                sendResult.getMessageQueue().getQueueId(),
                                sendResult.getQueueOffset());

                        latch.countDown();
                    }

                    /**
                     * 发送失败（网络异常、超时、Broker 拒绝）时调用
                     * 重试次数耗尽后才会触发此方法
                     */
                    @Override
                    public void onException(Throwable e) {
                        failCount.incrementAndGet();
                        System.out.printf("❌ [%2d] 发送失败: %s%n", seq, e.getMessage());
                        latch.countDown();
                    }
                });

                // 立即打印，展示"主线程不阻塞"的特性
                long sendLatencyUs = (System.nanoTime() - sendStart) / 1000;
                System.out.printf("🚀 [%2d] 已投递（主线程），投递耗时: %,d μs（不含 Broker ACK）%n",
                        seq, sendLatencyUs);
            }

            long allSentMs = System.currentTimeMillis() - sendAllStart;
            System.out.println("─".repeat(70));
            System.out.printf("⚡ 所有 %d 条消息已投递完毕，耗时: %d ms（注意：Broker 尚未全部确认）%n",
                    MESSAGE_COUNT, allSentMs);
            System.out.println("   等待所有回调...");
            System.out.println("─".repeat(70));

            // ─────────────────────────────────────────────────
            // 5. 等待所有回调完成（最多等 30 秒）
            //    生产中必须处理等待超时的情况
            // ─────────────────────────────────────────────────
            boolean allDone = latch.await(30, TimeUnit.SECONDS);
            if (!allDone) {
                System.out.println("⚠️  等待超时，部分消息回调未完成");
            }

        } finally {
            // ─────────────────────────────────────────────────
            // 6. 关闭 Producer
            //    ⚠️ 异步发送时必须等 latch 完成后再 shutdown！
            //    过早 shutdown 会导致 in-flight 消息的回调丢失
            // ─────────────────────────────────────────────────
            producer.shutdown();

            long totalMs = System.currentTimeMillis() - sendAllStart;
            System.out.println("─".repeat(70));
            System.out.printf("📊 发送统计: 成功 %d | 失败 %d | 共 %d 条%n",
                    successCount.get(), failCount.get(), MESSAGE_COUNT);
            System.out.printf("   全程耗时: %d ms（含等待回调）%n", totalMs);
            System.out.printf("   有效吞吐: %.1f msg/s%n", MESSAGE_COUNT * 1000.0 / totalMs);
            System.out.println();
            System.out.println("💡 观察要点：");
            System.out.println("   1. 主线程投递非常快（微秒级），不受 RTT 影响");
            System.out.println("   2. 回调在 'NettyClientWorkerThread' 线程中执行，非主线程");
            System.out.println("   3. 回调顺序不保证与发送顺序一致");
            System.out.println("✅ Producer 已关闭");
        }
    }
}
