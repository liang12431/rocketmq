package demo;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.message.Message;

import java.nio.charset.StandardCharsets;

/**
 * 第07讲 Demo 3：单向发送（Oneway Send）
 *
 * 工作原理：
 *   Producer → Broker: SendMessage (ONEWAY)
 *   Producer 不等任何响应，发完即忘（fire-and-forget）
 *
 * 与同步/异步的核心区别：
 *   同步：阻塞等待 ACK，有 SendResult，有重试
 *   异步：非阻塞，有 SendCallback，有重试
 *   单向：非阻塞，没有 SendResult，没有回调，没有重试
 *
 * 底层实现：
 *   NettyRemotingClient.invokeOneway(addr, request, timeout)
 *   → 设置 request.markOnewayRPC()（Broker 收到后不发响应）
 *   → channel.writeAndFlush(request)
 *   → 完毕，不注册任何 ResponseFuture
 *
 * 适用场景：
 *   ✅ 日志收集（允许少量丢失，吞吐优先）
 *   ✅ 监控埋点、用户行为上报
 *   ✅ 非关键业务通知（促销点击、曝光统计）
 *   ❌ 订单、支付等需要确认的核心链路
 *
 * 吞吐量参考：
 *   同步单线程:  ~500-2,000 msg/s（受 RTT 限制）
 *   异步单线程:  ~100,000+ msg/s（pipeline，多 in-flight）
 *   单向单线程:  ~100,000+ msg/s（更少 CPU 开销，无 ResponseFuture 创建/等待）
 *   单向 vs 异步: 差异不大，单向节省了 ResponseFuture 的创建和回收开销
 */
public class OnewayProducerDemo {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final String TOPIC = "TopicTest";
    private static final String PRODUCER_GROUP = "lesson07-oneway-group";

    // 用 100 条消息来展示高吞吐特性（对比 SyncProducerDemo 的 10 条）
    private static final int MESSAGE_COUNT = 100;

    public static void main(String[] args) throws Exception {
        // ─────────────────────────────────────────────────
        // 1. 创建并配置 Producer
        // ─────────────────────────────────────────────────
        DefaultMQProducer producer = new DefaultMQProducer(PRODUCER_GROUP);
        producer.setNamesrvAddr(NAMESRV_ADDR);

        // 单向发送没有重试配置（本身就是 fire-and-forget）
        producer.start();
        System.out.println("✅ Producer 已启动，NameServer: " + NAMESRV_ADDR);
        System.out.println("   发送模式: 单向（ONEWAY）— fire-and-forget");
        System.out.println("   消息数量: " + MESSAGE_COUNT);
        System.out.println("─".repeat(70));

        long totalStart = System.currentTimeMillis();

        try {
            for (int i = 0; i < MESSAGE_COUNT; i++) {
                // ─────────────────────────────────────────────────
                // 2. 构建消息（模拟日志/埋点场景）
                //    实际日志场景中 body 通常是 JSON 格式的结构化日志
                // ─────────────────────────────────────────────────
                String logEntry = String.format(
                        "{\"seq\":%d,\"event\":\"page_view\",\"userId\":\"u%05d\",\"ts\":%d}",
                        i + 1, i + 1, System.currentTimeMillis()
                );
                Message msg = new Message(
                        TOPIC,
                        "TagOneway",
                        logEntry.getBytes(StandardCharsets.UTF_8)
                );

                // ─────────────────────────────────────────────────
                // 3. 单向发送 —— 无返回值（void）
                //    方法签名：void sendOneway(Message msg)
                //    底层：channel.writeAndFlush() 后立即返回
                //    Broker 收到消息后不发送任何响应
                // ─────────────────────────────────────────────────
                producer.sendOneway(msg);

                // 每 10 条打印一次进度（不打印 SendResult，因为没有！）
                if ((i + 1) % 10 == 0) {
                    System.out.printf("📤 已发送 %3d/%d 条（无 SendResult，Broker 不回 ACK）%n",
                            i + 1, MESSAGE_COUNT);
                }
            }

        } finally {
            // ─────────────────────────────────────────────────
            // 4. 关闭 Producer
            //    注意：单向发送 shutdown 前无需等待回调
            //    但如果发送非常快，部分消息可能还在 Netty 发送缓冲区中
            //    生产中可以加 Thread.sleep(1000) 给网络层一点时间排空
            // ─────────────────────────────────────────────────
            // 稍等片刻，让 Netty 的发送缓冲区排空
            Thread.sleep(200);
            producer.shutdown();

            long totalMs = System.currentTimeMillis() - totalStart;
            System.out.println("─".repeat(70));
            System.out.printf("📊 单向发送统计: 共 %d 条%n", MESSAGE_COUNT);
            System.out.printf("   总耗时: %d ms%n", totalMs);
            System.out.printf("   吞吐量: %.0f msg/s%n", MESSAGE_COUNT * 1000.0 / totalMs);
            System.out.println();
            System.out.println("━".repeat(70));
            System.out.println("📈 三种发送模式吞吐量对比（单线程，局域网参考值）：");
            System.out.println("┌─────────────┬────────────────┬────────────────┬──────────────────────────┐");
            System.out.println("│ 模式        │ 吞吐量         │ 是否有 ACK     │ 适用场景                 │");
            System.out.println("├─────────────┼────────────────┼────────────────┼──────────────────────────┤");
            System.out.println("│ 同步 Sync   │  500-2,000/s   │ ✅ 有 SendResult│ 订单、支付（强确认）     │");
            System.out.println("│ 异步 Async  │ 10万+ msg/s    │ ✅ 有 Callback  │ 高吞吐事件（可接受回调） │");
            System.out.println("│ 单向 Oneway │ 10万+ msg/s    │ ❌ 无任何响应   │ 日志、埋点（允许丢失）   │");
            System.out.println("└─────────────┴────────────────┴────────────────┴──────────────────────────┘");
            System.out.println();
            System.out.println("💡 关键结论：");
            System.out.println("   - 单向 vs 异步 吞吐差距不大，单向省去了 ResponseFuture 的开销");
            System.out.println("   - 同步 vs 异步/单向 差距在 50-200 倍，瓶颈是 RTT（往返时延）");
            System.out.println("   - 异步用 pipeline 消除了 RTT 的串行等待，是提升吞吐的关键");
            System.out.println("✅ Producer 已关闭");
        }
    }
}
