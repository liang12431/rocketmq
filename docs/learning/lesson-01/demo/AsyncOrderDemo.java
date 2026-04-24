package demo;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;

import java.nio.charset.StandardCharsets;

/**
 * 第 01 讲 · Demo B：用 RocketMQ 异步解耦下单
 *
 * 下单接口只负责：1) 本地落单；2) 发一条 OrderCreated 消息；立刻返回。
 * 库存/积分/短信 三个消费者独立订阅，互不影响。
 */
public class AsyncOrderDemo {

    public static final String TOPIC = "OrderCreatedTopic";
    public static final String NAMESRV = "localhost:9876";

    public static void main(String[] args) throws Exception {
        DefaultMQProducer producer = new DefaultMQProducer("OrderProducerGroup");
        producer.setNamesrvAddr(NAMESRV);
        producer.start();

        try {
            long start = System.currentTimeMillis();
            String orderId = "ORDER-" + System.currentTimeMillis();

            // 1. 这里代表"本地事务"已落库
            // localTx(orderId);

            // 2. 发消息 —— 下游全靠它
            Message msg = new Message(
                    TOPIC,
                    "create",
                    orderId,
                    ("{\"orderId\":\"" + orderId + "\",\"amount\":99.9}").getBytes(StandardCharsets.UTF_8)
            );
            SendResult sr = producer.send(msg);

            System.out.println("[OK] 下单成功 " + orderId
                    + " msgId=" + sr.getMsgId()
                    + " 耗时=" + (System.currentTimeMillis() - start) + "ms");
        } finally {
            producer.shutdown();
        }
    }
}
