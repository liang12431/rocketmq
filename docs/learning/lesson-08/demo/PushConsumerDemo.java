package demo;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.*;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Push Consumer Demo
 * 演示DefaultMQPushConsumer的并发消费和顺序消费两种模式
 * 运行前请确保NameServer(9876)和Broker已启动
 */
public class PushConsumerDemo {
    private static final String NAME_SERVER = "localhost:9876";
    private static final String TOPIC = "LessonTopic";
    private static final String GROUP = "LessonConsumerGroup";
    private static final int MSG_COUNT = 10;

    public static void main(String[] args) throws Exception {
        // 先发送一批消息
        sendMessages();

        System.out.println("\n=== 演示1: 并发消费(MessageListenerConcurrently) ===");
        demoConcurrentConsume();

        Thread.sleep(2000);

        System.out.println("\n=== 演示2: 顺序消费(MessageListenerOrderly) ===");
        demoOrderlyConsume();
    }

    static void sendMessages() throws Exception {
        DefaultMQProducer producer = new DefaultMQProducer("LessonProducerGroup");
        producer.setNamesrvAddr(NAME_SERVER);
        producer.start();
        for (int i = 0; i < MSG_COUNT; i++) {
            Message msg = new Message(TOPIC, "TagA",
                ("Hello RocketMQ #" + i).getBytes());
            SendResult result = producer.send(msg);
            System.out.printf("Sent: msgId=%s offset=%d%n",
                result.getMsgId(), result.getQueueOffset());
        }
        producer.shutdown();
    }

    static void demoConcurrentConsume() throws Exception {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(GROUP + "_Concurrent");
        consumer.setNamesrvAddr(NAME_SERVER);
        consumer.subscribe(TOPIC, "*");
        // 从头开始消费
        consumer.setConsumeFromWhere(
            org.apache.rocketmq.common.consumer.ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);

        AtomicInteger counter = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(MSG_COUNT);

        consumer.registerMessageListener(new MessageListenerConcurrently() {
            @Override
            public ConsumeConcurrentlyStatus consumeMessage(
                List<MessageExt> msgs, ConsumeConcurrentlyContext ctx) {
                for (MessageExt msg : msgs) {
                    System.out.printf("[Thread-%s] 消费消息: msgId=%s body=%s queueId=%d offset=%d%n",
                        Thread.currentThread().getName(),
                        msg.getMsgId(),
                        new String(msg.getBody()),
                        msg.getQueueId(),
                        msg.getQueueOffset());
                    counter.incrementAndGet();
                    latch.countDown();
                }
                // 返回CONSUME_SUCCESS告知框架提交位点
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                // 若返回RECONSUME_LATER，框架会延迟重试（默认最多16次）
            }
        });

        consumer.start();
        System.out.println("Push Consumer (Concurrent) 已启动，等待消费...");
        latch.await(30, TimeUnit.SECONDS);
        System.out.println("共消费 " + counter.get() + " 条消息");
        consumer.shutdown();
    }

    static void demoOrderlyConsume() throws Exception {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(GROUP + "_Orderly");
        consumer.setNamesrvAddr(NAME_SERVER);
        consumer.subscribe(TOPIC, "*");
        consumer.setConsumeFromWhere(
            org.apache.rocketmq.common.consumer.ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);

        CountDownLatch latch = new CountDownLatch(MSG_COUNT);

        // 顺序消费：同一个Queue中的消息按顺序消费
        consumer.registerMessageListener(new MessageListenerOrderly() {
            @Override
            public ConsumeOrderlyStatus consumeMessage(
                List<MessageExt> msgs, ConsumeOrderlyContext ctx) {
                // 顺序消费会对Queue加锁，保证同一时刻只有一个线程消费同一个Queue
                ctx.setAutoCommit(true);
                for (MessageExt msg : msgs) {
                    System.out.printf("[顺序消费-Queue%d] body=%s offset=%d%n",
                        msg.getQueueId(),
                        new String(msg.getBody()),
                        msg.getQueueOffset());
                    latch.countDown();
                }
                return ConsumeOrderlyStatus.SUCCESS;
            }
        });

        consumer.start();
        System.out.println("Push Consumer (Orderly) 已启动，等待消费...");
        latch.await(30, TimeUnit.SECONDS);
        consumer.shutdown();
    }
}
