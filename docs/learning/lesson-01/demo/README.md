# 第 01 讲 · Demo 运行指南

## 目录结构

```
demo/
  pom.xml
  SyncOrderDemo.java       # 同步串行（反面教材）
  AsyncOrderDemo.java      # MQ 异步解耦（Producer）
  InventoryConsumer.java   # 库存消费者
  PointsConsumer.java      # 积分消费者
  SmsConsumer.java         # 短信消费者
```

> 所有 Java 文件放在 `src/main/java/demo/` 下即可被 Maven 识别；
> 为简化目录，这里直接平铺，使用时请自行挪到 `src/main/java/demo/`。

## 1. 不依赖 Broker 的同步版

```bash
cd docs/learning/lesson-01/demo
mkdir -p src/main/java/demo && cp *.java src/main/java/demo/
mvn -q compile exec:java -Dexec.mainClass=demo.SyncOrderDemo
```

多跑几次，大约 30% 概率会看到短信失败导致整个下单失败 —— 这就是"强耦合"。

## 2. MQ 异步版

先启动 NameServer + Broker（参考讲义正文），然后开三个终端：

```bash
mvn -q exec:java -Dexec.mainClass=demo.InventoryConsumer
mvn -q exec:java -Dexec.mainClass=demo.PointsConsumer
mvn -q exec:java -Dexec.mainClass=demo.SmsConsumer
```

再开一个终端：

```bash
mvn -q exec:java -Dexec.mainClass=demo.AsyncOrderDemo
```

**实验**：
- 关掉 SmsConsumer，再下 10 单 —— 下单接口依然毫秒级成功。
- 重启 SmsConsumer —— 堆积的消息会被自动消费（体会"削峰"）。
