package demo;

/**
 * 第 01 讲 · Demo A：同步串行下单（反面教材）
 *
 * 模拟 "下单 = 扣库存 + 加积分 + 发短信" 三步全部串行。
 * 观察：总耗时 = 三者之和；任一抛错则整单失败。
 */
public class SyncOrderDemo {

    public static void main(String[] args) {
        long start = System.currentTimeMillis();
        String orderId = "ORDER-" + System.currentTimeMillis();

        try {
            deductInventory(orderId);
            addPoints(orderId);
            sendSms(orderId);
            System.out.println("[OK] 下单成功 " + orderId
                    + " 总耗时=" + (System.currentTimeMillis() - start) + "ms");
        } catch (Exception e) {
            System.err.println("[FAIL] 下单失败 " + orderId + " 原因=" + e.getMessage());
        }
    }

    private static void deductInventory(String orderId) throws InterruptedException {
        Thread.sleep(200);
        System.out.println("  -> 扣减库存 " + orderId);
    }

    private static void addPoints(String orderId) throws InterruptedException {
        Thread.sleep(150);
        System.out.println("  -> 增加积分 " + orderId);
    }

    private static void sendSms(String orderId) throws InterruptedException {
        Thread.sleep(300);
        // 模拟短信服务偶尔抖动
        if (Math.random() < 0.3) {
            throw new RuntimeException("短信网关超时");
        }
        System.out.println("  -> 发送短信 " + orderId);
    }
}
