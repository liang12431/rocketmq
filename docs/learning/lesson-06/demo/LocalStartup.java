package demo;

import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.broker.BrokerStartup;
import org.apache.rocketmq.namesrv.NamesrvController;
import org.apache.rocketmq.namesrv.NamesrvStartup;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 本地一键启动 NameServer + Broker（仅用于开发调试）
 *
 * <h2>使用前提</h2>
 * <ol>
 *   <li>在 apache/rocketmq 源码目录下执行：{@code mvn compile -DskipTests}</li>
 *   <li>设置环境变量 {@code ROCKETMQ_HOME} 指向源码根目录，或通过 VM Option 指定：
 *       {@code -Drocketmq.home.dir=/path/to/rocketmq}</li>
 *   <li>直接在 IDEA 中 Run 或 Debug 本类</li>
 * </ol>
 *
 * <h2>推荐 IDEA VM Options</h2>
 * <pre>
 * -Drocketmq.home.dir=/path/to/apache/rocketmq
 * -DROCKETMQ_HOME=/path/to/apache/rocketmq
 * -Xmx1g -Xms512m
 * </pre>
 *
 * <h2>注意</h2>
 * <ul>
 *   <li>这是开发调试用途，生产环境请使用独立进程部署</li>
 *   <li>NameServer 监听端口 9876，Broker 监听端口 10911</li>
 *   <li>进程退出时会自动执行优雅停机</li>
 * </ul>
 */
public class LocalStartup {

    private static final String NAMESRV_ADDR = "localhost:9876";
    private static final int NAMESRV_PORT = 9876;
    private static final int STARTUP_TIMEOUT_SECONDS = 60;

    private static volatile NamesrvController namesrvController;
    private static volatile BrokerController brokerController;

    public static void main(String[] args) throws Exception {
        // 确保 ROCKETMQ_HOME 已设置
        String rocketmqHome = getRocketmqHome();
        System.out.println("========================================");
        System.out.println(" RocketMQ 本地一键启动");
        System.out.println(" ROCKETMQ_HOME = " + rocketmqHome);
        System.out.println("========================================");

        // 创建必要目录
        prepareDirectories(rocketmqHome);

        // 生成 broker.conf（如果不存在）
        prepareBrokerConf(rocketmqHome);

        // 注册 JVM 关闭钩子，确保优雅停机
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n[ShutdownHook] 正在优雅停机...");
            stopBroker();
            stopNamesrv();
            System.out.println("[ShutdownHook] 停机完成");
        }, "rocketmq-shutdown-hook"));

        // Step 1: 启动 NameServer
        startNamesrv(rocketmqHome);

        // Step 2: 等待 NameServer 端口就绪
        System.out.println("[LocalStartup] 等待 NameServer 端口 " + NAMESRV_PORT + " 就绪...");
        boolean namesrvReady = waitForPort("localhost", NAMESRV_PORT, STARTUP_TIMEOUT_SECONDS);
        if (!namesrvReady) {
            throw new RuntimeException("NameServer 启动超时（" + STARTUP_TIMEOUT_SECONDS + "s），请检查配置");
        }
        System.out.println("[LocalStartup] ✅ NameServer 就绪");

        // Step 3: 启动 Broker
        startBroker(rocketmqHome);

        System.out.println("\n========================================");
        System.out.println(" ✅ RocketMQ 启动完成");
        System.out.println(" NameServer: " + NAMESRV_ADDR);
        System.out.println(" Broker    : localhost:10911");
        System.out.println(" 按 Ctrl+C 停止");
        System.out.println("========================================\n");

        // 主线程保持运行，等待中断信号
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            System.out.println("[LocalStartup] 收到中断信号，开始停机...");
        }
    }

    /**
     * 在独立线程中启动 NameServer。
     * NamesrvStartup.main() 内部会调用 NamesrvController.initialize() 和 start()。
     */
    private static void startNamesrv(final String rocketmqHome) throws InterruptedException {
        System.out.println("[LocalStartup] 启动 NameServer...");

        final CountDownLatch startLatch = new CountDownLatch(1);
        final AtomicReference<Throwable> startError = new AtomicReference<>();

        Thread namesrvThread = new Thread(() -> {
            try {
                // NamesrvStartup.main() 会调用:
                //   createNamesrvController(args)
                //   → controller.initialize()     ← 可在此处打断点
                //   → controller.start()          ← 启动 Netty Server 监听 9876
                namesrvController = NamesrvStartup.main0(new String[]{});
                startLatch.countDown();
            } catch (Exception e) {
                startError.set(e);
                startLatch.countDown();
            }
        }, "namesrv-startup-thread");
        namesrvThread.setDaemon(false);
        namesrvThread.start();

        // 等待线程完成初始化（main0 返回 controller 对象后即初始化完成）
        boolean completed = startLatch.await(30, TimeUnit.SECONDS);
        if (!completed) {
            throw new RuntimeException("NameServer 初始化超时");
        }
        if (startError.get() != null) {
            throw new RuntimeException("NameServer 启动失败", startError.get());
        }
        System.out.println("[LocalStartup] NameServer 初始化完成，等待 Netty 端口就绪...");
    }

    /**
     * 在独立线程中启动 Broker。
     * BrokerStartup.main() 内部会调用 BrokerController.initialize() 和 start()，
     * start() 结束后会调用 registerBrokerAll() 向 NameServer 注册。
     */
    private static void startBroker(final String rocketmqHome) {
        System.out.println("[LocalStartup] 启动 Broker...");

        String brokerConf = rocketmqHome + File.separator + "conf" + File.separator + "broker.conf";

        // BrokerStartup.main() 会调用:
        //   createBrokerController(args)
        //   → controller.initialize()          ← 可在此处打断点观察模块初始化
        //   → controller.start()
        //   → registerBrokerAll(true,false,true)  ← 注册到 NameServer
        final String[] brokerArgs = {
                "-n", NAMESRV_ADDR,
                "-c", brokerConf
        };

        Thread brokerThread = new Thread(() -> {
            try {
                brokerController = BrokerStartup.main0(brokerArgs);
            } catch (Exception e) {
                System.err.println("[LocalStartup] Broker 启动失败: " + e.getMessage());
                e.printStackTrace();
            }
        }, "broker-startup-thread");
        brokerThread.setDaemon(false);
        brokerThread.start();
    }

    private static void stopBroker() {
        BrokerController controller = brokerController;
        if (controller != null) {
            try {
                System.out.println("[LocalStartup] 停止 Broker...");
                controller.shutdown();
                System.out.println("[LocalStartup] Broker 已停止");
            } catch (Exception e) {
                System.err.println("[LocalStartup] 停止 Broker 时出错: " + e.getMessage());
            }
        }
    }

    private static void stopNamesrv() {
        NamesrvController controller = namesrvController;
        if (controller != null) {
            try {
                System.out.println("[LocalStartup] 停止 NameServer...");
                controller.shutdown();
                System.out.println("[LocalStartup] NameServer 已停止");
            } catch (Exception e) {
                System.err.println("[LocalStartup] 停止 NameServer 时出错: " + e.getMessage());
            }
        }
    }

    /**
     * 轮询等待指定端口可连接，用于确认 NameServer 完全启动后再启动 Broker。
     */
    private static boolean waitForPort(String host, int port, int timeoutSeconds) {
        long deadline = System.currentTimeMillis() + timeoutSeconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress(host, port), 1000);
                return true;
            } catch (IOException e) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
        }
        return false;
    }

    private static String getRocketmqHome() {
        // 优先使用系统属性（VM option: -Drocketmq.home.dir=...）
        String home = System.getProperty("rocketmq.home.dir");
        if (home != null && !home.isEmpty()) {
            System.setProperty("ROCKETMQ_HOME", home);
            return home;
        }
        // 其次使用环境变量
        home = System.getenv("ROCKETMQ_HOME");
        if (home != null && !home.isEmpty()) {
            System.setProperty("rocketmq.home.dir", home);
            return home;
        }
        // 最后尝试推断（当前目录向上找 pom.xml）
        File dir = new File(System.getProperty("user.dir"));
        while (dir != null) {
            if (new File(dir, "pom.xml").exists() && new File(dir, "namesrv").exists()) {
                String inferred = dir.getAbsolutePath();
                System.setProperty("rocketmq.home.dir", inferred);
                System.setProperty("ROCKETMQ_HOME", inferred);
                System.out.println("[LocalStartup] 自动推断 ROCKETMQ_HOME = " + inferred);
                return inferred;
            }
            dir = dir.getParentFile();
        }
        throw new IllegalStateException(
                "无法确定 ROCKETMQ_HOME，请通过以下方式之一设置：\n" +
                "  1. VM Options: -Drocketmq.home.dir=/path/to/rocketmq\n" +
                "  2. 环境变量: export ROCKETMQ_HOME=/path/to/rocketmq"
        );
    }

    private static void prepareDirectories(String home) {
        String[] dirs = {
                "logs/rocketmqlogs",
                "store/commitlog",
                "store/consumequeue",
                "store/index",
                "conf"
        };
        for (String dir : dirs) {
            File f = new File(home, dir);
            if (!f.exists()) {
                f.mkdirs();
            }
        }
    }

    private static void prepareBrokerConf(String home) throws IOException {
        File confFile = new File(home, "conf/broker.conf");
        if (confFile.exists()) {
            return;
        }
        System.out.println("[LocalStartup] 生成默认 broker.conf...");
        try (FileWriter writer = new FileWriter(confFile)) {
            writer.write("# RocketMQ Broker 本地开发配置（由 LocalStartup 自动生成）\n");
            writer.write("brokerClusterName=DefaultCluster\n");
            writer.write("brokerName=broker-a\n");
            writer.write("brokerId=0\n");
            writer.write("brokerIP1=127.0.0.1\n");
            writer.write("namesrvAddr=" + NAMESRV_ADDR + "\n");
            writer.write("autoCreateTopicEnable=true\n");
            writer.write("autoCreateSubscriptionGroup=true\n");
            writer.write("storePathRootDir=" + home + "/store\n");
            writer.write("storePathCommitLog=" + home + "/store/commitlog\n");
            writer.write("flushDiskType=ASYNC_FLUSH\n");
            writer.write("brokerRole=ASYNC_MASTER\n");
            writer.write("listenPort=10911\n");
            writer.write("aclEnable=false\n");
        }
        System.out.println("[LocalStartup] broker.conf 已生成: " + confFile.getAbsolutePath());
    }
}
