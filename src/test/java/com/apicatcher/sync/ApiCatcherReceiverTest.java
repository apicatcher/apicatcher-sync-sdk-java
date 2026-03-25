package com.apicatcher.sync;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 ApiCatcherReceiver 对流式碎片 (Streaming JSON Frames) 
 * 接收并准确组装为 HAR 1.2 格式的能力的测试用例。
 */
public class ApiCatcherReceiverTest {

    private static ApiCatcherReceiver server;
    private static final int PORT = 18080;

    // 使用异步 Future 来阻塞等待并提取 Listener 的回调结果
    private static final CompletableFuture<String> harResultFuture = new CompletableFuture<>();

    @BeforeAll
    public static void setup() throws InterruptedException {
        // 1. 初始化并启动接收端服务端
        server = new ApiCatcherReceiver(PORT, harJson -> {
            System.out.println("\n🔥 [服务端] 触发回调，成功拼接出一条完整的 HAR JSON:\n" + harJson + "\n");
            // 将结果丢给测试主线程
            harResultFuture.complete(harJson);
        });
        server.start();
        
        // 稍微等待服务端成功绑定并监听端口
        Thread.sleep(500);
    }

    @AfterAll
    public static void tearDown() throws InterruptedException {
        if (server != null) {
            server.stop();
        }
    }

    @Test
    public void testStreamingProtocolFlow() throws Exception {
        URI serverUri = new URI("ws://localhost:" + PORT);
        CompletableFuture<Boolean> clientConnected = new CompletableFuture<>();

        // 2. 模拟一个正在抓包的 ApiCatcher 手机端 Client
        WebSocketClient mockAppClient = new WebSocketClient(serverUri) {
            @Override
            public void onOpen(ServerHandshake handshakedata) {
                clientConnected.complete(true);
            }

            @Override
            public void onMessage(String message) { }
            @Override
            public void onClose(int code, String reason, boolean remote) { }
            @Override
            public void onError(Exception ex) { }
        };

        mockAppClient.connect();

        // 阻塞等待模拟的手机客户端成功连接上了此电脑
        Boolean isConnected = clientConnected.get(2, TimeUnit.SECONDS);
        assertTrue(isConnected, "模拟客户端应该能成功连接到本地的 Receiver");

        // 准备一个固定的抓包记录 UUID
        String reqId = "test-uuid-550e8400";

        /*
         * 3. 开始按照我们定好的流式规范，发射一连串碎片数据给服务端 
         */
        
        System.out.println("📱 [模拟客户端] 发送 req_start");
        mockAppClient.send("{\"type\":\"http\",\"requestId\":\"" + reqId + "\",\"event\":\"req_start\",\"payload\":{\"url\":\"https://api.test.com/login\",\"method\":\"POST\",\"headers\":[{\"name\":\"User-Agent\",\"value\":\"MobileTest\"}]}}");

        // 模拟 Request Body 因为太大，被 App 切成了分别两次投递
        System.out.println("📱 [模拟客户端] 发送 req_body 第 1 片");
        mockAppClient.send("{\"type\":\"http\",\"requestId\":\"" + reqId + "\",\"event\":\"req_body\",\"payload\":{\"data\":\"SGVsbG8g\",\"isLast\":false}}"); // Base64: "Hello "
        System.out.println("📱 [模拟客户端] 发送 req_body 第 2 片");
        mockAppClient.send("{\"type\":\"http\",\"requestId\":\"" + reqId + "\",\"event\":\"req_body\",\"payload\":{\"data\":\"V29ybGQh\",\"isLast\":true}}"); // Base64: "World!"

        System.out.println("📱 [模拟客户端] 发送 res_start (收到了响应头)");
        mockAppClient.send("{\"type\":\"http\",\"requestId\":\"" + reqId + "\",\"event\":\"res_start\",\"payload\":{\"status\":200,\"headers\":[{\"name\":\"Content-Type\",\"value\":\"application/json\"}]}}");

        System.out.println("📱 [模拟客户端] 发送 res_body");
        mockAppClient.send("{\"type\":\"http\",\"requestId\":\"" + reqId + "\",\"event\":\"res_body\",\"payload\":{\"data\":\"eyAic3VjY2VzcyI6IHRydWUgfQ==\",\"isLast\":true}}"); // Base64: "{ "success": true }"

        System.out.println("📱 [模拟客户端] 发送 req_end (请求生命周期彻底宣告完结)");
        mockAppClient.send("{\"type\":\"http\",\"requestId\":\"" + reqId + "\",\"event\":\"req_end\",\"payload\":{\"timings\":{\"send\":1,\"wait\":10,\"receive\":2}}}");
        
        // 4. 等待服务端的 TrafficListener 给我们抛出最终组装好的大 JSON
        String finalHarOutput = harResultFuture.get(3, TimeUnit.SECONDS);

        // 5. 进行严谨的断言校验
        assertNotNull(finalHarOutput);
        
        // 校验基础的 URL 和状态有没有成功继承
        assertTrue(finalHarOutput.contains("https://api.test.com/login"), "目标 URL 丢失");
        assertTrue(finalHarOutput.contains("\"status\":200"), "请求响应状态丢失");
        
        // 核心校验：碎片化的 Request Body ("Hello " 和 "World!") 有没有被无缝合并成 "SGVsbG8gV29ybGQh"
        assertTrue(finalHarOutput.contains("SGVsbG8gV29ybGQh"), "Request Body 首尾组装校验失败");
        
        // 校验 Response Body 有没有映射到 HAR 的 response.content.text
        assertTrue(finalHarOutput.contains("eyAic3VjY2VzcyI6IHRydWUgfQ=="), "Response Body 组装并映射内容校验失败");

        mockAppClient.close();
        System.out.println("✅ 测试用例执行通关，所有碎片数据防漏并 100% 成功映射合体！");
    }
}
