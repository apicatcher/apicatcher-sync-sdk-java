# ApiCatcher PC Receiver SDK (Java)

本 SDK 实现了 ApiCatcher 实时同步能力在 接收端的 Java 语言环境解析层。它基于底层的 WebSocket 协议对外提供监听服务，主要用于自动接收移动端 App 抓取的流式 HTTP 碎片数据，并在内存中无缝重组成业内标准的 **HAR 1.2** 格式回调给使用者。

## 功能特性
- **开箱即用的 WebSocket Server**：基于底层的高性能实现，无需您繁琐地去处理 TCP 和帧控制。
- **自动化生命周期流水线**：自动对接并组装 ApiCatcher 的协议流式生命周期 (`req_start`, `req_body` 到 `req_end`)。
- **合规的安全内存**：在网络不可控意外中断时，按协议要求自动废弃尚未完成的无效句柄，安全防泄漏。

## 环境要求
- JDK 11 或更高版本
- Maven 3.x 或更高版本

## 快速接入向导

### 第一步：自实现监听回调
创建一个实现 `TrafficListener` 的类，用来消费 SDK 在后台组装还原好的完整抓包数据（JSON 格式的长字符串）。

```java
import com.apicatcher.sync.TrafficListener;

public class StandardConsoleListener implements TrafficListener {
    @Override
    public void onTrafficReceived(String harJson) {
        // 注：您在这里收到的 harJson 是一个纯粹的 HAR 1.2 的 <entry> 对象
        // 您可以将其反序列化或直接写入日志、流向后续的 DevOps 工具等
        System.out.println("✅ [新抓包到达] 成功接收到一条完整请求:");
        System.out.println(harJson);
    }
}
```

### 第二步：启动服务并监听端口
利用 `ApiCatcherReceiver` 暴露并绑定本地供手机连接的监听端口，启动服务即可。

```java
import com.apicatcher.sync.ApiCatcherReceiver;

public class App {
    public static void main(String[] args) {
        // App端要配置的远程地址即为：ws://<该电脑局域网IP>:8080
        int port = 8080;
        
        // 实例化 SDK 核心代理，并注入第一步的回调监听
        ApiCatcherReceiver receiver = new ApiCatcherReceiver(port, new StandardConsoleListener());
        
        // 启动服务端开始异步监听
        receiver.start();
        
        System.out.println("ApiCatcher 接收端已启动，正在监听端口 " + port + " ...");
    }
}
```

## 温馨提示
开启前请确保 PC 的防火墙对于绑定端口（如本例的 `8080`）的传入请求已放行，否则在同一 Wi-Fi 局域网下的手机将无法成功建立 WS 连接。
