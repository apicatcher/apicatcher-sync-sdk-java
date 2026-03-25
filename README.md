# ApiCatcher PC Receiver SDK (Java)

[中文](./README_zh.md)

This SDK implements the Java parsing layer for the ApiCatcher real-time synchronization feature on the Receiver side. It provides listening services based on the underlying WebSocket protocol, primarily used to automatically receive streaming HTTP fragment data captured by the mobile app, and seamlessly reassembles them in memory into the industry-standard **HAR 1.2** format for callback to the user.

## Features
- **Out-of-the-box WebSocket Server**: Based on a high-performance implementation, no need for you to handle tedious TCP and frame control.
- **Automated Lifecycle Pipeline**: Automatically interfaces and assembles ApiCatcher's protocol streaming lifecycle (`req_start`, `req_body` to `req_end`).
- **Compliant Memory Security**: Automatically discards incomplete invalid handles as required by the protocol when the network is unexpectedly interrupted, ensuring safety and preventing leaks.

## Requirements
- JDK 11 or higher
- Maven 3.x or higher

## Quick Start Guide

### Step 1: Implement Traffic Listener
Create a class that implements `TrafficListener` to consume the complete capture data (JSON formatted long string) assembled by the SDK in the background.

```java
import com.apicatcher.sync.TrafficListener;

public class StandardConsoleListener implements TrafficListener {
    @Override
    public void onTrafficReceived(String harJson) {
        // Note: the harJson you receive here is a pure HAR 1.2 <entry> object.
        // You can deserialize it or write it directly to logs, stream it to subsequent DevOps tools, etc.
        System.out.println("✅ [New Traffic Arrived] Successfully received a complete request:");
        System.out.println(harJson);
    }
}
```

### Step 2: Start Service and Listen on Port
Use `ApiCatcherReceiver` to expose and bind a local listening port for mobile connections, then start the service.

```java
import com.apicatcher.sync.ApiCatcherReceiver;

public class App {
    public static void main(String[] args) {
        // The remote address to be configured on the App side is: ws://<Your PC Local IP>:8080
        int port = 8080;
        
        // Instantiate the SDK core proxy and inject the callback listener from Step 1
        ApiCatcherReceiver receiver = new ApiCatcherReceiver(port, new StandardConsoleListener());
        
        // Start the server to begin asynchronous listening
        receiver.start();
        
        System.out.println("ApiCatcher Receiver started, listening on port " + port + " ...");
    }
}
```

## Tips
Before starting, please ensure that your PC firewall allows incoming requests for the bound port (e.g., `8080` in this example); otherwise, the mobile phone on the same Wi-Fi LAN will not be able to successfully establish a WS connection.
