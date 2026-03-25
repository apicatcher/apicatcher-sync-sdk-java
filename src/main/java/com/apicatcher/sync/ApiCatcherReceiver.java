package com.apicatcher.sync;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonSyntaxException;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;


/**
 * ApiCatcher streaming receiver side server (WebSocket Server).
 * Provides out-of-the-box encapsulation, users only need to provide a port and a callback listener to start.
 */
public class ApiCatcherReceiver extends WebSocketServer {

    private final TrafficListener listener;
    private final Gson gson = new Gson();
    
    // Map: WebSocket Connection -> (RequestId -> HarEntryBuilder)
    // Each connection independently maintains its own request lifecycle
    private final Map<WebSocket, Map<String, HarEntryBuilder>> connBuilders = new ConcurrentHashMap<>();

    /**
     * Constructs and initializes the capture receiver.
     * @param port The local port to listen on, usually exposed on the PC side for the App to connect.
     * @param listener Asynchronous callback for the successfully assembled JSON message.
     */
    public ApiCatcherReceiver(int port, TrafficListener listener) {
        super(new InetSocketAddress(port));
        this.listener = listener;
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {
        // Allocate the corresponding data aggregation container when a new connection is established
        connBuilders.put(conn, new ConcurrentHashMap<>());
    }

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        /*
         * [Protocol Boundary Protection Protocol]
         * According to the protocol specification, when a connection is completely disconnected, 
         * isolated/invalid fragment records that are still in the assembly phase and have not received 
         * the req_end event must be actively discarded/cleaned in memory to prevent memory leaks.
         */
        System.out.println("ApiCatcher WebSocket Closed: " + conn.getRemoteSocketAddress() + " - " + reason);
        connBuilders.remove(conn);
    }

    @Override
    public void onMessage(WebSocket conn, String message) {
        try {
            JsonObject msg = gson.fromJson(message, JsonObject.class);
            
            // Validate basic protocol interception
            String type = msg.has("type") ? msg.get("type").getAsString() : "";
            if (!"http".equals(type)) {
                return; 
            }
            
            String requestId = msg.has("requestId") ? msg.get("requestId").getAsString() : null;
            String event = msg.has("event") ? msg.get("event").getAsString() : null;
            JsonObject payload = msg.has("payload") ? msg.getAsJsonObject("payload") : new JsonObject();
            
            if (requestId == null || event == null) return;
            
            Map<String, HarEntryBuilder> builders = connBuilders.get(conn);
            if (builders == null) return;
            
            // Streaming state machine dispatching
            if ("req_start".equals(event)) {
                long timestamp = msg.has("timestamp") ? msg.get("timestamp").getAsLong() : System.currentTimeMillis();
                builders.put(requestId, new HarEntryBuilder(payload, timestamp));
            } else {
                HarEntryBuilder builder = builders.get(requestId);
                if (builder != null) {
                    switch (event) {
                        case "req_body":
                            builder.appendReqBody(payload);
                            break;
                        case "res_start":
                            builder.setResStart(payload);
                            break;
                        case "res_body":
                            builder.appendResBody(payload);
                            break;
                        case "req_end":
                            builder.setReqEnd(payload);
                            // 1. Lifecycle complete, deliver to external listener
                            if (listener != null) {
                                listener.onTrafficReceived(builder.buildHarJson());
                            }
                            // 2. Lifecycle complete, release the internal assembler's memory handle
                            builders.remove(requestId);
                            break;
                    }
                }
            }
            
        } catch (JsonSyntaxException e) {
            e.printStackTrace();
        }
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        if (conn != null) {
            // According to protocol specification boundaries: When an unexpected exception occurs 
            // affecting connection health, reset the relevant state.
            connBuilders.remove(conn);
        }
    }

    @Override
    public void onStart() {
        System.out.println("ApiCatcherReceiver running successfully on port: " + getPort());
    }
}
