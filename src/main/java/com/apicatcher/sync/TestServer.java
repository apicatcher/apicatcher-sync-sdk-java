package com.apicatcher.sync;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;

/**
 * An out-of-the-box test server entry program.
 * You can directly right-click to run the main method of this class in your IDE to start a listener.
 * This facilitates subsequent development and debugging of the capture push process from the mobile app to the PC.
 */
public class TestServer {

    public static void main(String[] args) {
        int port = 8080; // Default listening port
        
        // Supports passing custom ports via command line arguments
        if (args.length > 0) {
            try {
                port = Integer.parseInt(args[0]);
            } catch (NumberFormatException e) {
                System.out.println("The port number passed is invalid, the default port 8080 will be used.");
            }
        }

        // Initialize a Gson instance for beautifying output format
        Gson prettyGson = new GsonBuilder().setPrettyPrinting().create();

        // Instantiate the SDK receiver and register a callback listener
        ApiCatcherReceiver receiver = new ApiCatcherReceiver(port, new TrafficListener() {
            @Override
            public void onTrafficReceived(String harJson) {
                try {
                    // Beautify the compact JSON string for easy viewing on the console
                    JsonElement jsonElement = JsonParser.parseString(harJson);
                    String prettyJson = prettyGson.toJson(jsonElement);
                    
                    System.out.println("\n\n✅ ====== Received a complete ApiCatcher capture record ======");
                    System.out.println(prettyJson);
                    System.out.println("==================================================================\n\n");
                } catch (Exception e) {
                    System.out.println("⚠️ Received a record but failed to format the output: \n" + harJson);
                }
            }
        });

        // Start network listening
        receiver.start();
        
        System.out.println("================================================================");
        System.out.println("🚀 ApiCatcher Test Communication Server started successfully!");
        System.out.println("📱 Please configure the remote connection address in the [Real-time Sync] feature of your mobile app:");
        System.out.println("    ➡️ ws://<Your PC's LAN IP>:" + port);
        System.out.println("💡 You can click the 'Test Connectivity' button in the App to check the link.");
        System.out.println("================================================================\n");
    }
}
