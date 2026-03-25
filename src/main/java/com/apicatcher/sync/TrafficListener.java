package com.apicatcher.sync;

/**
 * ApiCatcher real-time traffic listener interface.
 */
public interface TrafficListener {
    
    /**
     * Triggered when a complete capture record (assembled by the SDK into HAR-compliant JSON) is received.
     *
     * @param harJson JSON string containing a single HAR 1.2 "entry" object.
     */
    void onTrafficReceived(String harJson);
}
