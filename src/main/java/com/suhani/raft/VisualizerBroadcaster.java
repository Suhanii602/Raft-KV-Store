package com.suhani.raft;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

public class VisualizerBroadcaster extends WebSocketServer {

    private final Set<WebSocket> clients = Collections.synchronizedSet(new HashSet<>());

    public VisualizerBroadcaster(int port) {
        super(new InetSocketAddress(port));
    }

    private String currentState = null;

    public void setCurrentState(String stateJson) {
        this.currentState = stateJson;
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {
        clients.add(conn);
        // Send current state immediately to newly connected browser
        if (currentState != null) {
            conn.send(currentState);
        }
    }

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        clients.remove(conn);
    }

    @Override
    public void onMessage(WebSocket conn, String message) {
        // Handle kill command from visualizer UI
        if (message.startsWith("kill")) {
            System.out.println("[Visualizer] Kill command received — stopping this node");
            System.exit(0);
        }
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        // Ignore
    }

    @Override
    public void onStart() {
        System.out.println("Visualizer WebSocket started");
    }

    public void broadcast(String eventJson) {
        synchronized (clients) {
            for (WebSocket client : clients) {
                if (client.isOpen()) {
                    client.send(eventJson);
                }
            }
        }
    }
}