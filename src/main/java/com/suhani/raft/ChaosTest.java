package com.suhani.raft;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

public class ChaosTest {

    // Connects to a node and asks its status
    static class NodeProbe {
        private final String nodeId;
        private final String host;
        private final int port;
        private ManagedChannel channel;
        private KVStoreServiceGrpc.KVStoreServiceBlockingStub stub;

        NodeProbe(String nodeId, String host, int port) {
            this.nodeId = nodeId;
            this.host = host;
            this.port = port;
            connect();
        }

        void connect() {
            channel = ManagedChannelBuilder.forAddress(host, port)
                    .usePlaintext()
                    .build();
            stub = KVStoreServiceGrpc.newBlockingStub(channel);
        }

        // Returns true if this node is currently acting as leader
        // (i.e. it accepts a Put without redirecting)
        boolean isLeader() {
            try {
                PutResponse response = stub.put(
                        PutRequest.newBuilder()
                                .setKey("chaos-probe")
                                .setValue("test")
                                .build()
                );
                return response.getSuccess();
            } catch (Exception e) {
                return false;
            }
        }

        // Returns true if this node is reachable at all
        boolean isAlive() {
            try {
                stub.get(GetRequest.newBuilder().setKey("chaos-probe").build());
                return true;
            } catch (Exception e) {
                return false;
            }
        }

        String getNodeId() { return nodeId; }
        int getPort() { return port; }
    }

    public static void main(String[] args) throws Exception {
        List<String> log = new ArrayList<>();
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

        log("=== CHAOS TEST STARTED: " + LocalDateTime.now() + " ===", log);

        // Step 1: Connect probes to all 3 nodes
        NodeProbe node1 = new NodeProbe("node-1", "localhost", 50051);
        NodeProbe node2 = new NodeProbe("node-2", "localhost", 50052);
        NodeProbe node3 = new NodeProbe("node-3", "localhost", 50053);
        NodeProbe[] nodes = {node1, node2, node3};

        // Step 2: Find the current leader
        log("\n[" + LocalDateTime.now().format(fmt) + "] Identifying current leader...", log);
        NodeProbe currentLeader = null;
        for (int attempt = 0; attempt < 20; attempt++) {
            for (NodeProbe node : nodes) {
                if (node.isLeader()) {
                    currentLeader = node;
                    break;
                }
            }
            if (currentLeader != null) break;
            Thread.sleep(1000);
        }

        if (currentLeader == null) {
            log("ERROR: Could not find a leader after 20 seconds. Are all 3 nodes running?", log);
            saveLog(log);
            return;
        }

        log("[" + LocalDateTime.now().format(fmt) + "] Current leader: " + currentLeader.getNodeId()
                + " on port " + currentLeader.getPort(), log);

        // Step 3: Write a value before killing the leader
        log("\n[" + LocalDateTime.now().format(fmt) + "] Writing test value before killing leader...", log);
        KVStoreServiceGrpc.KVStoreServiceBlockingStub leaderStub = KVStoreServiceGrpc.newBlockingStub(
                ManagedChannelBuilder.forAddress("localhost", currentLeader.getPort())
                        .usePlaintext().build()
        );
        PutResponse preKillPut = leaderStub.put(PutRequest.newBuilder()
                .setKey("chaos-key").setValue("before-kill").build());
        log("[" + LocalDateTime.now().format(fmt) + "] Pre-kill write success: " + preKillPut.getSuccess(), log);

        // Step 4: Kill the leader (open a terminal command to kill the process on its port)
        log("\n[" + LocalDateTime.now().format(fmt) + "] KILLING leader " + currentLeader.getNodeId()
                + " on port " + currentLeader.getPort() + "...", log);

        // On Windows, kill the process using the port
        int leaderPort = currentLeader.getPort();
        Process killProcess = Runtime.getRuntime().exec(
                "cmd /c for /f \"tokens=5\" %a in ('netstat -aon ^| findstr :" + leaderPort
                        + " ^| findstr LISTENING') do taskkill /F /PID %a"
        );
        killProcess.waitFor();

        long killTime = System.currentTimeMillis();
        log("[" + LocalDateTime.now().format(fmt) + "] Kill command executed.", log);

        // Step 5: Poll until a NEW leader emerges
        log("\n[" + LocalDateTime.now().format(fmt) + "] Waiting for new leader...", log);
        NodeProbe newLeader = null;
        long electedTime = -1;

        for (int attempt = 0; attempt < 30; attempt++) {
            Thread.sleep(500);
            for (NodeProbe node : nodes) {
                if (node.getPort() == leaderPort) continue; // skip the killed node
                if (node.isLeader()) {
                    newLeader = node;
                    electedTime = System.currentTimeMillis();
                    break;
                }
            }
            if (newLeader != null) break;
        }

        if (newLeader == null) {
            log("ERROR: No new leader elected within 15 seconds.", log);
            saveLog(log);
            return;
        }

        long recoveryMs = electedTime - killTime;
        log("[" + LocalDateTime.now().format(fmt) + "] New leader elected: " + newLeader.getNodeId()
                + " on port " + newLeader.getPort(), log);
        log("[" + LocalDateTime.now().format(fmt) + "] Recovery time: " + recoveryMs + "ms", log);

        // Step 6: Write after failover to confirm cluster still works
        log("\n[" + LocalDateTime.now().format(fmt) + "] Writing to new leader after failover...", log);
        KVStoreServiceGrpc.KVStoreServiceBlockingStub newLeaderStub = KVStoreServiceGrpc.newBlockingStub(
                ManagedChannelBuilder.forAddress("localhost", newLeader.getPort())
                        .usePlaintext().build()
        );
        PutResponse postKillPut = newLeaderStub.put(PutRequest.newBuilder()
                .setKey("chaos-key").setValue("after-kill").build());
        log("[" + LocalDateTime.now().format(fmt) + "] Post-failover write success: " + postKillPut.getSuccess(), log);

        // Step 7: Summary
        log("\n=== CHAOS TEST SUMMARY ===", log);
        log("Leader killed:        " + currentLeader.getNodeId() + " (port " + leaderPort + ")", log);
        log("New leader elected:   " + newLeader.getNodeId() + " (port " + newLeader.getPort() + ")", log);
        log("Recovery time:        " + recoveryMs + "ms", log);
        log("Pre-kill write:       " + (preKillPut.getSuccess() ? "SUCCESS" : "FAILED"), log);
        log("Post-failover write:  " + (postKillPut.getSuccess() ? "SUCCESS" : "FAILED"), log);
        log("Result:               " + (recoveryMs < 10000 ? "PASS" : "SLOW"), log);
        log("=========================", log);

        saveLog(log);
        System.out.println("\nChaos test complete. Results saved to chaos-test-results.txt");
    }

    private static void log(String message, List<String> log) {
        System.out.println(message);
        log.add(message);
    }

    private static void saveLog(List<String> log) {
        try (BufferedWriter writer = new BufferedWriter(new FileWriter("chaos-test-results.txt"))) {
            for (String line : log) {
                writer.write(line);
                writer.newLine();
            }
            System.out.println("Results saved to chaos-test-results.txt");
        } catch (IOException e) {
            System.err.println("Could not save results: " + e.getMessage());
        }
    }
}