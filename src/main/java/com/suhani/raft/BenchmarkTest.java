package com.suhani.raft;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import redis.clients.jedis.Jedis;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class BenchmarkTest {

    static KVStoreServiceGrpc.KVStoreServiceBlockingStub raftStub;
    static Jedis jedis;

    // --- RAFT OPERATIONS ---
    static void raftPut(String key, String value) {
        raftStub.put(PutRequest.newBuilder().setKey(key).setValue(value).build());
    }

    static String raftGet(String key) {
        return raftStub.get(GetRequest.newBuilder().setKey(key).build()).getValue();
    }

    // --- BENCHMARK RUNNER ---
    static long[] runBenchmark(String name, Runnable putOp, Runnable getOp, int ops) {
        System.out.println("\nRunning " + name + " benchmark (" + ops + " ops each)...");

        // Warmup
        for (int i = 0; i < 10; i++) putOp.run();

        // PUT benchmark
        long putStart = System.currentTimeMillis();
        for (int i = 0; i < ops; i++) putOp.run();
        long putEnd = System.currentTimeMillis();
        long putMs = putEnd - putStart;
        long putTps = (long) (ops / (putMs / 1000.0));

        // GET benchmark
        long getStart = System.currentTimeMillis();
        for (int i = 0; i < ops; i++) getOp.run();
        long getEnd = System.currentTimeMillis();
        long getMs = getEnd - getStart;
        long getTps = (long) (ops / (getMs / 1000.0));

        System.out.println(name + " PUT: " + putMs + "ms total, " + putTps + " ops/sec");
        System.out.println(name + " GET: " + getMs + "ms total, " + getTps + " ops/sec");

        return new long[]{putMs, putTps, getMs, getTps};
    }

    public static void main(String[] args) throws Exception {
        List<String> log = new ArrayList<>();
        int OPS = 200; // number of operations per benchmark

        // --- Connect to Raft cluster ---
        // Find the leader first (try each node)
        int leaderPort = -1;
        for (int port : new int[]{50051, 50052, 50053}) {
            try {
                ManagedChannel ch = ManagedChannelBuilder
                        .forAddress("localhost", port)
                        .usePlaintext().build();
                KVStoreServiceGrpc.KVStoreServiceBlockingStub stub =
                        KVStoreServiceGrpc.newBlockingStub(ch);
                PutResponse r = stub.put(PutRequest.newBuilder()
                        .setKey("probe").setValue("probe").build());
                if (r.getSuccess()) {
                    raftStub = stub;
                    leaderPort = port;
                    break;
                }
                ch.shutdown();
            } catch (Exception e) {
                // try next port
            }
        }

        if (leaderPort == -1) {
            System.out.println("ERROR: Could not find Raft leader. Are all 3 nodes running?");
            return;
        }
        System.out.println("Connected to Raft leader on port " + leaderPort);

        // --- Connect to Redis ---
        try {
            jedis = new Jedis("localhost", 6379);
            jedis.ping();
            System.out.println("Connected to Redis on port 6379");
        } catch (Exception e) {
            System.out.println("ERROR: Could not connect to Redis. Is redis-server running?");
            return;
        }

        // --- Run benchmarks ---
        long[] raftResults = runBenchmark(
                "Raft KV Store",
                () -> raftPut("bench-key", "bench-value"),
                () -> raftGet("bench-key"),
                OPS
        );

        long[] redisResults = runBenchmark(
                "Redis",
                () -> jedis.set("bench-key", "bench-value"),
                () -> jedis.get("bench-key"),
                OPS
        );

        // --- Print summary ---
        String summary = """
                
                ╔══════════════════════════════════════════════════════════╗
                ║              BENCHMARK RESULTS SUMMARY                  ║
                ╠══════════════════════════════════════════════════════════╣
                ║  Operation    │  Raft KV Store  │  Redis                ║
                ╠══════════════════════════════════════════════════════════╣
                ║  PUT ops/sec  │  %s             │  %s                   ║
                ║  GET ops/sec  │  %s             │  %s                   ║
                ║  PUT latency  │  %sms / %s ops  │  %sms / %s ops        ║
                ║  GET latency  │  %sms / %s ops  │  %sms / %s ops        ║
                ╠══════════════════════════════════════════════════════════╣
                ║  Note: Redis is single-node, no replication overhead.   ║
                ║  Raft guarantees fault tolerance across 3 nodes.        ║
                ╚══════════════════════════════════════════════════════════╝
                """.formatted(
                raftResults[1], redisResults[1],
                raftResults[3], redisResults[3],
                raftResults[0], OPS,
                redisResults[0], OPS,
                raftResults[2], OPS,
                redisResults[2], OPS
        );

        System.out.println(summary);
        log.add(summary);

        // Save to file
        try (BufferedWriter writer = new BufferedWriter(new FileWriter("benchmark-results.txt"))) {
            writer.write("BENCHMARK: Raft KV Store vs Redis");
            writer.newLine();
            writer.write("Operations per test: " + OPS);
            writer.newLine();
            writer.write("Raft PUT: " + raftResults[1] + " ops/sec (" + raftResults[0] + "ms)");
            writer.newLine();
            writer.write("Raft GET: " + raftResults[3] + " ops/sec (" + raftResults[2] + "ms)");
            writer.newLine();
            writer.write("Redis PUT: " + redisResults[1] + " ops/sec (" + redisResults[0] + "ms)");
            writer.newLine();
            writer.write("Redis GET: " + redisResults[3] + " ops/sec (" + redisResults[2] + "ms)");
            writer.newLine();
            writer.write("Note: Raft guarantees fault tolerance across 3 nodes; Redis is single-node.");
        } catch (IOException e) {
            System.err.println("Could not save results: " + e.getMessage());
        }

        System.out.println("Results saved to benchmark-results.txt");
        jedis.close();
    }
}