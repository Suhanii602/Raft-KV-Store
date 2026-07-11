# Raft KV Store

A distributed key-value store built from scratch in Java, implementing the Raft consensus algorithm for fault-tolerant replication across a cluster of nodes.

> "I built a mini-database that keeps working even when servers crash — and proved it with automated chaos tests."

---

## What It Does

- **Leader election** — nodes hold randomized election timers; when a leader dies, surviving nodes automatically elect a new one within seconds
- **Log replication** — writes only succeed once a majority of nodes have stored the entry; reads from any node return the same committed value
- **Client redirection** — clients can connect to any node; followers automatically redirect writes to the current leader
- **Persistence** — critical state (current term, voted-for, log) is written to disk so nodes recover correctly after a restart
- **Live visualizer** — a browser-based simulation showing real-time node roles, term numbers, and RPC arrows flying between nodes, with a kill button per node

---

## Chaos Test Results

Automated chaos tests (see `ChaosTest.java`) prove the system self-heals without manual intervention:

| Run | Leader Killed | New Leader | Recovery Time | Pre-Kill Write | Post-Failover Write |
|-----|--------------|------------|---------------|----------------|---------------------|
| 1   | node-1       | node-3     | **3,607ms**   | ✅ SUCCESS      | ✅ SUCCESS           |
| 2   | node-2       | node-1     | **4,145ms**   | ✅ SUCCESS      | ✅ SUCCESS           |

Additional verified behaviors:
- Cluster correctly **refuses to elect a leader** when only 1 of 3 nodes is alive (no majority)
- Cluster **recovers within one election cycle** once quorum is restored
- Nodes **rejoin correctly** after restart, restoring persisted term and log state

---

## Benchmark: Raft KV Store vs Redis

Tested on a single machine (localhost), 200 operations each:

| Operation | Raft KV Store | Redis (single-node) |
|-----------|--------------|---------------------|
| PUT       | 194 ops/sec  | 16,666 ops/sec      |
| GET       | 766 ops/sec  | 15,384 ops/sec      |
| PUT total | 1,026ms      | 12ms                |
| GET total | 261ms        | 13ms                |

**Why Raft is slower — and why that's the right tradeoff:**
Every Raft `PUT` goes through distributed consensus: the leader appends to its log, sends the entry to all followers over gRPC, waits for a majority acknowledgment, then commits and replies. That's a minimum of 2 network round trips per write. Redis is a single in-memory process with no replication.

Raft pays ~85x throughput cost in exchange for surviving node failures with zero data loss — a tradeoff Redis cannot make. The chaos test results above quantify exactly what that buys.

---

## Architecture

```
Client
  │
  ▼
┌─────────────────────────────────────────────────────────┐
│  Any Node (KVStoreService via gRPC)                     │
│  ┌─────────────────────────────────────────────────┐    │
│  │  If LEADER → append to log → replicate → commit │    │
│  │  If FOLLOWER → redirect client to leader        │    │
│  └─────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────┘
         │                    │
         ▼                    ▼
   ┌──────────┐        ┌──────────┐
   │  Node 2  │◄──────►│  Node 3  │
   │ Follower │        │ Follower │
   └──────────┘        └──────────┘
         │  RaftService (gRPC)  │
         └──────────────────────┘

Each node:
- KVStoreService  → client-facing Put/Get RPCs
- RaftService     → node-to-node RequestVote + AppendEntries RPCs  
- RaftNode        → Raft state machine (role, term, log, timers)
- PersistentState → disk persistence (term, votedFor, log entries)
- VisualizerBroadcaster → WebSocket events to live browser visualizer
```

---

## Tech Stack

- **Java 21** — core implementation
- **gRPC + Protocol Buffers** — node-to-node RPC communication
- **Java-WebSocket** — real-time browser visualizer events
- **HTML/SVG/JavaScript** — live protocol visualizer (no framework)
- **Maven** — build and dependency management

---

## Running Locally

### Prerequisites
- Java 21+
- Maven 3.8+

### Start the cluster (3 nodes)

```bash
# Terminal 1 — Node 1
mvn exec:java -Dexec.mainClass="com.suhani.raft.KVStoreServer" \
  -Dexec.args="node-1 50051 node-2:localhost:50052 node-3:localhost:50053"

# Terminal 2 — Node 2
mvn exec:java -Dexec.mainClass="com.suhani.raft.KVStoreServer" \
  -Dexec.args="node-2 50052 node-1:localhost:50051 node-3:localhost:50053"

# Terminal 3 — Node 3
mvn exec:java -Dexec.mainClass="com.suhani.raft.KVStoreServer" \
  -Dexec.args="node-3 50053 node-1:localhost:50051 node-2:localhost:50052"
```

### Run the client

```bash
mvn exec:java -Dexec.mainClass="com.suhani.raft.KVStoreClient"
```

### Open the live visualizer

Open `visualizer/index.html` with VS Code Live Server (or any HTTP server). Connect to the running cluster and use the ✕ KILL buttons to simulate failures live.

### Run chaos test

```bash
mvn exec:java -Dexec.mainClass="com.suhani.raft.ChaosTest"
```

Results saved to `chaos-test-results.txt`.

### Run benchmark (requires Redis)

```bash
redis-server  # in a separate terminal
mvn exec:java -Dexec.mainClass="com.suhani.raft.BenchmarkTest"
```

Results saved to `benchmark-results.txt`.

---

## Known Limitations

This implementation covers the core Raft mechanics but omits several correctness properties from the full paper. These are documented explicitly rather than hidden:

- **No election restriction on log completeness** — `RequestVote` does not check that the candidate's log is at least as up-to-date as the voter's log (`lastLogIndex`/`lastLogTerm` are hardcoded to 0). A node with a stale log can theoretically win an election.
- **No prevLogIndex/prevLogTerm consistency check** — `AppendEntries` appends entries if `index > log.size()` without verifying the preceding entry matches, so log divergence after a partition is not detected or repaired.
- **No log conflict resolution** — the full Raft paper requires deleting conflicting suffix entries when terms mismatch at a given index; this implementation does not do that.
- **No nextIndex/matchIndex tracking** — failed followers are not retried with progressively earlier log entries; a slow follower is silently left behind.
- **Non-atomic persistence** — `PersistentState` uses plain `FileWriter` without atomic rename or fsync; a crash mid-write can corrupt the state file.

These are the natural next steps toward a production-correct implementation. The existing implementation is sufficient to demonstrate leader election, log replication, client redirection, persistence, chaos testing, and live visualization — all working correctly under normal operation and clean failures.

---

## What I Learned

Building this from the Raft paper (Ongaro & Ousterhout, 2014) rather than using an existing consensus library forced me to understand exactly why each rule exists:

- Why election timeouts must be **randomized** (to break symmetry and prevent infinite split votes)
- Why only the **leader** can serve writes (to prevent stale reads from partitioned followers)
- Why **majority quorum** is the threshold (allows tolerating `(n-1)/2` failures while guaranteeing at most one leader per term)
- What the real cost of **fault tolerance** is in throughput terms (quantified in the benchmark above)

---

## References

- Ongaro, D. & Ousterhout, J. (2014). [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf)
- [The Secret Lives of Data — Raft Visualization](https://thesecretlivesofdata.com/raft/)
- MIT 6.5840 Distributed Systems (formerly 6.824)
