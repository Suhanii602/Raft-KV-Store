package com.suhani.raft;

import io.grpc.StatusRuntimeException;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;

public class RaftNode {

    private VisualizerBroadcaster broadcaster;
    private volatile Role role = Role.FOLLOWER;
    private volatile long currentTerm = 0;
    private volatile String votedFor = null;
    private volatile String currentLeaderId = null;

    private final List<LogEntry> log = new ArrayList<>();
    private volatile long commitIndex = 0;
    private volatile long lastApplied = 0;

    private final PersistentState persistentState;
    private final String nodeId;
    private final List<RaftPeer> peers = new ArrayList<>();
    private final ConcurrentHashMap<String, String> stateMachine = new ConcurrentHashMap<>();

    private final Object lock = new Object();
    private final Random random = new Random();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final ExecutorService rpcExecutor = Executors.newFixedThreadPool(4);

    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;

    public RaftNode(String nodeId) {
        this.nodeId = nodeId;
        this.persistentState = new PersistentState(nodeId);

        // Load persisted state if it exists
        String[] votedForHolder = new String[]{null};
        long[] termHolder = persistentState.loadTermAndVote(votedForHolder);
        this.currentTerm = termHolder[0];
        this.votedFor = votedForHolder[0];
        this.log.addAll(persistentState.loadLog());

        if (currentTerm > 0 || !log.isEmpty()) {
            System.out.println("Node " + nodeId + " restored state: term=" + currentTerm + ", logSize=" + log.size());
        }
    }

    public void addPeer(RaftPeer peer) {
        peers.add(peer);
    }

    public void setBroadcaster(VisualizerBroadcaster broadcaster) {
        this.broadcaster = broadcaster;
    }

    private void emit(String eventJson) {
        if (broadcaster != null) {
            if (eventJson.contains("role_change")) {
                broadcaster.setCurrentState(eventJson);
            }
            broadcaster.broadcast(eventJson);
        }
    }

    public List<RaftPeer> getPeers() {
        return peers;
    }

    public Role getRole() {
        return role;
    }

    public long getCurrentTerm() {
        return currentTerm;
    }

    public String getNodeId() {
        return nodeId;
    }

    public String getCurrentLeaderId() {
        return currentLeaderId;
    }

    public String getLeaderAddress() {
        if (currentLeaderId == null) return null;
        if (currentLeaderId.equals(nodeId)) return null; // I am the leader
        for (RaftPeer peer : peers) {
            if (peer.getPeerId().equals(currentLeaderId)) {
                return peer.getAddress();
            }
        }
        return null;
    }

    public void printStatus() {
        System.out.println("Node " + nodeId + " | Role: " + role + " | Term: " + currentTerm);
    }

    public void start() {
        resetElectionTimer();

        // Broadcast current state every 2 seconds so visualizer always stays in sync
        scheduler.scheduleAtFixedRate(() -> {
            emit("{\"type\":\"role_change\",\"node\":\"" + nodeId
                    + "\",\"role\":\"" + role
                    + "\",\"term\":" + currentTerm + "}");
        }, 0, 2000, TimeUnit.MILLISECONDS);
    }

    private void persist() {
        persistentState.save(currentTerm, votedFor, log);
    }

    private void resetElectionTimer() {
        synchronized (lock) {
            if (electionTimer != null) {
                electionTimer.cancel(false);
            }
            long timeoutMs = 3000 + random.nextInt(3000);
            electionTimer = scheduler.schedule(this::startElection, timeoutMs, TimeUnit.MILLISECONDS);
        }
    }

    private void startElection() {
        synchronized (lock) {
            role = Role.CANDIDATE;
            currentTerm++;
            votedFor = nodeId;
            persist();
            System.out.println("Node " + nodeId + " starting election for term " + currentTerm);
            emit("{\"type\":\"role_change\",\"node\":\"" + nodeId + "\",\"role\":\"CANDIDATE\",\"term\":" + currentTerm + "}");
        }

        resetElectionTimer();

        long electionTerm = currentTerm;
        AtomicInteger votesReceived = new AtomicInteger(1);
        int majority = (peers.size() + 1) / 2 + 1;

        for (RaftPeer peer : peers) {
            rpcExecutor.submit(() -> {
                try {
                    RequestVoteRequest request = RequestVoteRequest.newBuilder()
                            .setTerm(electionTerm)
                            .setCandidateId(nodeId)
                            .setLastLogIndex(0)
                            .setLastLogTerm(0)
                            .build();
                    emit("{\"type\":\"rpc\",\"from\":\"" + nodeId + "\",\"to\":\"" + peer.getPeerId() + "\",\"rpc\":\"vote_request\"}");
                    RequestVoteResponse response = peer.getStub().requestVote(request);
                    emit("{\"type\":\"rpc\",\"from\":\"" + peer.getPeerId() + "\",\"to\":\"" + nodeId + "\",\"rpc\":\"vote_response\",\"granted\":" + response.getVoteGranted() + "}");

                    //RequestVoteResponse response = peer.getStub().requestVote(request);

                    synchronized (lock) {
                        if (response.getTerm() > currentTerm) {
                            becomeFollower(response.getTerm());
                            return;
                        }
                        if (role == Role.CANDIDATE && currentTerm == electionTerm && response.getVoteGranted()) {
                            int votes = votesReceived.incrementAndGet();
                            System.out.println("Node " + nodeId + " received vote from " + peer.getPeerId() + " (total: " + votes + ")");
                            if (votes >= majority) {
                                becomeLeader();
                            }
                        }
                    }
                } catch (StatusRuntimeException e) {
                    // Peer unreachable — skip
                }
            });
        }
    }

    private void becomeLeader() {
        if (role == Role.LEADER) return;
        role = Role.LEADER;
        currentLeaderId = nodeId; // PHASE 5: track self as leader
        System.out.println("Node " + nodeId + " became LEADER for term " + currentTerm);
        emit("{\"type\":\"role_change\",\"node\":\"" + nodeId + "\",\"role\":\"LEADER\",\"term\":" + currentTerm + "}");

        if (electionTimer != null) {
            electionTimer.cancel(false);
        }

        heartbeatTimer = scheduler.scheduleAtFixedRate(this::sendHeartbeats, 0, 1000, TimeUnit.MILLISECONDS);
    }

    private void sendHeartbeats() {
        long term;
        synchronized (lock) {
            if (role != Role.LEADER) return;
            term = currentTerm;
        }

        for (RaftPeer peer : peers) {
            rpcExecutor.submit(() -> {
                try {
                    AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                            .setTerm(term)
                            .setLeaderId(nodeId)
                            .setPrevLogIndex(0)
                            .setPrevLogTerm(0)
                            .setLeaderCommit(commitIndex)
                            .build();
                    AppendEntriesResponse response = peer.getStub().appendEntries(request);
                    synchronized (lock) {
                        if (response.getTerm() > currentTerm) {
                            becomeFollower(response.getTerm());
                        }
                    }
                } catch (StatusRuntimeException e) {
                    // Peer unreachable — skip
                }
            });
        }
    }

    private void becomeFollower(long newTerm) {
        role = Role.FOLLOWER;
        currentTerm = newTerm;
        votedFor = null;
        System.out.println("Node " + nodeId + " stepping down to FOLLOWER for term " + currentTerm);
        emit("{\"type\":\"role_change\",\"node\":\"" + nodeId + "\",\"role\":\"FOLLOWER\",\"term\":" + currentTerm + "}");

        if (heartbeatTimer != null) {
            heartbeatTimer.cancel(false);
        }
        resetElectionTimer();
    }

    public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        synchronized (lock) {
            if (request.getTerm() < currentTerm) {
                return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
            }

            if (request.getTerm() > currentTerm) {
                currentTerm = request.getTerm();
                votedFor = null;
                role = Role.FOLLOWER;
                persist();
            }

            boolean canVote = (votedFor == null || votedFor.equals(request.getCandidateId()));

            if (canVote) {
                votedFor = request.getCandidateId();
                persist();
                votedFor = request.getCandidateId();
                persist();
                emit("{\"type\":\"voted\",\"node\":\"" + nodeId + "\",\"for\":\"" + request.getCandidateId() + "\",\"term\":" + currentTerm + "}");
                System.out.println("Node " + nodeId + " voted for " + request.getCandidateId() + " in term " + currentTerm);
                resetElectionTimer();
                return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(true).build();
            } else {
                return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
            }
        }
    }

    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        synchronized (lock) {
            if (request.getTerm() < currentTerm) {
                return AppendEntriesResponse.newBuilder().setTerm(currentTerm).setSuccess(false).build();
            }

            if (request.getTerm() >= currentTerm) {
                currentTerm = request.getTerm();
                role = Role.FOLLOWER;
                currentLeaderId = request.getLeaderId(); // PHASE 5: track who the leader is
                if (heartbeatTimer != null) {
                    heartbeatTimer.cancel(false);
                }
            }

            resetElectionTimer();

            for (LogEntry entry : request.getEntriesList()) {
                if (entry.getIndex() > log.size()) {
                    log.add(entry);
                    persist();
                }
            }

            long newCommitIndex = Math.min(request.getLeaderCommit(), log.size());
            while (commitIndex < newCommitIndex) {
                commitIndex++;
                LogEntry entry = log.get((int) commitIndex - 1);
                String[] parts = entry.getCommand().split("=", 2);
                if (parts.length == 2) {
                    stateMachine.put(parts[0], parts[1]);
                }
            }

            return AppendEntriesResponse.newBuilder().setTerm(currentTerm).setSuccess(true).build();
        }
    }

    public String get(String key) {
        return stateMachine.get(key);
    }

    public boolean put(String key, String value) {
        long entryIndex;
        long entryTerm;
        long prevIndex;
        long prevTerm;
        long leaderCommitAtTime;

        synchronized (lock) {
            if (role != Role.LEADER) {
                return false;
            }
            entryTerm = currentTerm;
            prevIndex = log.size();
            prevTerm = prevIndex > 0 ? log.get((int) prevIndex - 1).getTerm() : 0;
            entryIndex = log.size() + 1;
            leaderCommitAtTime = commitIndex;

            LogEntry entry = LogEntry.newBuilder()
                    .setTerm(entryTerm)
                    .setIndex(entryIndex)
                    .setCommand(key + "=" + value)
                    .build();
            log.add(entry);
        }

        int majorityNeeded = (peers.size() + 1) / 2;
        CountDownLatch latch = new CountDownLatch(majorityNeeded);
        LogEntry entryToSend = log.get((int) entryIndex - 1);

        for (RaftPeer peer : peers) {
            rpcExecutor.submit(() -> {
                try {
                    AppendEntriesRequest request = AppendEntriesRequest.newBuilder()
                            .setTerm(entryTerm)
                            .setLeaderId(nodeId)
                            .setPrevLogIndex(prevIndex)
                            .setPrevLogTerm(prevTerm)
                            .addEntries(entryToSend)
                            .setLeaderCommit(leaderCommitAtTime)
                            .build();
                    AppendEntriesResponse response = peer.getStub().appendEntries(request);
                    if (response.getSuccess()) {
                        latch.countDown();
                    }
                } catch (StatusRuntimeException e) {
                    // Peer unreachable — skip
                }
            });
        }

        try {
            boolean reachedMajority = latch.await(5, TimeUnit.SECONDS);
            if (reachedMajority) {
                synchronized (lock) {
                    commitIndex = entryIndex;
                }
                stateMachine.put(key, value);
                sendHeartbeats();
                return true;
            } else {
                return false;
            }
        } catch (InterruptedException e) {
            return false;
        }
    }
}