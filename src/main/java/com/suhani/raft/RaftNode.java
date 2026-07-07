package com.suhani.raft;

import io.grpc.StatusRuntimeException;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;

public class RaftNode {

    private volatile Role role = Role.FOLLOWER;
    private volatile long currentTerm = 0;
    private volatile String votedFor = null;

    private final List<LogEntry> log = new ArrayList<>();
    private volatile long commitIndex = 0;
    private volatile long lastApplied = 0;

    private final String nodeId;
    private final List<RaftPeer> peers = new ArrayList<>();

    private final Object lock = new Object();
    private final Random random = new Random();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final ExecutorService rpcExecutor = Executors.newFixedThreadPool(4);

    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;

    public RaftNode(String nodeId) {
        this.nodeId = nodeId;
    }

    public void addPeer(RaftPeer peer) {
        peers.add(peer);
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

    public void printStatus() {
        System.out.println("Node " + nodeId + " | Role: " + role + " | Term: " + currentTerm);
    }

    // Call this once after the server has started and peers are added
    public void start() {
        resetElectionTimer();
    }

    private void resetElectionTimer() {
        synchronized (lock) {
            if (electionTimer != null) {
                electionTimer.cancel(false);
            }
            long timeoutMs = 3000 + random.nextInt(3000); // randomized 3-6 seconds
            electionTimer = scheduler.schedule(this::startElection, timeoutMs, TimeUnit.MILLISECONDS);
        }
    }

    private void startElection() {
        synchronized (lock) {
            role = Role.CANDIDATE;
            currentTerm++;
            votedFor = nodeId;
            System.out.println("Node " + nodeId + " starting election for term " + currentTerm);
        }

        resetElectionTimer(); // in case this election doesn't finish in time

        long electionTerm = currentTerm;
        AtomicInteger votesReceived = new AtomicInteger(1); // vote for self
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

                    RequestVoteResponse response = peer.getStub().requestVote(request);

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
                    // Peer unreachable — expected if it's down, just skip
                }
            });
        }
    }

    private void becomeLeader() {
        if (role == Role.LEADER) return;
        role = Role.LEADER;
        System.out.println("Node " + nodeId + " became LEADER for term " + currentTerm);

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
                            .setLeaderCommit(0)
                            .build();
                    AppendEntriesResponse response = peer.getStub().appendEntries(request);
                    synchronized (lock) {
                        if (response.getTerm() > currentTerm) {
                            becomeFollower(response.getTerm());
                        }
                    }
                } catch (StatusRuntimeException e) {
                    // Peer unreachable — expected if it's down
                    //System.out.println("Node " + nodeId + " FAILED to reach peer " + peer.getPeerId() + ": " + e.getMessage());
                }
            });
        }
    }

    private void becomeFollower(long newTerm) {
        role = Role.FOLLOWER;
        currentTerm = newTerm;
        votedFor = null;
        System.out.println("Node " + nodeId + " stepping down to FOLLOWER for term " + currentTerm);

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
            }

            boolean canVote = (votedFor == null || votedFor.equals(request.getCandidateId()));

            if (canVote) {
                votedFor = request.getCandidateId();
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
                if (heartbeatTimer != null) {
                    heartbeatTimer.cancel(false);
                }
            }

            resetElectionTimer();
            for (LogEntry entry: request.getEntriesList()){
                if(entry.getIndex()>log.size()){
                    log.add(entry);
                }
            }
            long newCommitIndex = Math.min(request.getLeaderCommit(), log.size());
            while (commitIndex < newCommitIndex){
                commitIndex++;
                LogEntry entry = log.get((int) commitIndex -1);
                String[] parts =entry.getCommand().split("=",2);
                if (parts.length ==2){
                    stateMachine.put(parts[0], parts[1]);
                }
            }
            return AppendEntriesResponse.newBuilder().setTerm(currentTerm).setSuccess(true).build();
        }
    }

    // Add this field near your other fields
    private final ConcurrentHashMap<String, String> stateMachine = new ConcurrentHashMap<>();

// Add these two methods anywhere in the class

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
                return false; // Phase 5 will redirect instead of just failing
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

        int majorityNeeded = (peers.size() + 1) / 2; // additional acks needed beyond self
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
                    // Peer unreachable — it just won't count toward the latch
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