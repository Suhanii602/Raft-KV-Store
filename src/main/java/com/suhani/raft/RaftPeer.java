package com.suhani.raft;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

public class RaftPeer {
    private final String peerId;
    private final ManagedChannel channel;
    private final RaftServiceGrpc.RaftServiceBlockingStub stub;

    public RaftPeer(String peerId, String host, int port) {
        this.peerId = peerId;
        this.channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
        this.stub = RaftServiceGrpc.newBlockingStub(channel);
    }

    public String getPeerId() {
        return peerId;
    }

    public RaftServiceGrpc.RaftServiceBlockingStub getStub() {
        return stub;
    }
}