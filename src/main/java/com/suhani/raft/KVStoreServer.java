package com.suhani.raft;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import java.io.IOException;

public class KVStoreServer {

    static class KVStoreServiceImpl extends KVStoreServiceGrpc.KVStoreServiceImplBase {

        private final RaftNode node;

        public KVStoreServiceImpl(RaftNode node) {
            this.node = node;
        }

        @Override
        public void put(PutRequest request, StreamObserver<PutResponse> responseObserver) {
            boolean success = node.put(request.getKey(), request.getValue());
            PutResponse.Builder builder = PutResponse.newBuilder().setSuccess(success);
            if (!success) {
                String leaderAddress = node.getLeaderAddress();
                if (leaderAddress != null) {
                    builder.setRedirectTo(leaderAddress);
                }
            }
            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        }

        @Override
        public void get(GetRequest request, StreamObserver<GetResponse> responseObserver) {
            String value = node.get(request.getKey());
            GetResponse response;
            if (value != null) {
                response = GetResponse.newBuilder().setValue(value).setFound(true).build();
            } else {
                response = GetResponse.newBuilder().setFound(false).build();
            }
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        String myId = args[0];
        int myPort = Integer.parseInt(args[1]);

        RaftNode node = new RaftNode(myId);

        // Start visualizer BEFORE adding peers and starting elections
        int wsPort = myPort + 1000;
        VisualizerBroadcaster broadcaster = new VisualizerBroadcaster(wsPort);
        broadcaster.start();
        node.setBroadcaster(broadcaster);
        System.out.println("Visualizer WebSocket on port " + wsPort);

        for (int i = 2; i < args.length; i++) {
            String[] parts = args[i].split(":");
            String peerId = parts[0];
            String peerHost = parts[1];
            int peerPort = Integer.parseInt(parts[2]);
            node.addPeer(new RaftPeer(peerId, peerHost, peerPort));
        }

        Server server = ServerBuilder.forPort(myPort)
                .addService(new KVStoreServiceImpl(node))
                .addService(new RaftServiceImpl(node))
                .build();

        server.start();
        node.start(); // elections start AFTER broadcaster is set
        System.out.println("Node " + myId + " started on port " + myPort + " with " + node.getPeers().size() + " peers");
        server.awaitTermination();
    }
}