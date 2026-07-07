package com.suhani.raft;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

public class KVStoreClient {
    public static void main(String[] args) {

        // Step 1: Put via the LEADER (node-3, port 50053)
        ManagedChannel leaderChannel = ManagedChannelBuilder.forAddress("localhost", 50053)
                .usePlaintext()
                .build();
        KVStoreServiceGrpc.KVStoreServiceBlockingStub leaderStub = KVStoreServiceGrpc.newBlockingStub(leaderChannel);

        PutRequest putRequest = PutRequest.newBuilder().setKey("name").setValue("Suhani").build();
        PutResponse putResponse = leaderStub.put(putRequest);
        System.out.println("Put via leader (node-3): success=" + putResponse.getSuccess());
        leaderChannel.shutdown();

        // Step 2: Get via a FOLLOWER (node-1, port 50051)
        ManagedChannel followerChannel = ManagedChannelBuilder.forAddress("localhost", 50051)
                .usePlaintext()
                .build();
        KVStoreServiceGrpc.KVStoreServiceBlockingStub followerStub = KVStoreServiceGrpc.newBlockingStub(followerChannel);

        GetRequest getRequest = GetRequest.newBuilder().setKey("name").build();
        GetResponse getResponse = followerStub.get(getRequest);
        System.out.println("Get via follower (node-1): found=" + getResponse.getFound() + ", value=" + getResponse.getValue());
        followerChannel.shutdown();
    }
}