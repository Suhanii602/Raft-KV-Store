package com.suhani.raft;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

public class KVStoreClient {

    private static KVStoreServiceGrpc.KVStoreServiceBlockingStub stubForAddress(String address) {
        String[] parts = address.split(":");
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress(parts[0], Integer.parseInt(parts[1]))
                .usePlaintext()
                .build();
        return KVStoreServiceGrpc.newBlockingStub(channel);
    }

    public static void main(String[] args) {
        // Intentionally starting with node-1 regardless of who the leader is
        String startAddress = "localhost:50051";
        KVStoreServiceGrpc.KVStoreServiceBlockingStub stub = stubForAddress(startAddress);

        PutRequest putRequest = PutRequest.newBuilder().setKey("city").setValue("Bhopal").build();
        PutResponse putResponse = stub.put(putRequest);

        if (!putResponse.getSuccess() && !putResponse.getRedirectTo().isEmpty()) {
            System.out.println("Redirected to leader at: " + putResponse.getRedirectTo());
            stub = stubForAddress(putResponse.getRedirectTo());
            putResponse = stub.put(putRequest);
        }

        System.out.println("Put success: " + putResponse.getSuccess());

        // Read from node-2 to confirm replication
        KVStoreServiceGrpc.KVStoreServiceBlockingStub followerStub = stubForAddress("localhost:50052");
        GetResponse getResponse = followerStub.get(GetRequest.newBuilder().setKey("city").build());
        System.out.println("Get from node-2: found=" + getResponse.getFound() + ", value=" + getResponse.getValue());
    }
}