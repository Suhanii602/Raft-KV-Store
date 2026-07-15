package com.suhani.raft;

import java.io.*;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;

public class PersistentState {

    private final Path filePath;
    private final Path tempPath;

    public PersistentState(String nodeId) {
        this.filePath = Paths.get("raft-state-" + nodeId + ".txt");
        this.tempPath = Paths.get("raft-state-" + nodeId + ".tmp");
    }

    public void save(long currentTerm, String votedFor, List<LogEntry> log) {
        try {
            // Write to temp file first
            try (BufferedWriter writer = Files.newBufferedWriter(tempPath)) {
                writer.write("term=" + currentTerm);
                writer.newLine();
                writer.write("votedFor=" + (votedFor == null ? "" : votedFor));
                writer.newLine();
                writer.write("logSize=" + log.size());
                writer.newLine();
                for (LogEntry entry : log) {
                    writer.write("entry=" + entry.getTerm()
                            + "," + entry.getIndex()
                            + "," + entry.getCommand());
                    writer.newLine();
                }
            }
            // Atomic rename — either old or new file exists, never a half-written one
            Files.move(tempPath, filePath,
                    StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            System.err.println("Failed to save state: " + e.getMessage());
        }
    }

    public long[] loadTermAndVote(String[] votedForHolder) {
        if (!Files.exists(filePath)) return new long[]{0};
        try (BufferedReader reader = Files.newBufferedReader(filePath)) {
            long term = 0;
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("term=")) {
                    term = Long.parseLong(line.substring(5));
                } else if (line.startsWith("votedFor=")) {
                    String val = line.substring(9);
                    votedForHolder[0] = val.isEmpty() ? null : val;
                }
            }
            return new long[]{term};
        } catch (IOException e) {
            System.err.println("Failed to load state: " + e.getMessage());
            return new long[]{0};
        }
    }

    public List<LogEntry> loadLog() {
        List<LogEntry> log = new ArrayList<>();
        if (!Files.exists(filePath)) return log;
        try (BufferedReader reader = Files.newBufferedReader(filePath)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("entry=")) {
                    String[] parts = line.substring(6).split(",", 3);
                    if (parts.length == 3) {
                        log.add(LogEntry.newBuilder()
                                .setTerm(Long.parseLong(parts[0]))
                                .setIndex(Long.parseLong(parts[1]))
                                .setCommand(parts[2])
                                .build());
                    }
                }
            }
        } catch (IOException e) {
            System.err.println("Failed to load log: " + e.getMessage());
        }
        return log;
    }
}