package com.suhani.raft;

import java.io.*;
import java.util.ArrayList;
import java.util.List;

public class PersistentState {

    private final String filePath;

    public PersistentState(String nodeId) {
        this.filePath = "raft-state-" + nodeId + ".txt";
    }

    public void save(long currentTerm, String votedFor, List<LogEntry> log) {
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(filePath))) {
            writer.write("term=" + currentTerm);
            writer.newLine();
            writer.write("votedFor=" + (votedFor == null ? "" : votedFor));
            writer.newLine();
            writer.write("logSize=" + log.size());
            writer.newLine();
            for (LogEntry entry : log) {
                writer.write("entry=" + entry.getTerm() + "," + entry.getIndex() + "," + entry.getCommand());
                writer.newLine();
            }
        } catch (IOException e) {
            System.err.println("Failed to save state: " + e.getMessage());
        }
    }

    public long[] loadTermAndVote(String[] votedForHolder) {
        File file = new File(filePath);
        if (!file.exists()) return new long[]{0};

        try (BufferedReader reader = new BufferedReader(new FileReader(file))) {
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
        File file = new File(filePath);
        if (!file.exists()) return log;

        try (BufferedReader reader = new BufferedReader(new FileReader(file))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("entry=")) {
                    String[] parts = line.substring(6).split(",", 3);
                    if (parts.length == 3) {
                        LogEntry entry = LogEntry.newBuilder()
                                .setTerm(Long.parseLong(parts[0]))
                                .setIndex(Long.parseLong(parts[1]))
                                .setCommand(parts[2])
                                .build();
                        log.add(entry);
                    }
                }
            }
        } catch (IOException e) {
            System.err.println("Failed to load log: " + e.getMessage());
        }
        return log;
    }
}