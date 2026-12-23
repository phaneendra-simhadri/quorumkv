package dev.quorumkv.server;

import dev.quorumkv.raft.RaftConfig;

import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

/** @param chaos allows fault injection over HTTP; never enable it on a network you do not control */
public record NodeConfig(int id, Map<Integer, Member> members, Path dataDirectory, RaftConfig raft, boolean chaos) {
    public record Member(String host, int raftPort, int httpPort) {}

    /** Parses {@code 1=host:raftPort:httpPort,2=...}. */
    public static Map<Integer, Member> parseMembers(String text) {
        Map<Integer, Member> members = new TreeMap<>();
        for (String part : text.split(",")) {
            String[] fields = part.trim().split("[=:]");
            if (fields.length != 4) throw new IllegalArgumentException("expected id=host:raftPort:httpPort, got " + part);
            Member member = new Member(fields[1], Integer.parseInt(fields[2]), Integer.parseInt(fields[3]));
            if (members.put(Integer.parseInt(fields[0]), member) != null) {
                throw new IllegalArgumentException("node " + fields[0] + " is listed twice");
            }
        }
        return members;
    }

    public Member self() {
        return members.get(id);
    }
}
