# Design

How QuorumKV works, why it is built this way, and what it does not do.

## 1. What it promises

- **Linearizable.** Every operation appears to happen at one instant between its call and its reply. A read never returns a value older than one already seen or acknowledged.
- **Durable.** A confirmed write is fsynced on a majority of nodes. It survives any minority of nodes failing for good, and all of them losing power at once.
- **Exactly once.** A client may retry a write as often as it likes, on any node, and it takes effect once.
- **Consistent over available.** Without a majority, the cluster refuses requests instead of answering wrongly.

It assumes nodes crash or stall but do not lie, and that a disk keeps what it has fsynced.

## 2. Structure

```
 HTTP ──► KvServer (one event-loop thread) ──► Replica ──► RaftNode   decides
 TCP  ──►                                        ├──────► Wal         remembers
                                                 └──────► KvStore     answers
```

`RaftNode` is a pure state machine. Ticks and messages go in, and a `Ready` object comes out listing what to persist, send and apply. It never touches a thread, clock, socket or file.

`Replica` carries out each `Ready` in a fixed order: **persist, then send, then apply**. Sending first would let a node promise a vote or an entry that it could forget in a crash.

`KvServer` runs a `Replica` on real time, and `Simulation` runs the same class on virtual time. The code under test is the code that ships.

## 3. Consensus

The core is Raft as published, plus these extensions:

| Feature | Why |
|---|---|
| **Pre-vote** | A node returning from a partition first asks whether it could win. Without this, its inflated term would depose a healthy leader. |
| **Check-quorum** | A leader that has not heard from a majority within an election timeout steps down, so clients look elsewhere. |
| **Pipelining** | The leader sends new entries without waiting for earlier acknowledgements. A lost message causes a rejection, and the leader backs up. |
| **Conflict hints** | A rejecting follower reports the conflicting term and where it starts, so the leader skips a term at a time and not an entry at a time. |
| **ReadIndex** | Reads skip the log. The leader notes its commit index, confirms with one heartbeat round that it still leads, then answers. All reads waiting at that moment share the round. |

Why not leader leases for reads? They save the heartbeat round but are only correct if clocks run at roughly the same speed. ReadIndex needs no clock assumption.

### The subtle rules

These live in `SafetyRules`, one method each, so tests can break them one at a time.

1. **A leader commits only entries from its own term by counting replicas.** An older entry on a majority can still be overwritten by a leader with a higher last term (figure 8 of the Raft paper). Hence the no-op each new leader writes: it carries earlier entries with it.
2. **A follower commits only up to the last entry the current message verified**, not up to the end of its log. Its tail may be left over from a deposed leader.
3. **A new leader waits for its first commit before serving reads.** Until then its commit index may be behind what the previous leader acknowledged.
4. **Votes are fsynced before they are sent.** A node that forgets its vote can elect two leaders in one term.

## 4. Storage

Each log record is `[length][CRC-32C][type][payload]`. A flush writes all pending records in one call, followed by one fsync. While that fsync runs, new requests queue up and form the next batch, so throughput rises with load.

A snapshot is written to a temporary file, fsynced, renamed, and the directory fsynced. A new log segment is then created the same way, holding the snapshot's position, the current vote and any later entries. Old files go last. Because each segment is self-contained, recovery reads only the newest snapshot and newest segment.

On startup, a bad checksum marks the end of the log and the rest is cut off. If a crash fell between the snapshot and its segment, recovery finishes the job. It keeps later entries only if the log agrees with the snapshot at the point where they meet.

If a write or fsync fails, the node stops. After a failed fsync the kernel may have dropped the dirty pages, so retrying could report success for data that is gone.

## 5. Exactly-once writes

When a reply is lost, the client cannot know whether the write happened. Each write therefore carries a client id and sequence number. The state machine remembers the last sequence number and result per client, and answers a repeat from memory.

This table is part of the replicated state. It is included in snapshots, and the limit of 10,000 clients evicts in log order, so every replica forgets the same client at the same point. A client idle long enough to be evicted loses protection for a retry from before that.

## 6. How it is tested

**Simulation.** One seed determines everything: cluster size, timeouts, batch limits, network delays and every fault. The simulator crashes nodes between any two disk operations or message sends, splits the network in one or both directions, freezes nodes, skews clocks, and drops, duplicates and reorders messages. Its disk keeps a random prefix of unsynced bytes, sometimes corrupted, and of unsynced directory changes.

**Checks.** At most one leader per term, and the same entry at every index on every replica. After faults stop, the cluster must recover within 60 virtual seconds, all replicas must hold identical data, and the client history must be linearizable. The checker uses the Wing and Gong algorithm with Lowe's memoisation, and has its own model of the operations so it does not share bugs with the store.

**Planted bugs.** Passing tests prove little if they cannot fail. `PlantedBugsTest` breaks each of the eight safety rules in turn and requires the simulator to notice. Two bugs initially escaped: committing entries from older terms, and forgetting votes. Catching them took *swarm testing*, where every seed gets a different style of failure, plus crashes aimed at the moments just after a vote or an election.

**Real processes.** Simulated sockets and disks may differ from real ones, so `ProcessChaosTest` runs three JVMs, force-kills random ones under load, and checks the resulting history the same way.

## 7. Limits

- **Fixed membership.** Changing the cluster's nodes needs a restart of all of them. Raft's joint consensus would fix this.
- **One Raft group.** Every write goes through one leader, so adding nodes adds safety, not write throughput. Sharding into many groups is the usual answer.
- **Data must fit in memory**, and snapshots are taken on the event loop. A large store would pause it, so it would need an LSM tree or copy-on-write snapshots.
- **Snapshots travel as one message**, capped at 256 MB.
- **No authentication or encryption.** Run it on a trusted network.
- **Bit rot in the newest segment looks like a torn write.** Recovery cuts the log there, and could drop entries this node had acknowledged. Telling the two apart needs extra metadata (see *Protocol-Aware Recovery*, FAST '18).
