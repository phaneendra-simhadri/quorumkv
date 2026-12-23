# QuorumKV

A distributed key-value database that keeps working, and never loses a confirmed write, while its servers crash. Written from scratch in Java 21: Raft consensus, write-ahead log, networking and test simulator, with **no runtime dependencies**.

![Live cluster: one node killed and the network split, with no data lost](docs/dashboard.jpg)

*One node killed and the other four split two against two. No majority exists, so the cluster refuses writes until it is repaired. Nothing is lost or repeated.*

## Try it

You need Java 21 or newer.

```sh
./mvnw package -DskipTests
java -jar target/quorumkv.jar demo
```

On Windows, use `.\mvnw.cmd` in place of `./mvnw`.

Open <http://localhost:8080>, then kill the leader, split the network, and watch the counts of confirmed and stored writes stay in step.

## Does it actually work?

Distributed databases fail in rare interleavings that ordinary tests never hit. So the whole cluster runs inside a **deterministic simulator**, where time, network and disk are fake and one seed reproduces any failure exactly.

| Evidence | Result |
|---|---|
| Random failure runs | **100,000 runs, 0 violations** |
| Virtual cluster time | 559 hours, in 3.3 minutes of real time |
| Faults survived | 4.7 million crashes and 3.9 million network partitions |
| Operations checked for linearizability | 38.4 million |
| Planted bugs caught | **8 of 8** |
| Real processes force-killed under load | no write lost or repeated |

**Planted bugs** are how I know the simulator can fail. Each of the eight rules that keep the system correct is broken in turn, such as skipping an fsync or forgetting a vote, and the simulator must notice every time.

```sh
java -jar target/quorumkv.jar simulate 10000        # try 10,000 random runs
java -jar target/quorumkv.jar simulate --trace 42   # replay one and see what happened
```

## Performance

Three nodes on one laptop (Ryzen 7 7840HS, NVMe SSD, Windows 11), over HTTP, with every write fsynced on a majority before it is confirmed:

| Workload | Throughput | p50 | p99 |
|---|---|---|---|
| Writes, 1 client | 700/s | 1.3 ms | 5.7 ms |
| Writes, 64 clients | 19,229/s | 3.3 ms | 6.3 ms |
| Writes, 256 clients | **25,230/s** | 9.0 ms | 26.3 ms |
| Linearizable reads, 256 clients | 31,133/s | 6.8 ms | 28.6 ms |

After the leader is killed, writes resume in **465 ms** (median of 15 kills, worst 723 ms). The load generator and all three nodes share the machine, so there is no real network delay in these numbers. Run `java -jar target/quorumkv.jar bench` for your own.

Throughput rises 36 times from 1 to 256 clients because requests that arrive during one fsync share the next one.

## Run a real cluster

```sh
docker compose up -d --build
curl -X PUT localhost:8001/kv/city -d Bengaluru
curl localhost:8003/kv/city
bash scripts/smoke.sh      # kills the leader's container and checks nothing is lost
```

| Request | Meaning |
|---|---|
| `GET /kv/{key}` | Linearizable read; add `?stale=true` for a fast local read |
| `PUT /kv/{key}` | Store the request body |
| `PUT /kv/{key}?expect=old` | Store only if the current value is `old` |
| `PUT /kv/{key}?absent=true` | Store only if the key does not exist |
| `POST /kv/{key}?increment=n` | Add `n` and return the sum |
| `DELETE /kv/{key}` | Delete |
| `GET /status` | Role, term and log positions of this node |

Any node accepts any request. Send `X-Client-Id` and an increasing `X-Request-Seq` to make a write safe to retry.

## Find your way around

| Path | Contents |
|---|---|
| [`raft/RaftNode`](src/main/java/dev/quorumkv/raft/RaftNode.java) | Consensus as a pure state machine |
| [`raft/SafetyRules`](src/main/java/dev/quorumkv/raft/SafetyRules.java) | The eight rules everything depends on, and why |
| [`storage/Wal`](src/main/java/dev/quorumkv/storage/Wal.java) | Crash-safe log and snapshots |
| [`server/Replica`](src/main/java/dev/quorumkv/server/Replica.java) | One node, shared by production and the simulator |
| [`sim/Simulation`](src/main/java/dev/quorumkv/sim/Simulation.java) | Virtual clock, network, disk and faults |
| [`sim/LinearizabilityChecker`](src/main/java/dev/quorumkv/sim/LinearizabilityChecker.java) | Decides whether a history is correct |
| [`PlantedBugsTest`](src/test/java/dev/quorumkv/PlantedBugsTest.java) | Tests the tests |

[docs/DESIGN.md](docs/DESIGN.md) explains the decisions and the limits: fixed membership, one Raft group, in-memory data, no authentication.

## References

- Ongaro and Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014), and Ongaro's thesis
- Lowe, *Testing for Linearizability* (2017)
- FoundationDB's simulation testing, and *Swarm Testing* (Groce et al., 2012)
