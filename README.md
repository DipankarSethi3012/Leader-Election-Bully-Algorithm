# Leader Election — Bully Algorithm

A Java implementation of the **Bully Leader Election Algorithm** for a fixed five-node cluster. Each node runs a lightweight HTTP server and communicates with other nodes using asynchronous HTTP RPC calls.

[![Java](https://img.shields.io/badge/Java-11%2B-orange.svg)](https://www.oracle.com/java/technologies/downloads/)

## Overview

Nodes are identified by IDs `1` through `5`, and a larger ID has higher priority. During startup or after leader failure, a node starts an election by contacting all nodes with higher IDs.

- A node with no responsive higher-ID node becomes leader.
- A higher-ID node responds with `200 OK` and starts or continues its election.
- The winner broadcasts a coordinator announcement.
- Followers monitor the leader's heartbeat lease and start a new election after silence expires.

## Cluster Topology

| Node ID | Port |
|---:|---:|
| 1 | 8001 |
| 2 | 8002 |
| 3 | 8003 |
| 4 | 8004 |
| 5 | 8005 |

Node 5 has the highest priority and normally becomes the leader when it is running.

## Requirements

- JDK 11 or newer
- Ports `8001`–`8005` available on `localhost`
- Five terminal windows to demonstrate the cluster

> The source uses `java.net.http.HttpClient`, `HttpServer`, `Map.of`, and `List.toList()`. Use JDK 16 or newer for the exact source as written.

## Build and Run

```bash
git clone https://github.com/DipankarSethi3012/Leader-Election-Bully-Algorithm.git
cd Leader-Election-Bully-Algorithm
javac BullyNode.java
```

Open five terminals and start one node in each terminal:

```bash
java BullyNode 1
java BullyNode 2
java BullyNode 3
java BullyNode 4
java BullyNode 5
```

Run only the nodes you need; every process must use a unique node ID.

## Demonstrating Failover

1. Start nodes `1` through `5`.
2. Node 5 should become leader and broadcast coordinator heartbeats.
3. Stop node 5 with `Ctrl+C`.
4. Remaining nodes detect the expired leader lease.
5. Node 4 should become the next leader when it is running and reachable.
6. Restart node 5 to demonstrate its ability to outrank node 4 and recover leadership.

## HTTP RPC API

### Election request

```text
POST /election?from=<nodeId>&term=<term>
```

- `200 OK` / `OK`: a higher-priority node is alive and participating.
- `from`: ID of the node starting the election.
- `term`: current election generation.

### Coordinator request

```text
POST /coordinator?leaderId=<nodeId>&term=<term>
```

- `200 OK` / `ACK`: the receiver accepts the coordinator.
- `409 OUTRANKED`: the announced leader has a lower ID than the receiver.
- `409 STALE_TERM`: the incoming announcement belongs to an older term.

## Code Explanation

The repository contains one source file:

```text
BullyNode.java  — cluster configuration, election logic, HTTP RPC, failure detection, and entry point
```

### Node state

`BullyNode` maintains the state shared by HTTP handler threads and scheduled tasks:

- `nodeId`: unique ID of this process.
- `port`: local HTTP port derived from `nodeId`.
- `currentLeaderId`: known leader ID, or `-1` when unknown.
- `currentTerm`: monotonically increasing election generation.
- `inElection`: prevents duplicate elections on the same node.
- `lastLeaderHeartbeatMs`: time of the latest accepted leader announcement.
- `httpClient`: sends asynchronous election and coordinator RPCs.
- `scheduler`: executes elections and periodic heartbeat tasks.
- `workerPool`: executes HTTP server and client work.

Atomic variables provide thread-safe state updates across HTTP and scheduled threads. `lastLeaderHeartbeatMs` is `volatile` so subsequent heartbeat checks observe the latest timestamp.

### Cluster and timing configuration

`CLUSTER_PORTS` is a static service-discovery substitute:

```java
private static final Map<Integer, Integer> CLUSTER_PORTS = Map.of(
    1, 8001,
    2, 8002,
    3, 8003,
    4, 8004,
    5, 8005
);
```

| Constant | Value | Purpose |
|---|---:|---|
| `RPC_TIMEOUT_MS` | 1000 ms | Maximum RPC response time |
| `HEARTBEAT_INTERVAL_MS` | 1000 ms | Heartbeat and monitor interval |
| `LEADER_LEASE_TIMEOUT_MS` | 3200 ms | Time before a silent leader is considered failed |
| `COORDINATOR_WAIT_MS` | 2500 ms | Wait time for coordinator announcement |

Random jitter reduces the chance of synchronized election retries.

### Startup

The `main` method requires exactly one valid ID:

```bash
java BullyNode <nodeId 1..5>
```

`start()` then:

1. Creates an `HttpServer` on the node's port.
2. Registers `/election` and `/coordinator` handlers.
3. Immediately schedules `startElection()`.
4. Starts the periodic `heartbeatTick()` task.

### Election engine

`startElection()` performs the core Bully election:

1. `inElection.compareAndSet(false, true)` prevents concurrent elections on the same node.
2. `currentTerm.incrementAndGet()` creates a new election term.
3. The node finds and sorts every node with a higher ID.
4. It sends election RPCs to all higher nodes in parallel.
5. If no node responds, `declareVictory()` promotes the local node.
6. If a higher node responds, the node waits for that node's coordinator message.

`declareVictory()` updates the leader and term and calls `broadcastCoordinator()`.

### Coordinator broadcasts

`broadcastCoordinator()` sends the `/coordinator` endpoint a `leaderId` and `term` to every other node:

```text
/coordinator?leaderId=5&term=3
```

The leader also sends these messages periodically. Followers therefore use coordinator traffic as heartbeat traffic.

### Failure detection

`heartbeatTick()` has two roles:

- A node that considers itself leader broadcasts coordinator heartbeats.
- A follower compares the elapsed time since the last heartbeat with `LEADER_LEASE_TIMEOUT_MS`.

When the lease expires or no leader is known, the follower clears `currentLeaderId` and starts another election.

### Election handler

`handleElectionRequest()` processes `/election` requests:

1. Parses `from` and `term`.
2. Updates the local term to at least the incoming term.
3. Returns HTTP `200 OK` as the Bully `OK/ANSWER` message.
4. If the receiver has a higher ID than the sender, it schedules a new election.

### Coordinator handler

`handleCoordinatorRequest()` validates leader announcements:

- Rejects a lower-ID leader with `409 OUTRANKED`.
- Rejects stale terms with `409 STALE_TERM`.
- Otherwise accepts the leader, updates the term, refreshes the heartbeat timestamp, and exits election state.

### Network utilities

`sendRpcAsync()`:

- Builds a request to `http://localhost:<target-port><path-and-query>`.
- Applies `RPC_TIMEOUT_MS`.
- Sends an asynchronous HTTP `POST`.
- Returns `true` only for HTTP `200`.
- Returns `false` for timeouts or connection failures.

`parseQuery()` converts query parameters into a map. `sendResponse()` writes the status and UTF-8 response body. `log()` prints the time, node ID, leader ID, term, and event.

## Threading Model

- `ScheduledExecutorService`: elections, coordinator waits, heartbeats, and lease checks.
- `CachedThreadPool`: HTTP server work and asynchronous HTTP client operations.
- `CompletableFuture`: parallel fan-out of election RPCs.

## Example Election

When nodes `1`–`5` start:

1. Every node may initially enter an election.
2. Nodes `1`–`4` contact node `5` and receive `OK`.
3. They wait for node `5` to announce itself.
4. Node `5` finds no higher node and becomes leader.
5. Node `5` broadcasts `/coordinator?leaderId=5&term=N`.
6. Followers accept node `5` and refresh their heartbeat timestamps.

## Project Structure

```text
.
├── BullyNode.java  # Complete implementation and entry point
└── README.md        # Project documentation
```

## Limitations

- Node IDs and ports are hard-coded.
- RPCs use `localhost` and fixed ports.
- Only IDs `1` through `5` are supported.
- State is in memory and is lost on process exit.
- There is no authentication or encryption.
- There is no dynamic service discovery.
- Election terms and heartbeats provide demonstration-level fencing, not a complete consensus protocol.

## License

No license file is currently included. Add a `LICENSE` file if you want to specify redistribution terms.
