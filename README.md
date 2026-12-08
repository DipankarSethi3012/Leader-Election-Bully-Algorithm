# Leader Election — Bully Algorithm

A multi-node Java implementation of the **Bully (leader election) algorithm**. Each process represents a node in a five-node cluster, communicates over HTTP, and uses node IDs to determine leadership: **the highest-ID alive node becomes the leader**.

This project demonstrates distributed coordination through election messages, coordinator announcements, heartbeat-based failure detection, and election terms.

## Features

- Fixed five-node cluster topology
- HTTP-based election and coordinator RPCs
- Parallel probing of higher-priority nodes
- Automatic leader election at startup
- Failover triggered when a leader lease expires
- Election terms for stale-message protection
- Asynchronous HTTP communication using Java `HttpClient`
- Thread-safe shared state with `AtomicInteger`, `AtomicLong`, and `AtomicBoolean`
- Timestamped node, leader, and term logs
- Jitter to reduce simultaneous election retries

## Cluster Topology

| Node ID | HTTP port |
| ---: | ---: |
| 1 | 8001 |
| 2 | 8002 |
| 3 | 8003 |
| 4 | 8004 |
| 5 | 8005 |

All nodes run on `localhost`. Node 5 has the highest priority, so it normally becomes the leader when it is running.

## How the Bully Algorithm Works

1. A node begins an election and increments its election term.
2. It sends `/election` requests to every node with a higher ID.
3. If no higher-ID node replies with HTTP `200 OK`, the node declares itself leader.
4. If a higher-ID node replies, that node takes over the election.
5. The winning node broadcasts a `/coordinator` announcement.
6. Followers accept a valid coordinator and update their leader and term.
7. The leader periodically broadcasts coordinator heartbeats.
8. If a follower does not receive a heartbeat before the leader lease expires, it starts a new election.

A lower-ID node may challenge a coordinator announcement. The `409 OUTRANKED` response triggers another election.

## Code Explanation

The entire implementation is contained in [`BullyNode.java`](BullyNode.java).

### Imports and cluster constants

`BullyNode.java` uses Java's built-in HTTP server and client APIs, plus thread pools and atomic variables:

- `HttpServer` exposes election and coordinator endpoints.
- `HttpClient` sends asynchronous requests to other nodes.
- `ScheduledExecutorService` schedules elections and heartbeat checks.
- `ExecutorService` runs HTTP and RPC work.
- Atomic types protect shared state between HTTP handler threads and scheduled tasks.

The `CLUSTER_PORTS` map defines the static node-to-port discovery substitute. `Map.of` is used to bind node IDs `1` through `5` to ports `8001` through `8005`.

The timing constants control:

| Constant | Value | Purpose |
| --- | ---: | --- |
| `RPC_TIMEOUT_MS` | 1000 ms | Maximum time to wait for an RPC response |
| `HEARTBEAT_INTERVAL_MS` | 1000 ms | Leader heartbeat and follower monitor interval |
| `LEADER_LEASE_TIMEOUT_MS` | 3200 ms | Time before a silent leader is considered failed |
| `COORDINATOR_WAIT_MS` | 2500 ms | Time to wait for a coordinator announcement |

### Shared node state

The constructor receives a node ID and looks up its fixed port.

- `currentLeaderId` stores the currently known leader; `-1` means unknown or failed.
- `currentTerm` is a monotonically increasing election generation.
- `inElection` prevents duplicate elections from running concurrently.
- `lastLeaderHeartbeatMs` records when a coordinator heartbeat was most recently accepted.
- `workerPool` performs HTTP and RPC work.
- `scheduler` manages election and heartbeat tasks.

The node begins an immediate election when it starts, then starts a periodic heartbeat/lease monitor.

### Election engine

`startElection()` is the entry point for a leader election.

- `inElection.compareAndSet(false, true)` ensures only one election runs on the node.
- `currentTerm.incrementAndGet()` creates the new election term.
- Higher-ID nodes are collected from `CLUSTER_PORTS` and queried in parallel.
- `sendRpcAsync()` returns `true` only for an HTTP `200 OK` response.
- `CompletableFuture.allOf(...)` waits until all probes finish or time out.
- If no higher node answers, `declareVictory()` promotes the node.
- If a higher node answers, the node waits for a coordinator announcement.
- If no announcement arrives before the coordinator wait period, the node retries the election.

### Declaring a winner

`declareVictory()` updates the local leader and term, clears `inElection`, and calls `broadcastCoordinator()`.

`broadcastCoordinator()` sends a `/coordinator` request to every other node. The request includes:

- `leaderId`: the winning node ID
- `term`: the election term

### Failure detection

`heartbeatTick()` runs periodically.

- A node that considers itself the leader broadcasts a coordinator heartbeat.
- A follower compares the elapsed time since `lastLeaderHeartbeatMs` with `LEADER_LEASE_TIMEOUT_MS`.
- When the leader is unknown or its heartbeat lease expires, the follower clears its leader state and starts an election.

The leader does not increment or confirm a lease with a distributed consensus protocol. Coordinator broadcasts function as application-level heartbeats for this demonstration.

### HTTP election handler

`handleElectionRequest()` processes `POST /election?from=<senderId>&term=<term>`.

1. Parses the sender ID and term.
2. Advances the local term to at least the incoming term.
3. Sends HTTP `200 OK`, which acts as the Bully "OK / ANSWER" message.
4. If the local node has a higher ID than the sender, it starts its own election.

### HTTP coordinator handler

`handleCoordinatorRequest()` processes `POST /coordinator?leaderId=<id>&term=<term>`.

- If the announced leader has a lower ID than the receiving node, the receiver returns `409 OUTRANKED` and starts an election.
- If the announcement uses an older term, the receiver returns `409 STALE_TERM`.
- Otherwise, the receiver accepts the leader, updates `currentLeaderId` and `currentTerm`, records the heartbeat time, and exits election state.

### Network and utility methods

`sendRpcAsync()` constructs a POST request to `http://localhost:<target-port><path-and-query>` and applies an HTTP-client timeout.

- HTTP `200` becomes `true`.
- Refused connections, timeouts, or network failures become `false`.

`sendResponse()` writes an HTTP status and UTF-8 response body.

`parseQuery()` converts a query string such as `leaderId=5&term=3` into a `Map<String, String>`.

`log()` prints the local time, node ID, known leader, election term, and event message.

### Main entry point

The `main` method:

1. Requires exactly one node ID argument.
2. Accepts only IDs `1` through `5`.
3. Prints usage or validation errors for invalid arguments.
4. Creates and starts a `BullyNode`.

## Requirements

- Java 11 or later
- Five available local ports: `8001`–`8005`
- Ability to run multiple Java processes on `localhost`

Java 11+ is required for APIs used in this implementation, including `java.net.http.HttpClient` and `HttpRequest`.

## Build and Run

The repository has no build manifest, so build it directly with `javac`:

```bash
javac BullyNode.java
```

Open five terminals and start each node:

```bash
java BullyNode 1
```

```bash
java BullyNode 2
```

```bash
java BullyNode 3
```

```bash
java BullyNode 4
```

```bash
java BullyNode 5
```

The first node to finish its startup election can be challenged or superseded until the highest-ID live node becomes leader. Node 5 should become leader when all nodes are healthy.

## Demonstrating Failover

1. Start nodes `1`, `2`, `3`, `4`, and `5`.
2. Confirm Node 5 broadcasts coordinator announcements and becomes the leader.
3. Stop the Node 5 process with `Ctrl+C`.
4. Watch the remaining nodes' lease monitors.
5. After Node 5's heartbeat lease expires, Node 4 should start an election and become the new leader.

Stopping Node 4 next will allow Node 3 to become leader. Stopping the highest-ID live node therefore triggers the next available node to take over.

## Example Logs

```text
[12:10:01.120] [Node-5 | Leader:-1 | Term:1] Starting ELECTION for Term 1
[12:10:01.125] [Node-5 | Leader:-1 | Term:1] BECAME LEADER (Term 1)
[12:10:02.130] [Node-5 | Leader:5 | Term:1] [heartbeat broadcasts omitted]
[12:10:20.450] [Node-4 | Leader:5 | Term:1] Leader Node-5 missed lease (3300ms). Triggering failover!
[12:10:20.460] [Node-4 | Leader:-1 | Term:2] BECAME LEADER (Term 2)
```

## Project Structure

```text
.
└── BullyNode.java    Complete node implementation and application entry point
```

## Implementation Notes

- The topology is static; there is no dynamic service discovery.
- Each node communicates with every other node through the loopback interface.
- The implementation is primarily a learning/demo program rather than a durable distributed system.
- It has no persistent storage or cross-restart state recovery.
- Election terms provide basic stale-message fencing but do not implement a full consensus protocol.
- Network partitions are not handled as completely as they would be in a production consensus system.

## License

No license is currently specified by the repository. Please add a license if you intend others to use or distribute this project.
