import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static java.rmi.server.LogStream.log;

public class BullyNode {
    // Static cluster topology (Service Discovery substitute)
    private static final Map<Integer, Integer> CLUSTER_PORTS = Map.of(
            1, 8001,
            2, 8002,
            3, 8003,
            4, 8004,
            5, 8005
    );

    // Production timing constants (tuned with jitter to avoid election storms)
    private static final int RPC_TIMEOUT_MS = 1000;
    private static final int HEARTBEAT_INTERVAL_MS = 1000;
    private static final int LEADER_LEASE_TIMEOUT_MS = 3200;
    private static final int COORDINATOR_WAIT_MS = 2500;

    private final int nodeId;
    private final int port;
    private final HttpClient httpClient; //Allows the node to send HTTP Request to another node
    private final ScheduledExecutorService scheduler;
    //ScheduledExecutorService is an interface in Java related to thread management.
    //It executes tasks either immediately or when thread becomes available
    //Creates a scheduled thread pool with worker threads
    //We need this because let's say Node 3 is the current leader.
    //Other nodes wants to periodically check if the leader is alive or not. That's called the heartbeat mechanism
    private final ExecutorService workerPool;
    //ExecutorService is a Java Interface that manages a pool of threads and executes submitted tasks using those threads
    //instead of creating tasks ourselves, submit the task to the executor.
    //ExecutorService executes tasks either immediately or when threads become available

    // Volatile / Atomic state shared across HTTP threads and scheduler threads
    private final AtomicInteger currentLeaderId = new AtomicInteger(-1);
    //Atomic Integer is a Java Class that allows multiple threads to safely read and update an Integer without requiring us to manually synchronize every operation.
    private final AtomicLong currentTerm = new AtomicLong(0);
    //A term is monotonically increasing number representing an election generation
    //Important distributed-systems distinction: Terms are especially associated with consensus algorithms such as Raft.
    private final AtomicBoolean inElection = new AtomicBoolean(false);
    //checks if the current node is participating in election
    private volatile long lastLeaderHeartbeatMs = System.currentTimeMillis();
    //volatile ensures that a write to this variable immeditely visible to subsequent threads
    //reads observe the latest value according to the Java Memory Model's volatile ordering rules
    //Appropriate memory-ordering guarantees are established around volatile reads and writes
    //Basically: When one threads updates this variable, other threads reading it will see the update rather than relying on stale cached value
    public BullyNode(int nodeId) {
        this.nodeId = nodeId;
        this.port = CLUSTER_PORTS.get(nodeId);
        this.workerPool = Executors.newCachedThreadPool();
        this.scheduler = Executors.newScheduledThreadPool(2);
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(RPC_TIMEOUT_MS))
                .executor(workerPool)
                .build();
    }

    public void start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        //It's a java class that allows you to create lightweight http server in Java application
        //InetSocketAddress represents a network address consisting of an IP address/hostname and port
        //The second parameter is backlog with the InetSocketAddress
        //Backlog means Number of incoming requests that can wait in operating system's queue while the other server is unable to accept them immediately

        server.setExecutor(workerPool);

        server.createContext("/election", this::handleElectionRequest);
        server.createContext("/coordinator", this::handleCoordinatorRequest);
        server.start();

        log("Started on port " + port + ". Joining cluster...");

        // Initiate election immediately on boot/recovery
        scheduler.execute(this::startElection);

        // Start periodic heartbeat / lease monitor with slight random jitter
        int jitter = ThreadLocalRandom.current().nextInt(0, 300);
        //ThreadLocalRandom is a random number generator fir multiple threads
        scheduler.scheduleAtFixedRate(
                this::heartbeatTick,
                HEARTBEAT_INTERVAL_MS + jitter,
                HEARTBEAT_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );
    }
//1. Election Engine (Parallel Fan out)
    private void startElection() {
        if (!inElection.compareAndSet(false, true)) {
            return; // Already running an election
        }

        long electionTerm = currentTerm.incrementAndGet();
        log("Starting ELECTION for Term " + electionTerm);

        List<Integer> higherNodes = CLUSTER_PORTS.keySet().stream()
                .filter(id -> id > this.nodeId)
                .sorted()
                .toList();

        if (higherNodes.isEmpty()) {
            declareVictory(electionTerm);
            return;
        }

        // Send ELECTION RPCs to all higher-ID nodes IN PARALLEL
        List<CompletableFuture<Boolean>> futures = higherNodes.stream()
                .map(targetId -> sendRpcAsync(targetId, "/election?from=" + nodeId + "&term=" + electionTerm))
                .toList();

        // Wait for all higher-ID probes to either respond 200 OK or time out
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        boolean anyHigherNodeAlive = futures.stream().anyMatch(CompletableFuture::join);

        if (!anyHigherNodeAlive) {
            // No higher node responded within RPC_TIMEOUT_MS -> Promote self
            declareVictory(electionTerm);
        } else {
            // A higher node answered OK -> Back off and wait for COORDINATOR
            log("Higher-priority node is alive. Waiting for COORDINATOR...");
            int waitJitter = ThreadLocalRandom.current().nextInt(0, 400);
            scheduler.schedule(() -> {
                // If we are STILL in election and no valid leader announced itself, retry
                if (inElection.get() && currentLeaderId.get() <= this.nodeId) {
                    log("Timed out waiting for COORDINATOR (candidate may have crashed). Retrying...");
                    inElection.set(false);
                    startElection();
                }
            }, COORDINATOR_WAIT_MS + waitJitter, TimeUnit.MILLISECONDS);
        }
    }

    private void declareVictory(long electionTerm) {
        currentLeaderId.set(this.nodeId);
        currentTerm.set(Math.max(currentTerm.get(), electionTerm));
        inElection.set(false);
        log("BECAME LEADER (Term " + currentTerm.get() + ") ");
        broadcastCoordinator();
    }

    private void broadcastCoordinator() {
        long term = currentTerm.get();
        CLUSTER_PORTS.keySet().stream()
                .filter(id -> id != this.nodeId)
                .forEach(targetId -> sendRpcAsync(
                        targetId,
                        "/coordinator?leaderId=" + nodeId + "&term=" + term
                ));
    }

//2. heartbeat and failure detection loop

    private void heartbeatTick() {
        int leader = currentLeaderId.get();

        if (leader == this.nodeId) {
            // Leader pushes periodic heartbeats to maintain its lease on followers
            broadcastCoordinator();
            return;
        }

        if (!inElection.get()) {
            long silenceDuration = System.currentTimeMillis() - lastLeaderHeartbeatMs;
            if (leader == -1 || silenceDuration > LEADER_LEASE_TIMEOUT_MS) {
                log("Leader Node-" + leader + " missed lease (" + silenceDuration + "ms). Triggering failover!");
                currentLeaderId.set(-1);
                startElection();
            }
        }
    }

    //3. HTTP RPC Handlers
    private void handleElectionRequest(HttpExchange exchange) throws IOException {
        //when another nodes sends an HTTP request to your HTTP server, Java creates an HTTP Exchange Object representing that communication
        //Basically HttpExchange is an object through which server reads an incomning request and sends a response back
        Map<String, String> params = parseQuery(exchange.getRequestURI().getQuery());
        int senderId = Integer.parseInt(params.getOrDefault("from", "-1"));
        long incomingTerm = Long.parseLong(params.getOrDefault("term", "0"));

        currentTerm.updateAndGet(t -> Math.max(t, incomingTerm));

        // HTTP 200 OK serves directly as the Bully "OK / ANSWER" message
        sendResponse(exchange, 200, "OK");

        // Take over the election if we outrank the sender
        if (this.nodeId > senderId) {
            scheduler.execute(this::startElection);
        }
    }

    private void handleCoordinatorRequest(HttpExchange exchange) throws IOException {
        Map<String, String> params = parseQuery(exchange.getRequestURI().getQuery());
        int announcedLeader = Integer.parseInt(params.getOrDefault("leaderId", "-1"));
        long incomingTerm = Long.parseLong(params.getOrDefault("term", "0"));

        // If a lower-ID node tries to claim leadership while we are alive, bully it!
        if (announcedLeader < this.nodeId) {
            sendResponse(exchange, 409, "OUTRANKED");
            scheduler.execute(this::startElection);
            return;
        }

        // Fencing check: ignore stale messages from older terms
        if (incomingTerm < currentTerm.get() && announcedLeader != currentLeaderId.get()) {
            sendResponse(exchange, 409, "STALE_TERM");
            return;
        }

        int previousLeader = currentLeaderId.getAndSet(announcedLeader);
        currentTerm.updateAndGet(t -> Math.max(t, incomingTerm));
        lastLeaderHeartbeatMs = System.currentTimeMillis();
        inElection.set(false);

        if (previousLeader != announcedLeader) {
            log("Accepted Node-" + announcedLeader + " as LEADER (Term " + currentTerm.get() + ")");
        }

        sendResponse(exchange, 200, "ACK");
    }

    //4. Network and utility helpers
    private CompletableFuture<Boolean> sendRpcAsync(int targetId, String pathAndQuery) {
        int targetPort = CLUSTER_PORTS.get(targetId);
        URI uri = URI.create("http://localhost:" + targetPort + pathAndQuery);

        HttpRequest request = HttpRequest.newBuilder()
                .uri(uri)
                .timeout(Duration.ofMillis(RPC_TIMEOUT_MS))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();

        return httpClient.sendAsync(request, HttpResponse.BodyHandlers.discarding())
                .thenApply(resp -> resp.statusCode() == 200)
                .exceptionally(ex -> false); // Connection refused or timeout -> node suspected dead
    }

    private void sendResponse(HttpExchange exchange, int statusCode, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private Map<String, String> parseQuery(String query) {
        Map<String, String> map = new HashMap<>();
        if (query == null || query.isEmpty()) return map;
        for (String pair : query.split("&")) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2) map.put(kv[0], kv[1]);
        }
        return map;
    }

    private void log(String msg) {
        String time = LocalTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss.SSS"));
        System.out.printf("[%s] [Node-%d | Leader:%d | Term:%d] %s%n",
                time, nodeId, currentLeaderId.get(), currentTerm.get(), msg);
    }

    public static void main(String[] args) throws IOException {
        if (args.length != 1) {
            System.err.println("Usage: java BullyNode <nodeId 1..5>");
            System.exit(1);
        }
        int id = Integer.parseInt(args[0]);
        if (!CLUSTER_PORTS.containsKey(id)) {
            System.err.println("Invalid nodeId. Must be 1..5");
            System.exit(1);
        }
        new BullyNode(id).start();
    }
}
