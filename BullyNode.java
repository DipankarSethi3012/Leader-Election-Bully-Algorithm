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

public class BullyNode {
    // Static cluster topology (Service Discovery substitute)
    private static final Map<Integer, Integer> CLUSTER_PORTS = Map.of(
            1, 8001,
            2, 8002,
            3, 8003,
            4, 8004,
            5, 8005
    );
    private static final List<Integer> WORKER_PORTS = List.of(9001, 9002, 9003);
    private final Map<Integer, Long> lastSpawnMs = new ConcurrentHashMap<>();

    // Production timing constants (tuned with jitter to avoid election storms)
    private static final int RPC_TIMEOUT_MS = 1000;
    private static final int HEARTBEAT_INTERVAL_MS = 1000;
    private static final int LEADER_LEASE_TIMEOUT_MS = 3200;
    private static final int COORDINATOR_WAIT_MS = 2500;
    private static final long WORKER_SPAWN_COOLDOWN_MS = 3000;

    private final int nodeId;
    private final int port;
    private final HttpClient httpClient; // Allows the node to send HTTP requests to another node
    private final ScheduledExecutorService scheduler;
    // ScheduledExecutorService manages periodic tasks (heartbeats, lease checks, and election retry timers)
    private final ExecutorService workerPool;
    // ExecutorService manages worker threads for handling incoming HTTP RPCs and parallel election calls

    // Volatile / Atomic state shared across HTTP threads and scheduler threads
    private final AtomicInteger currentLeaderId = new AtomicInteger(-1);
    // AtomicInteger allows multiple threads to safely read and update an int without manual synchronization
    private final AtomicLong currentTerm = new AtomicLong(0);
    // A term is a monotonically increasing number representing an election generation (fencing token)
    private final AtomicBoolean inElection = new AtomicBoolean(false);
    // Tracks whether this node is currently participating in an election
    private volatile long lastLeaderHeartbeatMs = System.currentTimeMillis();
    // volatile ensures writes are immediately visible to other threads per the Java Memory Model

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
        // Lightweight built-in HTTP server; backlog 0 uses the OS default incoming connection queue size
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(workerPool);

        server.createContext("/election", this::handleElectionRequest);
        server.createContext("/coordinator", this::handleCoordinatorRequest);
        server.start();

        log("Started on port " + port + ". Joining cluster...");

        // Initiate election immediately on boot/recovery on workerPool so scheduler stays non-blocking
        workerPool.execute(this::startElection);

        // Start periodic heartbeat / lease monitor with slight random jitter
        int jitter = ThreadLocalRandom.current().nextInt(0, 300);
        scheduler.scheduleAtFixedRate(
                this::heartbeatTick,
                HEARTBEAT_INTERVAL_MS + jitter,
                HEARTBEAT_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );
    }

    // 1. Election Engine (Parallel Fan-Out)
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
                    workerPool.execute(this::startElection);
                }
            }, COORDINATOR_WAIT_MS + waitJitter, TimeUnit.MILLISECONDS);
        }
    }

    private void declareVictory(long electionTerm) {
        currentLeaderId.set(this.nodeId);
        currentTerm.updateAndGet(t -> Math.max(t, electionTerm));
        inElection.set(false);
        log("*** BECAME LEADER (Term " + currentTerm.get() + ") ***");
        broadcastCoordinator();
        monitorWorkers();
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

    // 2. Heartbeat, Failure Detection & Auto-Healing Loop
    private void heartbeatTick() {
        int leader = currentLeaderId.get();

        if (leader == this.nodeId) {
            // Leader pushes periodic heartbeats and ensures all backend workers stay healthy
            broadcastCoordinator();
            monitorWorkers();
            return;
        }

        if (!inElection.get()) {
            long silenceDuration = System.currentTimeMillis() - lastLeaderHeartbeatMs;
            if (leader == -1 || silenceDuration > LEADER_LEASE_TIMEOUT_MS) {
                log("Leader Node-" + leader + " missed lease (" + silenceDuration + "ms). Triggering failover!");
                currentLeaderId.set(-1);
                workerPool.execute(this::startElection);
            }
        }
    }

    // 3. HTTP RPC Handlers
    private void handleElectionRequest(HttpExchange exchange) throws IOException {
        // HttpExchange represents an incoming HTTP request and its corresponding response channel
        Map<String, String> params = parseQuery(exchange.getRequestURI().getQuery());
        int senderId = Integer.parseInt(params.getOrDefault("from", "-1"));
        long incomingTerm = Long.parseLong(params.getOrDefault("term", "0"));

        currentTerm.updateAndGet(t -> Math.max(t, incomingTerm));

        // HTTP 200 OK serves directly as the Bully "OK / ANSWER" message
        sendResponse(exchange, 200, "OK");

        // Take over the election if we outrank the sender
        if (this.nodeId > senderId) {
            workerPool.execute(this::startElection);
        }
    }

    private void handleCoordinatorRequest(HttpExchange exchange) throws IOException {
        Map<String, String> params = parseQuery(exchange.getRequestURI().getQuery());
        int announcedLeader = Integer.parseInt(params.getOrDefault("leaderId", "-1"));
        long incomingTerm = Long.parseLong(params.getOrDefault("term", "0"));

        // If a lower-ID node tries to claim leadership while we are alive, bully it!
        if (announcedLeader < this.nodeId) {
            sendResponse(exchange, 409, "OUTRANKED");
            workerPool.execute(this::startElection);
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

    // 4. Data-Plane Worker Monitoring & Auto-Respawn
    private void monitorWorkers() {
        for (int workerPort : WORKER_PORTS) {
            URI healthUri = URI.create("http://localhost:" + workerPort + "/health");
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(healthUri)
                    .timeout(Duration.ofMillis(500))
                    .GET()
                    .build();

            httpClient.sendAsync(req, HttpResponse.BodyHandlers.discarding())
                    .thenApply(res -> res.statusCode() == 200)
                    .exceptionally(ex -> false)
                    .thenAccept(isHealthy -> {
                        if (!isHealthy && currentLeaderId.get() == this.nodeId) {
                            respawnWorker(workerPort);
                        }
                    });
        }
    }

    private void respawnWorker(int workerPort) {
        long now = System.currentTimeMillis();
        AtomicBoolean shouldSpawn = new AtomicBoolean(false);

        // Atomic cooldown check prevents concurrent health callbacks from double-spawning a worker
        lastSpawnMs.compute(workerPort, (portKey, previousAttempt) -> {
            if (previousAttempt == null || now - previousAttempt >= WORKER_SPAWN_COOLDOWN_MS) {
                shouldSpawn.set(true);
                return now;
            }
            return previousAttempt;
        });

        if (!shouldSpawn.get()) return;

        try {
            log("Worker-" + workerPort + " is DOWN. Spawning replacement process...");
            String classpath = System.getProperty("java.class.path", ".");
            new ProcessBuilder("java", "-cp", classpath, "WorkerServer", String.valueOf(workerPort))
                    .inheritIO() // Streams the worker's logs directly into the leader's terminal
                    .start();
        } catch (IOException e) {
            log("Failed to spawn Worker-" + workerPort + ": " + e.getMessage());
        }
    }

    // 5. Network and Utility Helpers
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