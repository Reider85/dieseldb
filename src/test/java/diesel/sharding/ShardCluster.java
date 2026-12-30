package diesel.sharding;

import diesel.Database;
import diesel.DatabaseClient;
import diesel.DatabaseServer;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static diesel.TestWaitHelper.waitForCondition;

public final class ShardCluster implements AutoCloseable {
    private final Path root;
    private Database coordinator;
    private final List<Database> nodeDatabases = new ArrayList<>();
    private final List<DatabaseServer> servers = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();
    private final List<Integer> ports = new ArrayList<>();

    private ShardCluster(Path root, Database coordinator) {
        this.root = root;
        this.coordinator = coordinator;
    }

    public static ShardCluster start(Path root, int nodeCount) throws Exception {
        Database coordinator = new Database(root.resolve("coordinator").toString());
        ShardCluster cluster = new ShardCluster(root, coordinator);
        try {
            for (int i = 0; i < nodeCount; i++) {
                Path nodeDir = root.resolve("node-" + i);
                Files.createDirectories(nodeDir);
                Database nodeDatabase = new Database(nodeDir.toString());
                cluster.nodeDatabases.add(nodeDatabase);
                Properties overrides = new Properties();
                overrides.setProperty("security.auth.required", "false");
                overrides.setProperty("security.auth.bootstrap-admin", "false");
                overrides.setProperty("libpq.port", "0");
                ServerSocket socket = new ServerSocket(0);
                socket.setReuseAddress(true);
                int port = socket.getLocalPort();
                DatabaseServer server = new DatabaseServer(port, 15000, 0, nodeDatabase, overrides);
                server.setPreBoundServerSocket(socket);
                cluster.servers.add(server);
                cluster.ports.add(port);
                Thread thread = new Thread(server::start, "shard-node-" + i);
                cluster.threads.add(thread);
                thread.start();
                waitForCondition(() -> cluster.listening(port), Duration.ofSeconds(20));
            }
            return cluster;
        } catch (Exception e) {
            cluster.close();
            throw e;
        }
    }

    public Database coordinator() {
        return coordinator;
    }

    public Database nodeDatabase(int node) {
        return nodeDatabases.get(node);
    }

    public int port(int node) {
        return ports.get(node);
    }

    public String nodeSpec() {
        List<String> endpoints = new ArrayList<>();
        for (int port : ports) {
            endpoints.add("localhost:" + port);
        }
        return String.join(",", endpoints);
    }

    Object queryNode(int node, String sql) {
        DatabaseClient client = new DatabaseClient("localhost", ports.get(node));
        try {
            client.connect();
            return client.executeQuery(sql);
        } finally {
            client.disconnect();
        }
    }

    long countOnNode(int node, String physicalTable) {
        Object result = queryNode(node, "SELECT COUNT(*) AS n FROM " + physicalTable);
        @SuppressWarnings("unchecked")
        List<Object> rows = (List<Object>) result;
        if (rows.isEmpty()) {
            return 0L;
        }
        @SuppressWarnings("unchecked")
        Object value = ((java.util.Map<String, Object>) rows.get(0)).get("n");
        return value instanceof Number number ? number.longValue() : 0L;
    }

    public void stopNode(int node) {
        DatabaseServer server = servers.get(node);
        try {
            server.stop();
        } catch (RuntimeException ignored) {
            // intentionally empty: best-effort stop during test node shutdown
        }
        threads.get(node).interrupt();
    }

    Database restartCoordinator() {
        coordinator.close();
        coordinator = new Database(root.resolve("coordinator").toString());
        return coordinator;
    }

    Path coordinatorLogPath() {
        return root.resolve("coordinator").resolve("2pc-coordinator.log");
    }

    void prepare(int node, String gid, String sql) {
        DatabaseClient client = new DatabaseClient("localhost", ports.get(node));
        try {
            client.connect();
            client.executeQuery("BEGIN TRANSACTION");
            client.executeQuery(sql);
            client.executeQuery("PREPARE TRANSACTION '" + gid + "'");
        } finally {
            client.disconnect();
        }
    }

    private boolean listening(int port) {
        try (Socket socket = new Socket("localhost", port)) {
            return socket.isConnected();
        } catch (IOException e) {
            return false;
        }
    }

    @Override
    public void close() {
        for (DatabaseServer server : servers) {
            try {
                server.stop();
            } catch (RuntimeException ignored) {
                // intentionally empty: best-effort stop of remaining test servers
            }
        }
        for (Thread thread : threads) {
            thread.interrupt();
        }
        for (Database database : nodeDatabases) {
            database.close();
        }
        coordinator.close();
    }
}
