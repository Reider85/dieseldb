package diesel.observability;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import diesel.logging.DieselTraceContext;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

public final class AdminApiHandler implements HttpHandler {


    private static final String ERROR_KEY = "error";
    private static final String LOGIN_SUFFIX = "/login";

    public static final String API_PATH = "/api";
    public static final String METRICS_PATH = API_PATH + "/metrics";
    public static final String LOGIN_PATH = API_PATH + LOGIN_SUFFIX;
    public static final String LOGOUT_PATH = API_PATH + "/logout";
    public static final String TABLES_PATH = API_PATH + "/tables";
    public static final String SCHEMA_PATH = API_PATH + "/schema";
    public static final String QUERY_PATH = API_PATH + "/query";
    public static final String EXPLAIN_PATH = API_PATH + "/explain";
    public static final String HISTORY_PATH = API_PATH + "/history";
    public static final String USERS_PATH = API_PATH + "/users";
    public static final String ROLES_PATH = API_PATH + "/roles";
    public static final String BACKUP_PATH = API_PATH + "/backup";
    public static final String BULK_STATUS_PATH = API_PATH + "/bulk/status";
    public static final String REPLICATION_PATH = API_PATH + "/replication";
    public static final String TRACES_PATH = API_PATH + "/traces";

    private static final Gson GSON = new Gson();
    private static final ThreadLocal<Integer> LAST_STATUS = new ThreadLocal<>();

    private final AdminApi api;
    private final MetricsRegistry registry;
    private final long startNanos;
    private final TraceStore traceStore;

    public AdminApiHandler(AdminApi api, MetricsRegistry registry, long startNanos) {
        this(api, registry, startNanos, new TraceStore());
    }

    public AdminApiHandler(AdminApi api, MetricsRegistry registry, long startNanos,
                           TraceStore traceStore) {
        this.api = api;
        this.registry = registry;
        this.startNanos = startNanos;
        this.traceStore = traceStore == null ? new TraceStore() : traceStore;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod().toUpperCase(Locale.ROOT);
        String path = exchange.getRequestURI().getPath();
        String traceId = DieselTraceContext.ensureTraceId();
        long requestStartNanos = System.nanoTime();
        try {
            switch (path) {
                case METRICS_PATH -> handleMetrics(exchange, method);
                case LOGIN_PATH -> login(exchange, method);
                case LOGOUT_PATH -> handleLogout(exchange, method);
                case TABLES_PATH -> handleTables(exchange, method);
                case SCHEMA_PATH -> handleSchema(exchange, method);
                case QUERY_PATH -> handleQuery(exchange, method);
                case EXPLAIN_PATH -> handleExplain(exchange, method);
                case HISTORY_PATH -> handleHistory(exchange, method);
                case USERS_PATH -> handleUsers(exchange, method);
                case ROLES_PATH -> handleRoles(exchange, method);
                case BACKUP_PATH -> handleBackup(exchange, method);
                case BULK_STATUS_PATH -> handleBulkStatus(exchange, method);
                case REPLICATION_PATH -> handleReplication(exchange, method);
                case TRACES_PATH -> handleTraces(exchange, method);
                default -> send(exchange, 404, error("Unknown API path: " + path, null));
            }
        } catch (RuntimeException e) {
            send(exchange, 500, error("Internal Server Error", null));
        } finally {
            Integer status = LAST_STATUS.get();
            double durationMs = (System.nanoTime() - requestStartNanos) / 1_000_000.0;
            traceStore.recordTrace(traceId, method, path, status == null ? 0 : status, durationMs);
            LAST_STATUS.remove();
            DieselTraceContext.clear();
            exchange.close();
        }
    }

    private void handleMetrics(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "GET")) {
            return;
        }
        send(exchange, 200, metrics());
    }

    private void login(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "POST")) {
            return;
        }
        String body = readBody(exchange);
        JsonObject session = api.login(field(body, "username"), field(body, "password"));
        if (session == null) {
            send(exchange, 401, error("Invalid credentials", LOGIN_SUFFIX));
            return;
        }
        send(exchange, 200, session);
    }

    private void handleLogout(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "POST")) {
            return;
        }
        api.logout(token(exchange));
        send(exchange, 200, result(true));
    }

    private void handleTables(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "GET")) {
            return;
        }
        AdminApi.Access access = api.check(token(exchange), null);
        if (!authorize(exchange, access)) {
            return;
        }
        JsonObject body = new JsonObject();
        body.add("tables", api.tables());
        send(exchange, 200, body);
    }

    private void handleSchema(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "GET")) {
            return;
        }
        String table = queryParam(exchange, "table");
        if (table == null || table.isBlank()) {
            send(exchange, 400, error("Missing table parameter", null));
            return;
        }
        AdminApi.Access access = api.check(token(exchange), table);
        if (!authorize(exchange, access)) {
            return;
        }
        JsonObject schema = api.schema(table);
        if (schema == null) {
            send(exchange, 404, error("Table not found: " + table, null));
            return;
        }
        send(exchange, 200, schema);
    }

    private void handleQuery(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "POST")) {
            return;
        }
        String token = token(exchange);
        if (!authorize(exchange, api.check(token, null))) {
            return;
        }
        JsonObject body = api.query(token, field(readBody(exchange), "sql"));
        send(exchange, body.has(ERROR_KEY) ? 400 : 200, body);
    }

    private void handleExplain(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "POST")) {
            return;
        }
        String token = token(exchange);
        if (!authorize(exchange, api.check(token, null))) {
            return;
        }
        JsonObject body = api.explain(token, field(readBody(exchange), "sql"));
        send(exchange, body.has(ERROR_KEY) ? 400 : 200, body);
    }

    private void handleHistory(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "GET")) {
            return;
        }
        String token = token(exchange);
        if (!authorize(exchange, api.check(token, null))) {
            return;
        }
        JsonObject body = api.history(token);
        send(exchange, body.has(ERROR_KEY) ? 401 : 200, body);
    }

    private void handleUsers(HttpExchange exchange, String method) throws IOException {
        if (requireAdmin(exchange, method, "GET", "POST", "DELETE") == null) {
            return;
        }
        String token = token(exchange);
        if (method.equals("GET")) {
            send(exchange, 200, api.users());
            return;
        }
        String body = readBody(exchange);
        JsonObject result = method.equals("POST")
                ? api.createUser(token, field(body, "name"), field(body, "password"),
                        field(body, "roles"))
                : api.deleteUser(token, queryParam(exchange, "name"));
        send(exchange, result.has(ERROR_KEY) ? 400 : 200, result);
    }

    private void handleRoles(HttpExchange exchange, String method) throws IOException {
        String allowed = requireAdmin(exchange, method, "GET", "POST", "DELETE");
        if (allowed == null) {
            return;
        }
        String token = token(exchange);
        if (allowed.equals("GET")) {
            send(exchange, 200, api.users());
            return;
        }
        JsonObject result = allowed.equals("POST")
                ? api.createRole(token, field(readBody(exchange), "name"))
                : api.deleteRole(token, queryParam(exchange, "name"));
        send(exchange, result.has(ERROR_KEY) ? 400 : 200, result);
    }

    private void handleBackup(HttpExchange exchange, String method) throws IOException {
        String allowed = requireAdmin(exchange, method, "GET", "POST");
        if (allowed == null) {
            return;
        }
        String token = token(exchange);
        JsonObject result = allowed.equals("GET")
                ? api.backupStatus(token)
                : api.backupStart(token, field(readBody(exchange), "dir"));
        send(exchange, result.has(ERROR_KEY) ? 400 : 200, result);
    }

    private void handleBulkStatus(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "GET")) {
            return;
        }
        String token = token(exchange);
        if (!authorize(exchange, api.check(token, null))) {
            return;
        }
        JsonObject body = api.bulkStatus(token);
        send(exchange, body.has(ERROR_KEY) ? 401 : 200, body);
    }

    private void handleReplication(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "GET")) {
            return;
        }
        String token = token(exchange);
        if (!authorize(exchange, api.check(token, null))) {
            return;
        }
        send(exchange, 200, api.replication(token));
    }

    private void handleTraces(HttpExchange exchange, String method) throws IOException {
        if (!requireMethod(exchange, method, "GET")) {
            return;
        }
        String token = token(exchange);
        if (!authorize(exchange, api.check(token, null))) {
            return;
        }
        send(exchange, 200, traceStore.snapshot());
    }

    private String requireAdmin(HttpExchange exchange, String method, String... allowed)
            throws IOException {
        for (String candidate : allowed) {
            if (!method.equals(candidate)) {
                continue;
            }
            if (!authorize(exchange, api.check(token(exchange), "DIESEL_USERS"))) {
                return null;
            }
            return method;
        }
        exchange.getResponseHeaders().set("Allow", String.join(", ", allowed));
        send(exchange, 405, error("Method Not Allowed", null));
        return null;
    }

    private boolean authorize(HttpExchange exchange, AdminApi.Access access) throws IOException {
        if (access == AdminApi.Access.OK) {
            return true;
        }
        if (access == AdminApi.Access.UNAUTHENTICATED) {
            send(exchange, 401, error("Authentication required", LOGIN_SUFFIX));
        } else {
            send(exchange, 403, error("Access denied", null));
        }
        return false;
    }

    private JsonObject metrics() {
        long queries = 0;
        for (Counter counter : registry.counters()) {
            if (MetricsRegistry.QUERIES_TOTAL.equals(counter.getName())) {
                queries += counter.get();
            }
        }
        long elapsedSeconds = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000_000L);
        Gauge connections = registry.getGauge(MetricsRegistry.CONNECTIONS_ACTIVE);

        JsonObject latency = new JsonObject();
        latency.addProperty("p50Ms", percentile(MetricsRegistry.QUERY_DURATION_SECONDS, 0.50) * 1000.0);
        latency.addProperty("p99Ms", percentile(MetricsRegistry.QUERY_DURATION_SECONDS, 0.99) * 1000.0);

        JsonObject body = new JsonObject();
        body.addProperty("queriesTotal", queries);
        body.addProperty("qps", queries / (double) elapsedSeconds);
        body.add("latency", latency);
        body.addProperty("activeConnections", connections == null ? 0.0 : connections.getValue());
        body.addProperty("uptimeSeconds", elapsedSeconds);
        return body;
    }

    private double percentile(String metricName, double quantile) {
        double[] bounds = Histogram.boundaries();
        long[] counts = new long[bounds.length + 1];
        long total = 0;
        for (Histogram histogram : registry.histograms()) {
            if (!metricName.equals(histogram.getName())) {
                continue;
            }
            accumulateBuckets(counts, histogram.bucketCounts());
            total += histogram.count();
        }
        if (total == 0) {
            return 0.0;
        }
        long rank = (long) Math.ceil(quantile * total);
        return interpolatePercentile(bounds, counts, rank);
    }

    private static void accumulateBuckets(long[] counts, long[] buckets) {
        for (int i = 0; i < counts.length; i++) {
            counts[i] += buckets[i];
        }
    }

    private static double interpolatePercentile(double[] bounds, long[] counts, long rank) {
        long cumulative = 0;
        for (int i = 0; i < counts.length; i++) {
            if (counts[i] == 0) {
                continue;
            }
            cumulative += counts[i];
            if (cumulative >= rank) {
                return percentileInBucket(bounds, counts, rank, cumulative, i);
            }
        }
        return 0.0;
    }

    private static double percentileInBucket(double[] bounds, long[] counts, long rank,
                                             long cumulative, int bucket) {
        double lower = bucket == 0 ? 0.0 : bounds[bucket - 1];
        double upper = bucket < bounds.length ? bounds[bucket] : bounds[bounds.length - 1];
        double within = (rank - (cumulative - counts[bucket])) / (double) counts[bucket];
        return lower + within * (upper - lower);
    }

    private static String readBody(HttpExchange exchange) throws IOException {
        return new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
    }

    private static JsonObject result(boolean ok) {
        JsonObject body = new JsonObject();
        body.addProperty("ok", ok);
        return body;
    }

    private static JsonObject error(String message, String redirectTo) {
        JsonObject body = new JsonObject();
        body.addProperty(ERROR_KEY, message);
        if (redirectTo != null) {
            body.addProperty("redirectTo", redirectTo);
        }
        return body;
    }

    private static boolean requireMethod(HttpExchange exchange, String method, String expected)
            throws IOException {
        if (method.equals(expected)) {
            return true;
        }
        exchange.getResponseHeaders().set("Allow", expected);
        send(exchange, 405, error("Method Not Allowed", null));
        return false;
    }

    private static String token(HttpExchange exchange) {
        String header = exchange.getRequestHeaders().getFirst("Authorization");
        if (header != null && header.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return header.substring(7).trim();
        }
        return null;
    }

    private static String queryParam(HttpExchange exchange, String name) {
        String raw = exchange.getRequestURI().getRawQuery();
        if (raw == null) {
            return null;
        }
        for (String pair : raw.split("&")) {
            String[] parts = pair.split("=", 2);
            if (parts.length == 2 && parts[0].equals(name)) {
                return URLDecoder.decode(parts[1], StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private static String field(String body, String name) {
        try {
            JsonElement parsed = JsonParser.parseString(body);
            if (parsed.isJsonObject()) {
                JsonElement value = parsed.getAsJsonObject().get(name);
                if (value != null && !value.isJsonNull()) {
                    return value.getAsString();
                }
            }
        } catch (RuntimeException ignored) {
            // intentionally empty: not JSON, fall back to form-urlencoded parsing
        }
        for (String pair : body.split("&")) {
            String[] parts = pair.split("=", 2);
            if (parts.length == 2 && parts[0].equals(name)) {
                return URLDecoder.decode(parts[1], StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private static void send(HttpExchange exchange, int status, JsonElement body) throws IOException {
        byte[] bytes = GSON.toJson(body).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        LAST_STATUS.set(status);
    }
}
