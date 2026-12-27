package diesel;

import com.google.gson.JsonObject;
import diesel.observability.AdminApi;
import diesel.observability.AdminApiHandler;
import diesel.observability.Counter;
import diesel.observability.Histogram;
import diesel.observability.MetricsHttpServer;
import diesel.observability.MetricsRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
class DashboardTest {

    private MetricsRegistry registry;
    private MetricsHttpServer server;

    @BeforeEach
    void setUp() {
        registry = new MetricsRegistry();
        server = new MetricsHttpServer("127.0.0.1", 0, null, new StubAdminApi(), registry);
        assertTrue(server.start());
    }

    @AfterEach
    void tearDown() {
        server.stop();
    }

    @Test
    void dashboardShowsQpsLatencyAndActiveConnections() throws IOException {
        Counter counter = registry.counter(MetricsRegistry.QUERIES_TOTAL,
                "type", "SELECT", "status", "ok");
        counter.add(20);
        Histogram histogram = registry.histogram(MetricsRegistry.QUERY_DURATION_SECONDS, "type", "SELECT");
        histogram.recordLatency(0.004);
        histogram.recordLatency(0.006);
        registry.registerGauge(MetricsRegistry.CONNECTIONS_ACTIVE, () -> 7.0);

        AdminHttp.Response response = request("GET", AdminApiHandler.METRICS_PATH, null, null);
        assertEquals(200, response.status());
        JsonObject body = response.body();
        assertEquals(20, body.get("queriesTotal").getAsLong());
        assertTrue(body.get("qps").getAsDouble() > 0.0);
        assertEquals(7.0, body.get("activeConnections").getAsDouble());
        JsonObject latency = body.getAsJsonObject("latency");
        assertNotNull(latency);
        assertTrue(latency.get("p50Ms").getAsDouble() > 0.0);
        assertTrue(latency.get("p99Ms").getAsDouble() >= latency.get("p50Ms").getAsDouble());
    }

    @Test
    void metricsEndpointAllowsOnlyGet() throws IOException {
        assertEquals(405, request("POST", AdminApiHandler.METRICS_PATH, null, null).status());
    }

    private AdminHttp.Response request(String method, String path, String token, String payload)
            throws IOException {
        return AdminHttp.request(server.getPort(), method, path, token, payload);
    }

    private static final class StubAdminApi implements AdminApi {
        @Override
        public JsonObject login(String userName, String password) {
            return null;
        }

        @Override
        public Access check(String token, String tableName) {
            return Access.OK;
        }

        @Override
        public com.google.gson.JsonArray tables() {
            return new com.google.gson.JsonArray();
        }

        @Override
        public JsonObject schema(String tableName) {
            return null;
        }
    }
}
