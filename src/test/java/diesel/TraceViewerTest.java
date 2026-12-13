package diesel;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import diesel.observability.AdminApi;
import diesel.observability.AdminApiHandler;
import diesel.observability.MetricsHttpServer;
import diesel.observability.MetricsRegistry;
import diesel.observability.TraceStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Lightweight MDC trace-id viewer over the admin API (prompt4 #144). */
@Tag("network")
class TraceViewerTest {

    private TraceStore traceStore;
    private MetricsHttpServer server;

    @BeforeEach
    void setUp() {
        traceStore = new TraceStore();
        server = new MetricsHttpServer("127.0.0.1", 0, null, new StubAdminApi(),
                new MetricsRegistry(), traceStore);
        assertTrue(server.start());
    }

    @AfterEach
    void tearDown() {
        server.stop();
    }

    @Test
    void recordsTraceIdForAdminRequests() throws IOException {
        assertEquals(200, AdminHttp.request(server.getPort(), "GET",
                AdminApiHandler.METRICS_PATH, null, null).status());
        assertEquals(404, AdminHttp.request(server.getPort(), "GET",
                AdminApiHandler.API_PATH + "/missing", null, null).status());

        JsonObject body = AdminHttp.request(server.getPort(), "GET",
                AdminApiHandler.TRACES_PATH, null, null).body();
        // The /api/traces request itself is recorded after its response is sent.
        assertEquals(2, body.get("count").getAsInt());
        JsonArray traces = body.getAsJsonArray("traces");
        assertEquals(2, traces.size());
        JsonObject first = traces.get(0).getAsJsonObject();
        assertFalse(first.get("traceId").getAsString().isBlank());
        assertEquals("GET", first.get("method").getAsString());
        assertEquals(AdminApiHandler.API_PATH + "/missing", first.get("path").getAsString());
        assertEquals(404, first.get("status").getAsInt());
        assertTrue(first.get("durationMs").getAsDouble() >= 0.0);

        JsonObject metricsTrace = traces.get(1).getAsJsonObject();
        assertEquals(AdminApiHandler.METRICS_PATH, metricsTrace.get("path").getAsString());
        assertEquals(200, metricsTrace.get("status").getAsInt());

        JsonObject later = AdminHttp.request(server.getPort(), "GET",
                AdminApiHandler.TRACES_PATH, null, null).body();
        assertEquals(3, later.get("count").getAsInt());
        assertEquals(AdminApiHandler.TRACES_PATH,
                later.getAsJsonArray("traces").get(0).getAsJsonObject().get("path").getAsString());
        assertTrue(traceStore.snapshot().get("count").getAsInt() >= 3);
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
