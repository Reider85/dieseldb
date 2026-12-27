package diesel.observability;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Bounded in-memory ring of recent request trace ids (prompt4 #144).
 *
 * <p>This is a lightweight viewer over DieselDB's existing MDC trace-id
 * correlation ({@code DieselTraceContext}), not a full OpenTelemetry
 * implementation: each entry is one request/root span with its duration.
 */
public final class TraceStore {

    private static final int LIMIT = 200;

    private final Deque<JsonObject> traces = new ArrayDeque<>();

    public synchronized void recordTrace(String traceId, String method, String path,
                                    int status, double durationMs) {
        JsonObject entry = new JsonObject();
        entry.addProperty("traceId", traceId);
        entry.addProperty("method", method);
        entry.addProperty("path", path);
        entry.addProperty("status", status);
        entry.addProperty("durationMs", durationMs);
        entry.addProperty("timestamp", Instant.now().toString());
        if (traces.size() >= LIMIT) {
            traces.removeLast();
        }
        traces.addFirst(entry);
    }

    public synchronized JsonObject snapshot() {
        JsonArray entries = new JsonArray();
        for (JsonObject entry : traces) {
            entries.add(entry.deepCopy());
        }
        JsonObject body = new JsonObject();
        body.add("traces", entries);
        body.addProperty("count", entries.size());
        return body;
    }
}
