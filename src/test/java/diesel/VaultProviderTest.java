package diesel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import diesel.security.tde.TdeCipher;
import diesel.security.tde.VaultHttpClient;
import diesel.security.tde.VaultMasterKeyProvider;

/** HashiCorp Vault master-key provider acceptance test (prompt4 #124). */
@Tag("storage")
class VaultProviderTest {

    private static final String PATH = "secret/data/diesel/master-key";
    private static final String FIELD = "key";

    @TempDir
    Path tempDir;

    private HttpServer server;
    private final Map<Integer, byte[]> versions = new ConcurrentHashMap<>();
    private final AtomicInteger readCalls = new AtomicInteger();
    private final AtomicInteger writeCalls = new AtomicInteger();
    private volatile int currentVersion;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void fetchCachesAndEncryptsDecrypts() throws Exception {
        VaultMasterKeyProvider provider = provider();
        byte[] key = provider.getMasterKey();
        assertNotNull(key);
        assertEquals(32, key.length);
        assertEquals(1, writeCalls.get(), "first start writes one KV version");
        assertArrayEquals(key, provider.getMasterKey());
        assertEquals(0, readCalls.get(), "the key must be cached in memory");

        byte[] iv = new byte[12];
        TdeCipher cipher = new TdeCipher(key);
        byte[] sealed = cipher.encrypt("vault-secret".getBytes(StandardCharsets.UTF_8), iv);
        assertArrayEquals("vault-secret".getBytes(StandardCharsets.UTF_8), cipher.decrypt(sealed, iv));

        VaultMasterKeyProvider reopened = VaultMasterKeyProvider.open(transport(), PATH, FIELD, state());
        assertArrayEquals(key, reopened.getMasterKey());
        assertEquals(1, readCalls.get(), "restart must read the persisted KV version");
    }

    @Test
    void rotationWritesNewVersionAndReopenUsesIt() throws Exception {
        VaultMasterKeyProvider provider = provider();
        byte[] oldKey = provider.getMasterKey();

        byte[] newKey = provider.generateMasterKey();
        assertArrayEquals(newKey, provider.getMasterKey());
        assertArrayEquals(oldKey, provider.getPreviousMasterKey());
        assertEquals(2, currentVersion);
        assertEquals(2, writeCalls.get());

        provider.commitRotation();
        assertNull(provider.getPreviousMasterKey());

        VaultMasterKeyProvider reopened = VaultMasterKeyProvider.open(transport(), PATH, FIELD, state());
        assertArrayEquals(newKey, reopened.getMasterKey());
    }

    private Path state() {
        return tempDir.resolve("vault.state");
    }

    private VaultMasterKeyProvider provider() throws IOException {
        return VaultMasterKeyProvider.openOrCreate(transport(), PATH, FIELD, state());
    }

    private VaultHttpClient transport() {
        return new VaultHttpClient("http://127.0.0.1:" + server.getAddress().getPort(), "test-token");
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            JsonObject response = new JsonObject();
            int status = 200;
            if ("GET".equals(exchange.getRequestMethod())) {
                readCalls.incrementAndGet();
                String query = exchange.getRequestURI().getQuery();
                int version = query == null || !query.startsWith("version=")
                        ? currentVersion : Integer.parseInt(query.substring(8));
                returnJson(exchange, vaultData(version));
                return;
            } else if ("POST".equals(exchange.getRequestMethod())) {
                writeCalls.incrementAndGet();
                byte[] requestBytes;
                try (InputStream in = exchange.getRequestBody()) {
                    requestBytes = in.readAllBytes();
                }
                JsonObject request = JsonParser.parseString(new String(requestBytes, StandardCharsets.UTF_8))
                        .getAsJsonObject();
                String encoded = request.getAsJsonObject("data").get(FIELD).getAsString();
                int version = ++currentVersion;
                versions.put(version, Base64.getDecoder().decode(encoded));
                JsonObject data = new JsonObject();
                data.addProperty("version", version);
                response.add("data", data);
            } else {
                status = 405;
            }
            byte[] body = response.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
        } finally {
            exchange.close();
        }
    }

    private static void returnJson(HttpExchange exchange, JsonObject json) throws IOException {
        byte[] body = json.toString().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
        exchange.getResponseBody().write(body);
    }

    private JsonObject vaultData(int version) {
        byte[] key = versions.get(version);
        JsonObject secret = new JsonObject();
        if (key != null) {
            secret.addProperty(FIELD, Base64.getEncoder().encodeToString(key));
        }
        JsonObject metadata = new JsonObject();
        metadata.addProperty("version", version);
        JsonObject data = new JsonObject();
        data.add("data", secret);
        data.add("metadata", metadata);
        JsonObject wrapper = new JsonObject();
        wrapper.add("data", data);
        return wrapper;
    }
}
