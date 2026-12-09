package diesel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

import diesel.security.tde.KmsHttpClient;
import diesel.security.tde.KmsMasterKeyProvider;
import diesel.security.tde.TdeCipher;

/** External AWS KMS master-key provider acceptance test (prompt4 #124). */
@Tag("storage")
class KmsProviderTest {

    private static final String KEY_ID = "alias/diesel-test";

    @TempDir
    Path tempDir;

    private HttpServer server;
    private final Map<String, byte[]> keys = new ConcurrentHashMap<>();
    private final AtomicInteger generateCalls = new AtomicInteger();
    private final AtomicInteger decryptCalls = new AtomicInteger();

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
        KmsHttpClient transport = transport();
        Path state = tempDir.resolve("kms.state");
        KmsMasterKeyProvider provider = KmsMasterKeyProvider.openOrCreate(transport, KEY_ID, state);

        byte[] key = provider.getMasterKey();
        assertEquals(32, key.length);
        assertEquals(1, generateCalls.get(), "the master key must be fetched once and cached");
        assertArrayEquals(key, provider.getMasterKey());
        assertEquals(1, generateCalls.get());

        byte[] iv = new byte[12];
        TdeCipher cipher = new TdeCipher(key);
        byte[] sealed = cipher.encrypt("secret".getBytes(StandardCharsets.UTF_8), iv);
        assertArrayEquals("secret".getBytes(StandardCharsets.UTF_8), cipher.decrypt(sealed, iv));

        KmsMasterKeyProvider reopened = KmsMasterKeyProvider.open(transport, KEY_ID, state);
        assertArrayEquals(key, reopened.getMasterKey());
        assertEquals(1, decryptCalls.get(), "restart must decrypt the persisted KMS blob");
    }

    @Test
    void rotationFetchesSuccessorAndReopenUsesIt() throws Exception {
        KmsHttpClient transport = transport();
        Path state = tempDir.resolve("kms.state");
        KmsMasterKeyProvider provider = KmsMasterKeyProvider.openOrCreate(transport, KEY_ID, state);
        byte[] oldKey = provider.getMasterKey();

        byte[] newKey = provider.generateMasterKey();
        assertNotNull(newKey);
        assertArrayEquals(newKey, provider.getMasterKey());
        assertArrayEquals(oldKey, provider.getPreviousMasterKey());
        assertEquals(2, generateCalls.get());

        provider.commitRotation();
        assertNull(provider.getPreviousMasterKey());

        KmsMasterKeyProvider reopened = KmsMasterKeyProvider.open(transport, KEY_ID, state);
        assertArrayEquals(newKey, reopened.getMasterKey());
        assertTrue(generateCalls.get() >= 2);
    }

    private KmsHttpClient transport() {
        return new KmsHttpClient("http://127.0.0.1:" + server.getAddress().getPort(), "us-east-1");
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            String target = exchange.getRequestHeaders().getFirst("X-Amz-Target");
            byte[] requestBytes;
            try (InputStream in = exchange.getRequestBody()) {
                requestBytes = in.readAllBytes();
            }
            JsonObject request = JsonParser.parseString(new String(requestBytes, StandardCharsets.UTF_8))
                    .getAsJsonObject();
            JsonObject response = new JsonObject();
            int status = 200;
            if ("TrentService.GenerateDataKey".equals(target)) {
                int n = generateCalls.incrementAndGet();
                byte[] key = new byte[32];
                for (int i = 0; i < key.length; i++) {
                    key[i] = (byte) (n + i);
                }
                String blob = "blob-" + n;
                keys.put(blob, key);
                response.addProperty("Plaintext", encode(key));
                response.addProperty("CiphertextBlob", encode(blob.getBytes(StandardCharsets.US_ASCII)));
            } else if ("TrentService.Decrypt".equals(target)) {
                decryptCalls.incrementAndGet();
                String blob = new String(Base64.getDecoder()
                        .decode(request.get("CiphertextBlob").getAsString()), StandardCharsets.US_ASCII);
                response.addProperty("Plaintext", encode(keys.get(blob)));
            } else {
                status = 400;
                response.addProperty("error", "unexpected target " + target);
            }
            byte[] body = response.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/x-amz-json-1.1");
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
        } finally {
            exchange.close();
        }
    }

    private static String encode(byte[] bytes) {
        return Base64.getEncoder().encodeToString(bytes);
    }
}
