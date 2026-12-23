package diesel.security.tde;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

/** Vault KV v2 client over JDK HttpClient (prompt4 #124). */
public final class VaultHttpClient implements VaultTransport {

    private static final String VERSION_FIELD = "version";

    private final String addr;
    private final String token;
    private final HttpClient client;

    public VaultHttpClient(String addr, String token) {
        this.addr = addr.endsWith("/") ? addr.substring(0, addr.length() - 1) : addr;
        this.token = token;
        this.client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    @Override
    public VaultKey read(String path, Integer version, String field) throws IOException {
        String url = addr + "/v1/" + path + (version == null ? "" : "?version=" + version);
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(15))
                .GET();
        applyToken(request);
        JsonObject response = send(request);
        if (!response.has("data") || !response.get("data").isJsonObject()) {
            throw new IOException("Vault response has no data object");
        }
        JsonObject data = response.get("data").getAsJsonObject();
        JsonObject secret = data;
        int versionRead = version == null ? 1 : version;
        if (data.has("data") && data.get("data").isJsonObject()) {
            secret = data.get("data").getAsJsonObject();
            JsonElement metadata = data.get("metadata");
            if (metadata != null && metadata.isJsonObject()
                    && metadata.getAsJsonObject().has(VERSION_FIELD)) {
                versionRead = metadata.getAsJsonObject().get(VERSION_FIELD).getAsInt();
            }
        }
        JsonElement encoded = secret.get(field);
        if (encoded == null || encoded.isJsonNull()) {
            throw new IOException("Vault secret has no field '" + field + "'");
        }
        try {
            return new VaultKey(Base64.getDecoder().decode(encoded.getAsString()), versionRead);
        } catch (IllegalArgumentException e) {
            throw new IOException("Vault secret field '" + field + "' is not valid base64", e);
        }
    }

    @Override
    public int write(String path, String field, byte[] key) throws IOException {
        JsonObject data = new JsonObject();
        data.addProperty(field, Base64.getEncoder().encodeToString(key));
        JsonObject payload = new JsonObject();
        payload.add("data", data);
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(addr + "/v1/" + path))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(payload.toString(), StandardCharsets.UTF_8));
        applyToken(request);
        JsonObject response = send(request);
        JsonElement dataElement = response.get("data");
        if (dataElement != null && dataElement.isJsonObject()
                && dataElement.getAsJsonObject().has(VERSION_FIELD)) {
            return dataElement.getAsJsonObject().get(VERSION_FIELD).getAsInt();
        }
        return 1;
    }

    private void applyToken(HttpRequest.Builder request) {
        if (token != null && !token.isEmpty()) {
            request.header("X-Vault-Token", token);
        }
    }

    private JsonObject send(HttpRequest.Builder builder) throws IOException {
        try {
            HttpResponse<String> response = client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IOException("Vault request failed with HTTP " + response.statusCode()
                        + ": " + (response.body() == null ? ""
                        : response.body().substring(0, Math.min(256, response.body().length()))));
            }
            return JsonParser.parseString(response.body()).getAsJsonObject();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Vault request interrupted", e);
        }
    }
}
