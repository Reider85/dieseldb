package diesel.security.tde;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Locale;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

/**
 * AWS KMS data-key client speaking the JSON protocol over JDK HttpClient
 * (prompt4 #124). Requests are SigV4-signed when credentials are available in
 * {@code AWS_ACCESS_KEY_ID}/{@code AWS_SECRET_ACCESS_KEY} (or the matching
 * {@code tde.kms.access.key}/{@code tde.kms.secret.key} system properties).
 * Unsigned requests are allowed so a local KMS-compatible mock can be used.
 */
public final class KmsHttpClient implements KmsTransport {

    private static final DateTimeFormatter AMZ_DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final String SERVICE = "kms";
    private static final String CONTENT_TYPE = "application/x-amz-json-1.1";

    private final URI endpoint;
    private final String region;
    private final HttpClient client;

    public KmsHttpClient(String endpoint, String region) {
        this.endpoint = URI.create(endpoint);
        this.region = region;
        this.client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    @Override
    public DataKey generateDataKey(String keyId) throws IOException {
        JsonObject body = new JsonObject();
        body.addProperty("KeyId", keyId);
        body.addProperty("KeySpec", "AES_256");
        JsonObject response = post("TrentService.GenerateDataKey", body.toString());
        byte[] plaintext = decodeField(response, "Plaintext");
        byte[] blob = decodeField(response, "CiphertextBlob");
        if (plaintext.length != 32 || blob.length == 0) {
            throw new IOException("Malformed GenerateDataKey response");
        }
        return new DataKey(plaintext, blob);
    }

    @Override
    public byte[] decryptDataKey(String keyId, byte[] encryptedBlob) throws IOException {
        JsonObject body = new JsonObject();
        body.addProperty("CiphertextBlob", Base64.getEncoder().encodeToString(encryptedBlob));
        if (keyId != null && !keyId.isEmpty()) {
            body.addProperty("KeyId", keyId);
        }
        JsonObject response = post("TrentService.Decrypt", body.toString());
        byte[] plaintext = decodeField(response, "Plaintext");
        if (plaintext.length != 32) {
            throw new IOException("Malformed Decrypt response");
        }
        return plaintext;
    }

    private JsonObject post(String target, String body) throws IOException {
        HttpRequest.Builder request = HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", CONTENT_TYPE)
                .header("X-Amz-Target", target)
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));

        String accessKey = firstNonBlank(System.getProperty("tde.kms.access.key"), System.getenv("AWS_ACCESS_KEY_ID"));
        String secretKey = firstNonBlank(System.getProperty("tde.kms.secret.key"), System.getenv("AWS_SECRET_ACCESS_KEY"));
        String amzDate = AMZ_DATE.format(Instant.now());
        request.header("X-Amz-Date", amzDate);
        if (accessKey != null && secretKey != null) {
            request.header("Authorization", sign(accessKey, secretKey, target, body, amzDate));
        }

        try {
            HttpResponse<String> response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IOException("KMS " + target + " failed with HTTP " + response.statusCode()
                        + ": " + snippet(response.body()));
            }
            return JsonParser.parseString(response.body()).getAsJsonObject();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("KMS request interrupted", e);
        }
    }

    private String sign(String accessKey, String secretKey, String target, String body, String amzDate) {
        String dateStamp = amzDate.substring(0, 8);
        String scope = dateStamp + "/" + region + "/" + SERVICE + "/aws4_request";
        String host = endpoint.getHost() + (endpoint.getPort() > 0 ? ":" + endpoint.getPort() : "");
        String canonicalUri = endpoint.getRawPath() == null || endpoint.getRawPath().isEmpty()
                ? "/" : endpoint.getRawPath();
        String canonicalHeaders = "host:" + host + "\n"
                + "x-amz-date:" + amzDate + "\n"
                + "x-amz-target:" + target + "\n";
        String signedHeaders = "host;x-amz-date;x-amz-target";
        String canonicalRequest = "POST\n" + canonicalUri + "\n\n" + canonicalHeaders + "\n"
                + signedHeaders + "\n" + sha256Hex(body.getBytes(StandardCharsets.UTF_8));
        String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n"
                + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));
        byte[] signingKey = hmac(hmac(hmac(hmac(
                ("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), dateStamp), region), SERVICE), "aws4_request");
        String signature = hex(hmac(signingKey, stringToSign));
        return "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + scope
                + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature;
    }

    private static byte[] decodeField(JsonObject response, String field) throws IOException {
        if (!response.has(field) || response.get(field).isJsonNull()) {
            throw new IOException("KMS response is missing " + field);
        }
        try {
            return Base64.getDecoder().decode(response.get(field).getAsString());
        } catch (IllegalArgumentException e) {
            throw new IOException("KMS response has invalid base64 in " + field, e);
        }
    }

    private static byte[] hmac(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return hex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(String.format(Locale.ROOT, "%02x", b & 0xff));
        }
        return sb.toString();
    }

    private static String snippet(String body) {
        return body == null ? "" : body.substring(0, Math.min(256, body.length()));
    }

    private static String firstNonBlank(String a, String b) {
        if (a != null && !a.isBlank()) {
            return a;
        }
        return b != null && !b.isBlank() ? b : null;
    }
}
