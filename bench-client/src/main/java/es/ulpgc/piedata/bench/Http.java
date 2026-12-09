package es.ulpgc.piedata.bench;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;

/** The HTTP calls of the client: one shared {@link HttpClient}, statuses -1 / -2 for failures. */
final class Http {

    static final String REQUEST_ID = "X-Request-ID";
    static final String SERVED_BY = "X-Served-By";
    static final String INDEX_VERSION = "X-Index-Version";

    /** No answer: connection refused, reset, ... */
    static final int NETWORK_ERROR = -1;
    /** No answer within the request timeout. */
    static final int TIMEOUT = -2;

    /** One answer; {@code servedBy} and {@code indexVersion} are null when the header is missing. */
    record Reply(int status, String body, String servedBy, String indexVersion) {

        boolean ok() {
            return status == 200;
        }
    }

    private final HttpClient client;
    private final Duration timeout;

    Http(Duration timeout) {
        this.client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5)).build();
        this.timeout = timeout;
    }

    Reply get(URI uri, String requestId) {
        HttpRequest.Builder b = HttpRequest.newBuilder(uri).timeout(timeout).GET();
        if (requestId != null) {
            b.header(REQUEST_ID, requestId);
        }
        return send(b.build());
    }

    Reply post(URI uri, String requestId) {
        HttpRequest.Builder b = HttpRequest.newBuilder(uri).timeout(timeout)
                .POST(HttpRequest.BodyPublishers.noBody());
        if (requestId != null) {
            b.header(REQUEST_ID, requestId);
        }
        return send(b.build());
    }

    private Reply send(HttpRequest req) {
        try {
            HttpResponse<String> r = client.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            return new Reply(r.statusCode(), r.body(), r.headers().firstValue(SERVED_BY).orElse(null),
                    r.headers().firstValue(INDEX_VERSION).orElse(null));
        } catch (HttpTimeoutException e) {
            return new Reply(TIMEOUT, "", null, null);
        } catch (IOException e) {
            return new Reply(NETWORK_ERROR, "", null, null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Reply(NETWORK_ERROR, "", null, null);
        }
    }

    static String sha256(String body) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(body.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
