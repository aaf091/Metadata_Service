package io.github.aaf091.metadata.http;

import io.github.aaf091.metadata.ListResult;
import io.github.aaf091.metadata.MetadataService;
import io.github.aaf091.metadata.MetadataWrite;
import io.github.aaf091.metadata.ObjectId;
import io.github.aaf091.metadata.ObjectMetadata;
import io.github.aaf091.metadata.VersionConflictException;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;

/**
 * HTTP/JSON front end for {@link MetadataService}, built on the JDK's own HTTP
 * server so it needs no dependencies. See the README for the full API.
 *
 * <pre>
 * PUT    /buckets/{bucket}/objects/{key}     write metadata (fields in x-object-* / x-meta-* headers)
 * GET    /buckets/{bucket}/objects/{key}     read metadata
 * HEAD   /buckets/{bucket}/objects/{key}     existence check
 * DELETE /buckets/{bucket}/objects/{key}     delete
 * GET    /buckets/{bucket}?prefix=&amp;start-after=&amp;limit=   list
 * GET    /admin/shards                        object count per shard
 * POST   /admin/shards/{id}                   add a shard
 * DELETE /admin/shards/{id}                   remove a shard
 * POST   /admin/checkpoint                    snapshot data to disk and empty the log
 * GET    /health                              liveness
 * </pre>
 */
public final class HttpApi {

    static final String SIZE = "x-object-size";
    static final String CONTENT_TYPE = "x-object-content-type";
    static final String ETAG = "x-object-etag";
    static final String META_PREFIX = "x-meta-";
    static final String IF_VERSION = "x-if-version";
    static final String VERSION = "x-object-version";

    private final MetadataService svc;
    private final HttpServer server;

    public HttpApi(MetadataService svc, InetSocketAddress addr) throws IOException {
        this.svc = svc;
        this.server = HttpServer.create(addr, 0);
        server.createContext("/", this::handle);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    }

    public void start() { server.start(); }

    public void stop() { server.stop(0); }

    /** The bound port (useful when started on port 0). */
    public int port() { return server.getAddress().getPort(); }

    // ---- dispatch -------------------------------------------------------------

    private void handle(HttpExchange ex) throws IOException {
        try (ex) {
            ex.getRequestBody().readAllBytes(); // drain; bodies are not used
            String path = ex.getRequestURI().getRawPath();
            String method = ex.getRequestMethod();
            try {
                if (path.equals("/health")) {
                    send(ex, 200, "{\"status\":\"ok\"}");
                } else if (path.equals("/admin/checkpoint")) {
                    if (!method.equals("POST")) { methodNotAllowed(ex, "POST"); return; }
                    if (!svc.isPersistent()) {
                        send(ex, 409, Json.error("not_persistent", "server was started without --data-dir"));
                        return;
                    }
                    svc.checkpoint();
                    send(ex, 200, "{\"status\":\"ok\",\"walBytes\":" + svc.walSize() + "}");
                } else if (path.startsWith("/admin/shards")) {
                    admin(ex, method, path);
                } else if (path.startsWith("/buckets/")) {
                    buckets(ex, method, path);
                } else {
                    send(ex, 404, Json.error("not_found", "no route for " + path));
                }
            } catch (VersionConflictException e) {
                ex.getResponseHeaders().set(VERSION, Long.toString(e.actual()));
                send(ex, 412, Json.error("version_conflict", e.getMessage()));
            } catch (IllegalArgumentException e) {
                send(ex, 400, Json.error("bad_request", e.getMessage()));
            } catch (IllegalStateException e) {
                send(ex, 409, Json.error("conflict", e.getMessage()));
            } catch (java.io.UncheckedIOException e) {
                send(ex, 503, Json.error("storage_error", String.valueOf(e.getCause())));
            } catch (RuntimeException e) {
                send(ex, 500, Json.error("internal", String.valueOf(e)));
            }
        }
    }

    private void buckets(HttpExchange ex, String method, String path) throws IOException {
        String rest = path.substring("/buckets/".length());
        int slash = rest.indexOf('/');
        String bucket = decode(slash < 0 ? rest : rest.substring(0, slash));
        if (slash < 0 || rest.substring(slash).equals("/") || rest.substring(slash).equals("/objects")
                || rest.substring(slash).equals("/objects/")) {
            if (!method.equals("GET")) { methodNotAllowed(ex, "GET"); return; }
            list(ex, bucket);
            return;
        }
        String tail = rest.substring(slash + 1);
        if (!tail.startsWith("objects/")) {
            send(ex, 404, Json.error("not_found", "no route for " + path));
            return;
        }
        ObjectId id = new ObjectId(bucket, decode(tail.substring("objects/".length())));
        switch (method) {
            case "GET", "HEAD" -> {
                Optional<ObjectMetadata> m = svc.get(id);
                if (m.isEmpty()) { send(ex, 404, Json.error("not_found", "no such object")); return; }
                ex.getResponseHeaders().set(VERSION, Long.toString(m.get().version()));
                if (method.equals("HEAD")) { ex.sendResponseHeaders(200, -1); return; }
                send(ex, 200, Json.object(m.get()));
            }
            case "PUT" -> {
                ObjectMetadata m = svc.put(id, writeFrom(ex.getRequestHeaders()), expectedVersion(ex, true));
                ex.getResponseHeaders().set(VERSION, Long.toString(m.version()));
                send(ex, m.version() == 1 ? 201 : 200, Json.object(m));
            }
            case "DELETE" -> {
                long expected = expectedVersion(ex, false);
                Optional<ObjectMetadata> m = svc.delete(id, expected);
                if (m.isEmpty()) { send(ex, 404, Json.error("not_found", "no such object")); return; }
                ex.sendResponseHeaders(204, -1);
            }
            default -> methodNotAllowed(ex, "GET, HEAD, PUT, DELETE");
        }
    }

    private void list(HttpExchange ex, String bucket) throws IOException {
        Map<String, String> q = query(ex.getRequestURI().getRawQuery());
        int limit = q.containsKey("limit") ? parseInt(q.get("limit"), "limit") : 100;
        ListResult r = svc.list(bucket, q.get("prefix"), q.get("start-after"), limit);
        send(ex, 200, Json.list(r));
    }

    private void admin(HttpExchange ex, String method, String path) throws IOException {
        String rest = path.substring("/admin/shards".length());
        if (rest.isEmpty() || rest.equals("/")) {
            if (!method.equals("GET")) { methodNotAllowed(ex, "GET"); return; }
            send(ex, 200, Json.intMap(svc.shardSizes()));
            return;
        }
        String shard = decode(rest.substring(1));
        switch (method) {
            case "POST" -> send(ex, 201, "{\"shard\":" + Json.str(shard) + ",\"moved\":" + svc.addShard(shard) + "}");
            case "DELETE" -> send(ex, 200, "{\"shard\":" + Json.str(shard) + ",\"moved\":" + svc.removeShard(shard) + "}");
            default -> methodNotAllowed(ex, "POST, DELETE");
        }
    }

    // ---- request parsing --------------------------------------------------------

    static MetadataWrite writeFrom(Headers h) {
        String size = h.getFirst(SIZE);
        if (size == null) throw new IllegalArgumentException("missing header " + SIZE);
        String type = Optional.ofNullable(h.getFirst(CONTENT_TYPE)).orElse("application/octet-stream");
        String etag = Optional.ofNullable(h.getFirst(ETAG)).orElse("");
        Map<String, String> user = new HashMap<>();
        h.forEach((name, values) -> {
            String n = name.toLowerCase(Locale.ROOT);
            if (n.startsWith(META_PREFIX) && n.length() > META_PREFIX.length() && !values.isEmpty()) {
                user.put(n.substring(META_PREFIX.length()), values.get(0));
            }
        });
        return new MetadataWrite(parseLong(size, SIZE), type, etag, user);
    }

    /** {@code If-None-Match: *} means create-only; {@code x-if-version: N} means compare-and-set. */
    private static long expectedVersion(HttpExchange ex, boolean allowCreateOnly) {
        Headers h = ex.getRequestHeaders();
        String v = h.getFirst(IF_VERSION);
        if (allowCreateOnly && "*".equals(h.getFirst("If-None-Match"))) {
            if (v != null) throw new IllegalArgumentException("use either If-None-Match or " + IF_VERSION);
            return MetadataService.MUST_NOT_EXIST;
        }
        if (v == null) return MetadataService.ANY_VERSION;
        long n = parseLong(v, IF_VERSION);
        if (n < 1) throw new IllegalArgumentException(IF_VERSION + " must be >= 1");
        return n;
    }

    static Map<String, String> query(String raw) {
        Map<String, String> out = new HashMap<>();
        if (raw == null || raw.isEmpty()) return out;
        for (String pair : raw.split("&")) {
            if (pair.isEmpty()) continue;
            int eq = pair.indexOf('=');
            String k = decode(eq < 0 ? pair : pair.substring(0, eq));
            String v = eq < 0 ? "" : decode(pair.substring(eq + 1));
            out.putIfAbsent(k, v);
        }
        return out;
    }

    private static String decode(String s) {
        // Decode %XX only; a literal '+' in a key stays '+'.
        return URLDecoder.decode(s.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    private static long parseLong(String s, String name) {
        try {
            return Long.parseLong(s.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be an integer");
        }
    }

    private static int parseInt(String s, String name) {
        try {
            return Integer.parseInt(s.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be an integer");
        }
    }

    // ---- responses ------------------------------------------------------------------

    private static void methodNotAllowed(HttpExchange ex, String allow) throws IOException {
        ex.getResponseHeaders().set("Allow", allow);
        send(ex, 405, Json.error("method_not_allowed", "allowed: " + allow));
    }

    private static void send(HttpExchange ex, int status, String json) throws IOException {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        if (ex.getRequestMethod().equals("HEAD")) {
            ex.sendResponseHeaders(status, -1);
            return;
        }
        ex.sendResponseHeaders(status, body.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(body);
        }
    }
}
