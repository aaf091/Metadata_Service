package io.github.aaf091.metadata.http;

import static org.junit.jupiter.api.Assertions.*;

import io.github.aaf091.metadata.MetadataService;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HttpApiTest {

    private HttpApi api;
    private final HttpClient client = HttpClient.newHttpClient();

    @BeforeEach
    void start() throws Exception {
        api = new HttpApi(new MetadataService(List.of("a", "b", "c")), new InetSocketAddress("127.0.0.1", 0));
        api.start();
    }

    @AfterEach
    void stop() {
        api.stop();
    }

    private HttpRequest.Builder req(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path));
    }

    private HttpResponse<String> send(HttpRequest r) throws Exception {
        return client.send(r, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> put(String path, String... headers) throws Exception {
        HttpRequest.Builder b = req(path);
        if (headers.length > 0) b.headers(headers);
        return send(b.PUT(HttpRequest.BodyPublishers.noBody()).build());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return send(req(path).GET().build());
    }

    @Test
    void health() throws Exception {
        var r = get("/health");
        assertEquals(200, r.statusCode());
        assertEquals("{\"status\":\"ok\"}", r.body());
    }

    @Test
    void putGetRoundTrip() throws Exception {
        var r = put("/buckets/photos/objects/2026/beach.jpg",
                "x-object-size", "1024", "x-object-content-type", "image/jpeg",
                "x-object-etag", "abc", "x-meta-camera", "x100");
        assertEquals(201, r.statusCode());
        assertEquals("1", r.headers().firstValue("x-object-version").orElseThrow());

        var g = get("/buckets/photos/objects/2026/beach.jpg");
        assertEquals(200, g.statusCode());
        assertTrue(g.body().contains("\"key\":\"2026/beach.jpg\""), g.body());
        assertTrue(g.body().contains("\"size\":1024"));
        assertTrue(g.body().contains("\"contentType\":\"image/jpeg\""));
        assertTrue(g.body().contains("\"userMetadata\":{\"camera\":\"x100\"}"));
        assertTrue(g.body().contains("\"version\":1"));

        var again = put("/buckets/photos/objects/2026/beach.jpg", "x-object-size", "2048");
        assertEquals(200, again.statusCode());
        assertEquals("2", again.headers().firstValue("x-object-version").orElseThrow());
    }

    @Test
    void encodedKeysAreDecoded() throws Exception {
        put("/buckets/b/objects/my%20file+1.txt", "x-object-size", "1");
        var g = get("/buckets/b/objects/my%20file+1.txt");
        assertEquals(200, g.statusCode());
        assertTrue(g.body().contains("\"key\":\"my file+1.txt\""), g.body());
    }

    @Test
    void missingObjectIs404() throws Exception {
        assertEquals(404, get("/buckets/b/objects/nope").statusCode());
        var head = send(req("/buckets/b/objects/nope").method("HEAD", HttpRequest.BodyPublishers.noBody()).build());
        assertEquals(404, head.statusCode());
    }

    @Test
    void headReturnsVersionWithoutBody() throws Exception {
        put("/buckets/b/objects/k", "x-object-size", "1");
        var head = send(req("/buckets/b/objects/k").method("HEAD", HttpRequest.BodyPublishers.noBody()).build());
        assertEquals(200, head.statusCode());
        assertEquals("1", head.headers().firstValue("x-object-version").orElseThrow());
        assertEquals("", head.body());
    }

    @Test
    void createOnlyAndCompareAndSet() throws Exception {
        assertEquals(201, put("/buckets/b/objects/k", "x-object-size", "1", "If-None-Match", "*").statusCode());
        var dup = put("/buckets/b/objects/k", "x-object-size", "1", "If-None-Match", "*");
        assertEquals(412, dup.statusCode());
        assertEquals("1", dup.headers().firstValue("x-object-version").orElseThrow());

        assertEquals(200, put("/buckets/b/objects/k", "x-object-size", "2", "x-if-version", "1").statusCode());
        assertEquals(412, put("/buckets/b/objects/k", "x-object-size", "3", "x-if-version", "1").statusCode());
    }

    @Test
    void delete() throws Exception {
        put("/buckets/b/objects/k", "x-object-size", "1");
        var wrong = send(req("/buckets/b/objects/k").header("x-if-version", "9").DELETE().build());
        assertEquals(412, wrong.statusCode());
        assertEquals(204, send(req("/buckets/b/objects/k").DELETE().build()).statusCode());
        assertEquals(404, send(req("/buckets/b/objects/k").DELETE().build()).statusCode());
    }

    @Test
    void listWithPrefixAndPaging() throws Exception {
        for (String k : List.of("x/1", "x/2", "x/3", "y/1")) put("/buckets/b/objects/" + k, "x-object-size", "1");
        var p1 = get("/buckets/b?prefix=x/&limit=2");
        assertEquals(200, p1.statusCode());
        assertTrue(p1.body().contains("\"key\":\"x/1\""));
        assertTrue(p1.body().contains("\"key\":\"x/2\""));
        assertTrue(p1.body().contains("\"truncated\":true"));
        assertTrue(p1.body().contains("\"nextStartAfter\":\"x/2\""));

        var p2 = get("/buckets/b?prefix=x/&limit=2&start-after=x/2");
        assertTrue(p2.body().contains("\"key\":\"x/3\""));
        assertFalse(p2.body().contains("y/1"));
        assertTrue(p2.body().contains("\"truncated\":false"));
        assertTrue(p2.body().contains("\"nextStartAfter\":null"));
    }

    @Test
    void adminShards() throws Exception {
        for (int i = 0; i < 50; i++) put("/buckets/b/objects/k" + i, "x-object-size", "1");
        var add = send(req("/admin/shards/d").POST(HttpRequest.BodyPublishers.noBody()).build());
        assertEquals(201, add.statusCode());
        var sizes = get("/admin/shards");
        assertTrue(sizes.body().contains("\"d\":"), sizes.body());
        assertEquals(200, send(req("/admin/shards/a").DELETE().build()).statusCode());
        assertFalse(get("/admin/shards").body().contains("\"a\":"));
        assertEquals(400, send(req("/admin/shards/nope").DELETE().build()).statusCode());
        for (int i = 0; i < 50; i++) assertEquals(200, get("/buckets/b/objects/k" + i).statusCode());
    }

    @Test
    void badRequests() throws Exception {
        assertEquals(400, put("/buckets/b/objects/k").statusCode(), "size header is required");
        assertEquals(400, put("/buckets/b/objects/k", "x-object-size", "abc").statusCode());
        assertEquals(400, put("/buckets/b/objects/k", "x-object-size", "-1").statusCode());
        assertEquals(400, get("/buckets/b?limit=0").statusCode());
        assertEquals(404, get("/nope").statusCode());
        assertEquals(405, send(req("/buckets/b").DELETE().build()).statusCode());
    }

    @Test
    void checkpointNeedsPersistentServer() throws Exception {
        var r = send(req("/admin/checkpoint").POST(HttpRequest.BodyPublishers.noBody()).build());
        assertEquals(409, r.statusCode());
    }

    @Test
    void checkpointOnPersistentServer(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        api.stop();
        MetadataService svc = MetadataService.open(dir, List.of("a", "b"));
        api = new HttpApi(svc, new InetSocketAddress("127.0.0.1", 0));
        api.start();
        try {
            put("/buckets/b/objects/k", "x-object-size", "1");
            var r = send(req("/admin/checkpoint").POST(HttpRequest.BodyPublishers.noBody()).build());
            assertEquals(200, r.statusCode());
            assertTrue(r.body().contains("\"walBytes\":8"), r.body());
        } finally {
            svc.close();
        }
    }

    @Test
    void jsonEscaping() {
        assertEquals("\"a\\\"b\\\\c\\n\\u0001\"", Json.str("a\"b\\c\n\u0001"));
    }
}
