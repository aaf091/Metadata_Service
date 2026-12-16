# Metadata Service

[![CI](https://github.com/aaf091/Metadata_Service/actions/workflows/ci.yml/badge.svg)](https://github.com/aaf091/Metadata_Service/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
![Java 21](https://img.shields.io/badge/Java-21-orange)

A small, in-memory, sharded key-value store for object metadata (size, content type, ETag, user metadata), written in Java 21 with no runtime dependencies. Use it as a Java library or run it as an HTTP/JSON server.

It's a compact, readable reference for the metadata layer of an object store (like the index behind S3-style buckets): consistent-hash sharding, optimistic concurrency with versions, sorted listing merged across shards, and moving keys when shards are added or removed. It's useful for learning, for prototypes and as a test double for services that need an object-metadata index.

Objects are identified by a bucket and a key. Each object is routed to one shard by a consistent-hash ring, and shards can be added or removed while the service is running.

## Features

- **Sharding with consistent hashing.** Each shard gets 128 points on the ring by default, which spreads keys evenly. Adding a shard moves only the keys it now owns (about 1/N of them).
- **Atomic single-key operations.** `get`, `put` and `delete` are safe to call from many threads at once.
- **Versioning and conditional writes.** Every write raises the object's version by one. Pass an expected version to `put` or `delete` to make the change only if nobody else changed the object first; otherwise a `VersionConflictException` is thrown.
- **Sorted, paginated listing.** List a bucket by key prefix. Results come back in key order, merged across all shards.
- **HTTP/JSON server.** Run it with `java -jar` or Docker. It uses only the JDK's built-in HTTP server and virtual threads.
- **Changing shards at runtime.** `addShard` and `removeShard` move keys to their new owners. These operations pause reads and writes briefly, so no one ever sees a half-moved key.

## Requirements

- JDK 21
- Maven 3.9 or later

## Quick start

Run the HTTP server:

```bash
mvn package
java -jar target/metadata-service.jar --port 8080 --shards 4
```

Or with Docker:

```bash
docker build -t metadata-service .
docker run -p 8080:8080 metadata-service
```

Then try it:

```bash
# Write metadata (201 Created, version 1)
curl -i -X PUT localhost:8080/buckets/photos/objects/2026/beach.jpg \
  -H 'x-object-size: 2048' -H 'x-object-content-type: image/jpeg' -H 'x-meta-camera: x100'

# Read it
curl localhost:8080/buckets/photos/objects/2026/beach.jpg

# List by prefix
curl 'localhost:8080/buckets/photos?prefix=2026/&limit=100'

# Add a shard and see how keys are spread
curl -X POST localhost:8080/admin/shards/shard-4
curl localhost:8080/admin/shards
```

Command-line options: `--port` (default 8080), `--host` (default 127.0.0.1) and `--shards` (default 4).

## Build and test

```bash
mvn test
```

## HTTP API

Request bodies are not used. Object fields are sent in headers, and every response is JSON.

| Method & path | Description |
|---|---|
| `PUT /buckets/{bucket}/objects/{key}` | Write metadata. Returns `201` on create, `200` on overwrite. |
| `GET /buckets/{bucket}/objects/{key}` | Read metadata. `404` if missing. |
| `HEAD /buckets/{bucket}/objects/{key}` | Existence check. The version is in the `x-object-version` header. |
| `DELETE /buckets/{bucket}/objects/{key}` | Delete. Returns `204`, or `404` if missing. |
| `GET /buckets/{bucket}?prefix=&start-after=&limit=` | List in key order. `limit` defaults to 100 (maximum 1000). |
| `GET /admin/shards` | Object count per shard. |
| `POST /admin/shards/{id}` | Add a shard. Returns the number of keys moved. |
| `DELETE /admin/shards/{id}` | Remove a shard. Returns the number of keys moved. |
| `GET /health` | Liveness check. |

Keys may contain `/` and are URL-decoded (`%20` becomes a space; a literal `+` stays `+`).

**Write headers**

| Header | Meaning |
|---|---|
| `x-object-size` | Object size in bytes. Required. |
| `x-object-content-type` | Content type. Defaults to `application/octet-stream`. |
| `x-object-etag` | ETag. Defaults to empty. |
| `x-meta-{name}` | User metadata. The name is stored lowercase. |
| `If-None-Match: *` | Create only. Fails with `412` if the object exists. |
| `x-if-version: N` | Compare-and-set on `PUT` or `DELETE`. Fails with `412` if the current version isn't `N`. |

Every response that involves a specific object carries `x-object-version`, including `412` responses, where it gives the current version (0 if the object is missing).

**Errors** look like `{"error": "version_conflict", "message": "..."}`, with status `400` (bad input), `404`, `405`, `409` (for example, removing the last shard) or `412`.

**Example object**

```json
{
  "bucket": "photos",
  "key": "2026/beach.jpg",
  "size": 2048,
  "contentType": "image/jpeg",
  "etag": "",
  "version": 1,
  "lastModified": "2026-12-16T15:17:27.936166Z",
  "userMetadata": {"camera": "x100"}
}
```

A listing returns `{"items": [...], "truncated": true, "nextStartAfter": "2026/b.jpg"}`. To get the next page, pass `nextStartAfter` as `start-after`.

## Library usage

```java
import com.example.metadata.*;
import java.util.List;
import java.util.Map;

MetadataService svc = new MetadataService(List.of("s0", "s1", "s2", "s3"));

ObjectId id = new ObjectId("photos", "2026/beach.jpg");

// Unconditional write
ObjectMetadata m = svc.put(id, new MetadataWrite(
        2_048_576, "image/jpeg", "9b2cf535f27731c9", Map.of("camera", "x100")));
// m.version() == 1

// Create only if the object doesn't exist yet
svc.put(new ObjectId("photos", "new.jpg"),
        MetadataWrite.of(10, "image/jpeg", "e1"),
        MetadataService.MUST_NOT_EXIST);

// Compare-and-set: succeeds only if the version is still 1
svc.put(id, MetadataWrite.of(2_048_600, "image/jpeg", "a1b2"), m.version());

// Read
svc.get(id).ifPresent(meta -> System.out.println(meta.size()));

// List page by page
String after = null;
do {
    ListResult page = svc.list("photos", "2026/", after, 100);
    page.items().forEach(meta -> System.out.println(meta.id().key()));
    after = page.nextStartAfter().orElse(null);
} while (after != null);

// Change the set of shards
int moved = svc.addShard("s4");
svc.removeShard("s0");
System.out.println(svc.shardSizes());
```

### Retrying after a version conflict

```java
while (true) {
    ObjectMetadata cur = svc.get(id).orElseThrow();
    try {
        svc.put(id, MetadataWrite.of(cur.size() + 1, cur.contentType(), "new-etag"), cur.version());
        break;
    } catch (VersionConflictException e) {
        // Another writer won; read again and retry
    }
}
```

## Java API summary

| Method | Description |
|---|---|
| `get(id)` | Returns `Optional<ObjectMetadata>`. |
| `put(id, write)` | Writes unconditionally and returns the stored metadata. |
| `put(id, write, expectedVersion)` | Writes conditionally. `MUST_NOT_EXIST` (0) means create only; `ANY_VERSION` (-1) skips the check. |
| `delete(id)` / `delete(id, expectedVersion)` | Removes the object and returns the removed metadata, if any. |
| `list(bucket, prefix, startAfter, limit)` | Returns one page in key order. `limit` must be 1–1000. |
| `addShard(id)` / `removeShard(id)` | Changes the set of shards and returns the number of keys moved. |
| `shardSizes()` / `shardOf(id)` | Shows how many objects each shard holds and which shard owns an object. |

## Layout

```
src/main/java/com/example/metadata/
  Main.java                     command-line entry point (HTTP server)
  http/HttpApi.java             HTTP/JSON API on the JDK's built-in HTTP server
  http/Json.java                small JSON writer
  MetadataService.java          public API: routing, conditional writes, listing, adding and removing shards
  ConsistentHashRing.java       hash ring with 128 points per shard by default (MD5-based)
  Shard.java                    per-bucket sorted maps (ConcurrentSkipListMap)
  ObjectId.java                 bucket + key
  ObjectMetadata.java           stored record (immutable)
  MetadataWrite.java            fields the caller supplies on a write
  ListResult.java               one page of a listing
  VersionConflictException.java
src/test/java/com/example/metadata/
  MetadataServiceTest.java      reads/writes, version checks, listing, sharding, concurrent access
  ConsistentHashRingTest.java   routing, pinned hash value
  http/HttpApiTest.java         HTTP API tests against a real server on a random port
```

## Design notes

- **Routing key:** `bucket + '\0' + key`. Bucket names may not contain NUL, so two different objects can never produce the same routing key.
- **Locking:** single-key operations hold a shared lock on the shard layout while they run; `addShard` and `removeShard` hold it exclusively while they move keys. Atomicity for one key comes from `ConcurrentSkipListMap.compute`.
- **Listing:** each shard returns up to `limit + 1` keys that match. A priority queue merges them in key order, and the extra item shows whether another page exists.
- **Hash stability:** a test pins the exact hash of one key. Changing the hash function would send existing keys to different shards, so that test fails if the hash ever changes.

## Limitations

- Everything is held in memory and lost when the process stops. Nothing is saved to disk or copied to other shards.
- The HTTP server has no authentication. By default it listens only on 127.0.0.1; don't expose it to untrusted networks.
- Adding or removing a shard checks every stored key, which is fine for small data sets but slow for very large ones.
- Changes to more than one key at a time are not atomic, and listings give no consistent snapshot across shards.

## Contributing

Issues and pull requests are welcome. Please run `mvn verify` before opening a PR. CI runs the same command on every push and pull request.

## License

[MIT](LICENSE)
