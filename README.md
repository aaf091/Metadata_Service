# Metadata Service

[![CI](https://github.com/aaf091/Metadata_Service/actions/workflows/ci.yml/badge.svg)](https://github.com/aaf091/Metadata_Service/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/aaf091/Metadata_Service)](https://github.com/aaf091/Metadata_Service/releases/latest)
[![Docker image](https://img.shields.io/badge/docker-ghcr.io%2Faaf091%2Fmetadata--service-2496ED?logo=docker&logoColor=white)](https://github.com/aaf091/Metadata_Service/pkgs/container/metadata-service)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
![Java 21](https://img.shields.io/badge/Java-21-orange)

A small, sharded key-value store for object metadata (size, content type, ETag, user metadata), written in Java 21 with no runtime dependencies. It keeps everything in memory, can optionally save to disk with a write-ahead log, and runs either as a Java library or as an HTTP/JSON server.

It's a compact, readable reference for the metadata layer of an object store (like the index behind S3-style buckets): consistent-hash sharding, optimistic concurrency with versions, sorted listing merged across shards, and moving keys when shards are added or removed. It's useful for learning, for prototypes and as a test double for services that need an object-metadata index.

Objects are identified by a bucket and a key. Each object is routed to one shard by a consistent-hash ring, and shards can be added or removed while the service is running.

## Architecture

```mermaid
flowchart LR
    client([Client]) -- "HTTP / JSON" --> api["HttpApi"]
    lib([Java code]) -- "library calls" --> svc
    api --> svc["MetadataService<br/>versions and conditional writes"]
    svc -- "hash(bucket + key)" --> ring(("Consistent-hash<br/>ring"))
    ring --> s0["Shard 0"]
    ring --> s1["Shard 1"]
    ring --> s2["Shard …"]
    ring --> sN["Shard N"]
    svc -- "① append before applying" --> wal[("wal.log")]
    svc -. "checkpoint" .-> snap[("snapshot.dat")]
    snap -. "load at startup" .-> svc
    wal -. "replay at startup" .-> svc
```

**A write, step by step**

1. The bucket and key are hashed onto the ring to find the shard that owns the object.
2. The shard locks that key and checks the expected version, if one was given.
3. The new state is appended to the write-ahead log (only when a data directory is set).
4. The shard updates its in-memory sorted map, and the new version is returned.

**A listing** asks every shard for its next matching keys, then merges the results in key order.

## Features

- **Sharding with consistent hashing.** Each shard gets 128 points on the ring by default, which spreads keys evenly. Adding a shard moves only the keys it now owns (about 1/N of them).
- **Atomic single-key operations.** `get`, `put` and `delete` are safe to call from many threads at once.
- **Versioning and conditional writes.** Every write raises the object's version by one. Pass an expected version to `put` or `delete` to make the change only if nobody else changed the object first; otherwise a `VersionConflictException` is thrown.
- **Sorted, paginated listing.** List a bucket by key prefix. Results come back in key order, merged across all shards.
- **Optional persistence to disk.** Every write is appended to a write-ahead log before it's applied, and periodic snapshots keep restarts fast. After a crash, a half-written last record is detected by checksum and dropped.
- **HTTP/JSON server.** Run it with `java -jar` or Docker. It uses only the JDK's built-in HTTP server and virtual threads.
- **Changing shards at runtime.** `addShard` and `removeShard` move keys to their new owners. These operations pause reads and writes briefly, so no one ever sees a half-moved key.

## Requirements

- To run it: Docker, or Java 21
- To build it: JDK 21 and Maven 3.9 or later

## Quick start

**With Docker** (no Java needed; images for amd64 and arm64):

```bash
docker run -p 8080:8080 -v metadata-data:/data ghcr.io/aaf091/metadata-service:latest
```

**With the jar** from the [latest release](https://github.com/aaf091/Metadata_Service/releases/latest) (Java 21 required):

```bash
curl -LO https://github.com/aaf091/Metadata_Service/releases/download/v0.3.0/metadata-service-0.3.0.jar
java -jar metadata-service-0.3.0.jar --port 8080 --data-dir ./data
```

Each release also includes a `.sha256` file for checking the download (`shasum -a 256 -c metadata-service-0.3.0.jar.sha256`).

**From source:**

```bash
mvn package
java -jar target/metadata-service.jar --port 8080 --shards 4 --data-dir ./data
```

Leave out `--data-dir` to keep everything in memory only.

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

| Option | Default | Meaning |
|---|---|---|
| `--port` | `8080` | Port to listen on. |
| `--host` | `127.0.0.1` | Address to bind. Use `0.0.0.0` to accept connections from other machines. |
| `--shards` | `4` | Number of in-memory shards. |
| `--data-dir` | none | Directory for data files. Without it, nothing is saved. |
| `--version` | | Print the version and exit. |
| `--fsync` | `always` | `always` flushes every write to disk, so writes survive power loss. `never` leaves flushing to the OS: much faster, and safe if the process crashes, but writes from the last few seconds can be lost if the machine loses power. |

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
| `POST /admin/checkpoint` | Write a snapshot and empty the log. Returns `409` if the server has no `--data-dir`. |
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

**Errors** look like `{"error": "version_conflict", "message": "..."}`, with status `400` (bad input), `404`, `405`, `409` (for example, removing the last shard), `412`, or `503` if a disk write fails.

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
import io.github.aaf091.metadata.*;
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

### Saving to disk

```java
try (MetadataService svc = MetadataService.open(Path.of("data"), List.of("s0", "s1", "s2", "s3"))) {
    svc.put(id, MetadataWrite.of(10, "text/plain", "e1"));
}   // close() flushes and releases the directory

// Next run: everything is recovered when the service opens
try (MetadataService svc = MetadataService.open(Path.of("data"), List.of("s0", "s1", "s2", "s3"))) {
    svc.get(id);        // present, with the same version and timestamp
    svc.checkpoint();   // optional; also runs automatically when the log reaches 64 MiB
}
```

`MetadataService.open(dir, shards, DiskStore.Fsync.NEVER)` chooses the faster flushing mode.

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
| `MetadataService.open(dir, shards[, fsync])` | Opens a service that saves to `dir`, recovering existing data. |
| `checkpoint()` / `walSize()` / `close()` | Snapshot and empty the log, get the log's size in bytes, and flush and release the directory. |

## Layout

```
src/main/java/io/github/aaf091/metadata/
  Main.java                     command-line entry point (HTTP server)
  http/HttpApi.java             HTTP/JSON API on the JDK's built-in HTTP server
  http/Json.java                small JSON writer
  DiskStore.java                write-ahead log, snapshots and recovery
  Mutation.java                 one logged change (Put or Delete)
  MetadataService.java          public API: routing, conditional writes, listing, adding and removing shards
  ConsistentHashRing.java       hash ring with 128 points per shard by default (MD5-based)
  Shard.java                    per-bucket sorted maps (ConcurrentSkipListMap)
  ObjectId.java                 bucket + key
  ObjectMetadata.java           stored record (immutable)
  MetadataWrite.java            fields the caller supplies on a write
  ListResult.java               one page of a listing
  VersionConflictException.java
src/test/java/io/github/aaf091/metadata/
  MetadataServiceTest.java      reads/writes, version checks, listing, sharding, concurrent access
  ConsistentHashRingTest.java   routing, pinned hash value
  PersistenceTest.java          restarts, checkpoints, torn and corrupt files, crash during checkpoint
  http/HttpApiTest.java         HTTP API tests against a real server on a random port
```

## Design notes

- **Routing key:** `bucket + '\0' + key`. Bucket names may not contain NUL, so two different objects can never produce the same routing key.
- **Locking:** single-key operations hold a shared lock on the shard layout while they run; `addShard`, `removeShard` and `checkpoint` hold it exclusively. Writes to the same key are serialized by a striped per-key lock in each shard, so checking the version, logging and applying happen as one step. Reads don't take the key lock.
- **Listing:** each shard returns up to `limit + 1` keys that match. A priority queue merges them in key order, and the extra item shows whether another page exists.
- **Hash stability:** a test pins the exact hash of one key. Changing the hash function would send existing keys to different shards, so that test fails if the hash ever changes.

## How persistence works

The data directory holds three files:

| File | Contents |
|---|---|
| `wal.log` | Write-ahead log: one record per successful write or delete since the last checkpoint. |
| `snapshot.dat` | Every object as of the last checkpoint. |
| `LOCK` | Held while the directory is open, so two processes can't use it at once. |

- **Writing.** A write takes a lock on its key, checks the version, appends the new state to the log (and flushes it if `--fsync always`), and only then updates memory. A write that fails its version check is never logged. If appending fails, the write is rejected and memory is unchanged.
- **Record format.** Each record is `[length][CRC32][payload]`, and each `Put` record holds the object's full state. Replaying a record twice therefore gives the same result.
- **Checkpoints.** A checkpoint pauses writes, writes all objects to `snapshot.dat.tmp`, flushes it, renames it over `snapshot.dat`, and then empties the log. A crash at any point leaves either the old snapshot plus the full log, or the new snapshot plus a log it already contains. Both recover to the same state.
- **Recovery.** On startup the service loads the snapshot, then replays the log. If the log ends with a cut-off or corrupt record (a crash mid-write), that record is dropped and the file is trimmed so new writes follow valid data. A corrupt snapshot stops startup with an error instead of silently losing data.
- **Shards aren't saved.** Which shard holds a key isn't recorded on disk, so you can restart with a different `--shards` count. Shards added or removed at runtime through `/admin/shards` aren't remembered after a restart either.

## Limitations

- All data must fit in memory. The disk files are for recovery, not for holding more data than RAM.
- Data is stored on one machine. Nothing is copied to other machines.
- With `--fsync always`, writes queue behind a shared log and each one waits for the disk, so throughput is limited to roughly one write per fsync (a few hundred per second on a typical laptop SSD). Use `--fsync never` when that matters more than surviving power loss.
- A checkpoint pauses all reads and writes while the snapshot is written.
- The HTTP server has no authentication. By default it listens only on 127.0.0.1; don't expose it to untrusted networks.
- Adding or removing a shard checks every stored key, which is fine for small data sets but slow for very large ones.
- Changes to more than one key at a time are not atomic, and listings give no consistent snapshot across shards.

## Releasing

Releases are published by GitHub Actions ([`release.yml`](.github/workflows/release.yml)) when a version tag is pushed:

1. Set the new version in `pom.xml` (e.g. `0.3.0`) and commit it.
2. Tag the commit and push the tag:
   ```bash
   git tag v0.3.0 && git push origin v0.3.0
   ```

The workflow checks that the tag matches the `pom.xml` version, runs the tests, and creates a GitHub Release with `metadata-service-<version>.jar`, its SHA-256 checksum, and notes generated from the commits since the previous release.

The same tag also publishes the Docker image ([`docker.yml`](.github/workflows/docker.yml)) to `ghcr.io/aaf091/metadata-service`, tagged with the full version (`0.3.0`), the minor version (`0.3`) and `latest`, for both amd64 and arm64.

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to build, test and open a pull request, and the [`good first issue`](https://github.com/aaf091/Metadata_Service/labels/good%20first%20issue) label for places to start.

## License

[MIT](LICENSE)
