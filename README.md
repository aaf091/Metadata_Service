# Metadata Service

A small, in-memory, sharded key-value store for object metadata (size, content type, ETag, user metadata), written in Java 21.

Objects are identified by a bucket and a key. Each object is routed to one shard by a consistent-hash ring, and shards can be added or removed while the service is running.

## Features

- **Sharding with consistent hashing.** Each shard gets 128 points on the ring by default, which spreads keys evenly. Adding a shard moves only the keys it now owns (about 1/N of them).
- **Atomic single-key operations.** `get`, `put` and `delete` are safe to call from many threads at once.
- **Versioning and conditional writes.** Every write raises the object's version by one. Pass an expected version to `put` or `delete` to make the change only if nobody else changed the object first; otherwise a `VersionConflictException` is thrown.
- **Sorted, paginated listing.** List a bucket by key prefix. Results come back in key order, merged across all shards.
- **Changing shards at runtime.** `addShard` and `removeShard` move keys to their new owners. These operations pause reads and writes briefly, so no one ever sees a half-moved key.

## Requirements

- JDK 21
- Maven 3.9 or later

## Build and test

```bash
mvn test
```

## Usage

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

## API summary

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
```

## Design notes

- **Routing key:** `bucket + '\0' + key`. Bucket names may not contain NUL, so two different objects can never produce the same routing key.
- **Locking:** single-key operations hold a shared lock on the shard layout while they run; `addShard` and `removeShard` hold it exclusively while they move keys. Atomicity for one key comes from `ConcurrentSkipListMap.compute`.
- **Listing:** each shard returns up to `limit + 1` keys that match. A priority queue merges them in key order, and the extra item shows whether another page exists.
- **Hash stability:** a test pins the exact hash of one key. Changing the hash function would send existing keys to different shards, so that test fails if the hash ever changes.

## Limitations

- Everything is held in memory. Nothing is saved to disk, copied to other shards or served over the network.
- Adding or removing a shard checks every stored key, which is fine for small data sets but slow for very large ones.
- Changes to more than one key at a time are not atomic, and listings give no consistent snapshot across shards.
