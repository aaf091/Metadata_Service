package io.github.aaf091.metadata;

import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * One partition of the keyspace: per bucket, a sorted thread-safe map of key to
 * metadata. Reads are lock-free; writers to the same key serialize on a striped lock.
 */
final class Shard {
    private static final int LOCK_STRIPES = 64;

    private final String id;
    private final ReentrantLock[] locks = new ReentrantLock[LOCK_STRIPES];
    private final ConcurrentHashMap<String, ConcurrentSkipListMap<String, ObjectMetadata>> buckets =
            new ConcurrentHashMap<>();

    Shard(String id) {
        this.id = id;
        for (int i = 0; i < LOCK_STRIPES; i++) locks[i] = new ReentrantLock();
    }

    /** Lock to hold while reading, checking and writing {@code oid}. */
    ReentrantLock lockFor(ObjectId oid) {
        return locks[Math.floorMod(oid.hashCode(), LOCK_STRIPES)];
    }

    String id() { return id; }

    private ConcurrentSkipListMap<String, ObjectMetadata> bucket(String name) {
        return buckets.computeIfAbsent(name, b -> new ConcurrentSkipListMap<>());
    }

    ObjectMetadata get(ObjectId oid) {
        var b = buckets.get(oid.bucket());
        return b == null ? null : b.get(oid.key());
    }

    void putRaw(ObjectMetadata m) { bucket(m.id().bucket()).put(m.id().key(), m); }

    void removeRaw(ObjectId oid) {
        var b = buckets.get(oid.bucket());
        if (b != null) b.remove(oid.key());
    }

    int size() {
        return buckets.values().stream().mapToInt(ConcurrentSkipListMap::size).sum();
    }

    /**
     * Up to {@code limit} entries in {@code bucket} whose key starts with
     * {@code prefix} and sorts strictly after {@code startAfter} (null for none),
     * in key order.
     */
    List<ObjectMetadata> scan(String bucket, String prefix, String startAfter, int limit) {
        var b = buckets.get(bucket);
        List<ObjectMetadata> out = new ArrayList<>();
        if (b == null) return out;
        NavigableMap<String, ObjectMetadata> tail = (startAfter != null && startAfter.compareTo(prefix) >= 0)
                ? b.tailMap(startAfter, false)
                : b.tailMap(prefix, true);
        for (var e : tail.entrySet()) {
            if (!e.getKey().startsWith(prefix) || out.size() >= limit) break;
            out.add(e.getValue());
        }
        return out;
    }

    /** Snapshot of everything held, used when rebalancing. */
    List<ObjectMetadata> all() {
        List<ObjectMetadata> out = new ArrayList<>();
        buckets.values().forEach(b -> out.addAll(b.values()));
        return out;
    }
}
