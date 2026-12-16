package com.example.metadata;

import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.BiFunction;

/** One partition of the keyspace: per bucket, a sorted thread-safe map of key to metadata. */
final class Shard {
    private final String id;
    private final ConcurrentHashMap<String, ConcurrentSkipListMap<String, ObjectMetadata>> buckets =
            new ConcurrentHashMap<>();

    Shard(String id) {
        this.id = id;
    }

    String id() { return id; }

    private ConcurrentSkipListMap<String, ObjectMetadata> bucket(String name) {
        return buckets.computeIfAbsent(name, b -> new ConcurrentSkipListMap<>());
    }

    ObjectMetadata get(ObjectId oid) {
        var b = buckets.get(oid.bucket());
        return b == null ? null : b.get(oid.key());
    }

    /** Atomic read-modify-write of one key. Returning null from fn removes the key. */
    ObjectMetadata compute(ObjectId oid, BiFunction<String, ObjectMetadata, ObjectMetadata> fn) {
        return bucket(oid.bucket()).compute(oid.key(), fn);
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
