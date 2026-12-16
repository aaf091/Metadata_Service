package com.example.metadata;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Sharded, in-memory metadata store for objects.
 *
 * <p>Each {@link ObjectId} is routed to one shard by a consistent-hash ring.
 * Single-key operations are atomic. Writes can be made conditional on the
 * current version (optimistic concurrency). Listing fans out to every shard and
 * merges the sorted results.
 *
 * <p>Shards can be added or removed at runtime; affected keys are moved to their
 * new owner. Topology changes take an exclusive lock, so they briefly block
 * reads and writes but never expose a half-moved key.
 */
public final class MetadataService {

    /** Pass as {@code expectedVersion} to require that the object does not exist yet. */
    public static final long MUST_NOT_EXIST = 0;
    /** Pass as {@code expectedVersion} to write unconditionally. */
    public static final long ANY_VERSION = -1;

    public static final int DEFAULT_VIRTUAL_NODES = 128;
    public static final int MAX_LIST_LIMIT = 1000;

    private final Clock clock;
    private final ConsistentHashRing ring;
    private final Map<String, Shard> shards = new LinkedHashMap<>();
    private final ReentrantReadWriteLock topology = new ReentrantReadWriteLock();

    public MetadataService(List<String> shardIds) {
        this(shardIds, DEFAULT_VIRTUAL_NODES, Clock.systemUTC());
    }

    public MetadataService(List<String> shardIds, int virtualNodes, Clock clock) {
        if (shardIds.isEmpty()) throw new IllegalArgumentException("need at least one shard");
        this.clock = clock;
        this.ring = new ConsistentHashRing(virtualNodes);
        for (String id : shardIds) {
            if (shards.putIfAbsent(id, new Shard(id)) != null) {
                throw new IllegalArgumentException("duplicate shard id: " + id);
            }
            ring.add(id);
        }
    }

    // ---- single-key operations ---------------------------------------------

    public Optional<ObjectMetadata> get(ObjectId id) {
        topology.readLock().lock();
        try {
            return Optional.ofNullable(route(id).get(id));
        } finally {
            topology.readLock().unlock();
        }
    }

    /** Unconditional write. Returns the stored metadata with its new version. */
    public ObjectMetadata put(ObjectId id, MetadataWrite w) {
        return put(id, w, ANY_VERSION);
    }

    /**
     * Writes metadata if the current version equals {@code expectedVersion}
     * ({@link #MUST_NOT_EXIST} for create-only, {@link #ANY_VERSION} to skip the check).
     *
     * @throws VersionConflictException if the check fails
     */
    public ObjectMetadata put(ObjectId id, MetadataWrite w, long expectedVersion) {
        if (expectedVersion < ANY_VERSION) throw new IllegalArgumentException("bad expectedVersion");
        topology.readLock().lock();
        try {
            return route(id).compute(id, (k, cur) -> {
                long curVersion = cur == null ? 0 : cur.version();
                if (expectedVersion != ANY_VERSION && expectedVersion != curVersion) {
                    throw new VersionConflictException(id, expectedVersion, curVersion);
                }
                return new ObjectMetadata(id, w.size(), w.contentType(), w.etag(), w.userMetadata(),
                        curVersion + 1, clock.instant());
            });
        } finally {
            topology.readLock().unlock();
        }
    }

    /** Unconditional delete. Returns the removed metadata, if there was any. */
    public Optional<ObjectMetadata> delete(ObjectId id) {
        return delete(id, ANY_VERSION);
    }

    /**
     * Deletes if the current version equals {@code expectedVersion}.
     *
     * @throws VersionConflictException if the check fails (including when the
     *         object is missing and a specific version was expected)
     */
    public Optional<ObjectMetadata> delete(ObjectId id, long expectedVersion) {
        if (expectedVersion == MUST_NOT_EXIST) throw new IllegalArgumentException("cannot delete with MUST_NOT_EXIST");
        topology.readLock().lock();
        try {
            ObjectMetadata[] removed = new ObjectMetadata[1];
            route(id).compute(id, (k, cur) -> {
                long curVersion = cur == null ? 0 : cur.version();
                if (expectedVersion != ANY_VERSION && expectedVersion != curVersion) {
                    throw new VersionConflictException(id, expectedVersion, curVersion);
                }
                removed[0] = cur;
                return null;
            });
            return Optional.ofNullable(removed[0]);
        } finally {
            topology.readLock().unlock();
        }
    }

    // ---- listing -------------------------------------------------------------

    /**
     * Lists objects in {@code bucket} whose key starts with {@code prefix}, in key
     * order, after {@code startAfter} (null to start at the beginning).
     */
    public ListResult list(String bucket, String prefix, String startAfter, int limit) {
        if (limit < 1 || limit > MAX_LIST_LIMIT) {
            throw new IllegalArgumentException("limit must be in [1, " + MAX_LIST_LIMIT + "]");
        }
        String p = prefix == null ? "" : prefix;
        topology.readLock().lock();
        List<List<ObjectMetadata>> perShard = new ArrayList<>(shards.size());
        try {
            // Ask each shard for limit+1 so we can tell whether more pages exist.
            for (Shard s : shards.values()) perShard.add(s.scan(bucket, p, startAfter, limit + 1));
        } finally {
            topology.readLock().unlock();
        }
        List<ObjectMetadata> merged = mergeSorted(perShard, limit + 1);
        boolean truncated = merged.size() > limit;
        List<ObjectMetadata> page = truncated ? merged.subList(0, limit) : merged;
        Optional<String> next = truncated ? Optional.of(page.get(page.size() - 1).id().key()) : Optional.empty();
        return new ListResult(page, truncated, next);
    }

    private static List<ObjectMetadata> mergeSorted(List<List<ObjectMetadata>> lists, int limit) {
        record Cursor(List<ObjectMetadata> list, int idx) {
            String key() { return list.get(idx).id().key(); }
        }
        PriorityQueue<Cursor> pq = new PriorityQueue<>(Comparator.comparing(Cursor::key));
        for (var l : lists) if (!l.isEmpty()) pq.add(new Cursor(l, 0));
        List<ObjectMetadata> out = new ArrayList<>();
        while (!pq.isEmpty() && out.size() < limit) {
            Cursor c = pq.poll();
            out.add(c.list.get(c.idx));
            if (c.idx + 1 < c.list.size()) pq.add(new Cursor(c.list, c.idx + 1));
        }
        return out;
    }

    // ---- topology --------------------------------------------------------------

    /** Adds a shard and moves to it the keys it now owns. Returns the number moved. */
    public int addShard(String shardId) {
        topology.writeLock().lock();
        try {
            if (shards.containsKey(shardId)) throw new IllegalArgumentException("shard exists: " + shardId);
            Shard fresh = new Shard(shardId);
            shards.put(shardId, fresh);
            ring.add(shardId);
            int moved = 0;
            for (Shard s : shards.values()) {
                if (s == fresh) continue;
                for (ObjectMetadata m : s.all()) {
                    if (ring.shardFor(m.id().routingKey()).equals(shardId)) {
                        fresh.putRaw(m);
                        s.removeRaw(m.id());
                        moved++;
                    }
                }
            }
            return moved;
        } finally {
            topology.writeLock().unlock();
        }
    }

    /** Removes a shard, handing its keys to their new owners. Returns the number moved. */
    public int removeShard(String shardId) {
        topology.writeLock().lock();
        try {
            Shard gone = shards.get(shardId);
            if (gone == null) throw new IllegalArgumentException("no such shard: " + shardId);
            if (shards.size() == 1) throw new IllegalStateException("cannot remove the last shard");
            shards.remove(shardId);
            ring.remove(shardId);
            List<ObjectMetadata> all = gone.all();
            for (ObjectMetadata m : all) route(m.id()).putRaw(m);
            return all.size();
        } finally {
            topology.writeLock().unlock();
        }
    }

    /** Object count per shard, for observing balance. */
    public Map<String, Integer> shardSizes() {
        topology.readLock().lock();
        try {
            Map<String, Integer> out = new LinkedHashMap<>();
            shards.forEach((id, s) -> out.put(id, s.size()));
            return Collections.unmodifiableMap(out);
        } finally {
            topology.readLock().unlock();
        }
    }

    /** Which shard currently owns {@code id}. */
    public String shardOf(ObjectId id) {
        topology.readLock().lock();
        try {
            return route(id).id();
        } finally {
            topology.readLock().unlock();
        }
    }

    private Shard route(ObjectId id) {
        return shards.get(ring.shardFor(id.routingKey()));
    }
}
