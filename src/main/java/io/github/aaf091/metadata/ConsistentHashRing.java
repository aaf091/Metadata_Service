package io.github.aaf091.metadata;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * Consistent-hash ring with virtual nodes. Adding or removing a shard moves only
 * about 1/N of the keys. Not thread-safe: the service guards it with its
 * topology lock.
 */
final class ConsistentHashRing {
    private final int virtualNodes;
    private final NavigableMap<Long, String> ring = new TreeMap<>();

    ConsistentHashRing(int virtualNodes) {
        if (virtualNodes < 1) throw new IllegalArgumentException("virtualNodes must be >= 1");
        this.virtualNodes = virtualNodes;
    }

    void add(String shardId) {
        for (int i = 0; i < virtualNodes; i++) {
            // On a (vanishingly rare) 64-bit collision the first owner keeps the point.
            ring.putIfAbsent(hash(shardId + "#" + i), shardId);
        }
    }

    void remove(String shardId) {
        ring.values().removeIf(shardId::equals);
    }

    String shardFor(String routingKey) {
        if (ring.isEmpty()) throw new IllegalStateException("no shards");
        Map.Entry<Long, String> e = ring.ceilingEntry(hash(routingKey));
        return (e != null ? e : ring.firstEntry()).getValue();
    }

    static long hash(String s) {
        try {
            byte[] d = MessageDigest.getInstance("MD5").digest(s.getBytes(StandardCharsets.UTF_8));
            long h = 0;
            for (int i = 0; i < 8; i++) h = (h << 8) | (d[i] & 0xffL);
            return h;
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError("MD5 is always available", e);
        }
    }
}
