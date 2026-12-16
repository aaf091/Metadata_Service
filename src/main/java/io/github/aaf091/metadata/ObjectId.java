package io.github.aaf091.metadata;

import java.util.Objects;

/** Bucket + key pair. Ordered by bucket, then key. */
public record ObjectId(String bucket, String key) implements Comparable<ObjectId> {

    public ObjectId {
        Objects.requireNonNull(bucket, "bucket");
        Objects.requireNonNull(key, "key");
        if (bucket.isEmpty()) throw new IllegalArgumentException("bucket must not be empty");
        if (bucket.indexOf('\u0000') >= 0) throw new IllegalArgumentException("bucket must not contain NUL");
        if (key.isEmpty()) throw new IllegalArgumentException("key must not be empty");
    }

    /** String hashed to pick a shard. NUL is banned in buckets, so this is unambiguous. */
    String routingKey() {
        return bucket + '\u0000' + key;
    }

    @Override
    public int compareTo(ObjectId o) {
        int c = bucket.compareTo(o.bucket);
        return c != 0 ? c : key.compareTo(o.key);
    }
}
