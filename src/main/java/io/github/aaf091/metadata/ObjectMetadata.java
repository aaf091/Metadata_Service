package io.github.aaf091.metadata;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable metadata for a stored object. {@code version} is assigned by the
 * store and increases by one on every successful write of the same key.
 */
public record ObjectMetadata(
        ObjectId id,
        long size,
        String contentType,
        String etag,
        Map<String, String> userMetadata,
        long version,
        Instant lastModified) {

    public ObjectMetadata {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(contentType, "contentType");
        Objects.requireNonNull(etag, "etag");
        Objects.requireNonNull(lastModified, "lastModified");
        if (size < 0) throw new IllegalArgumentException("size must be >= 0");
        if (version < 1) throw new IllegalArgumentException("version must be >= 1");
        userMetadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
    }
}
