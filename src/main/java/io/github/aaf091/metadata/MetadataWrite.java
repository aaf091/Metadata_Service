package io.github.aaf091.metadata;

import java.util.Map;

/** Caller-supplied fields of a write; the store fills in version and timestamp. */
public record MetadataWrite(long size, String contentType, String etag, Map<String, String> userMetadata) {
    public static MetadataWrite of(long size, String contentType, String etag) {
        return new MetadataWrite(size, contentType, etag, Map.of());
    }
}
