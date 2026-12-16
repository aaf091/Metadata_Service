package io.github.aaf091.metadata;

import java.util.List;
import java.util.Optional;

/**
 * One page of a listing. When {@code truncated} is true, pass
 * {@code nextStartAfter} back as {@code startAfter} to get the next page.
 */
public record ListResult(List<ObjectMetadata> items, boolean truncated, Optional<String> nextStartAfter) {
    public ListResult {
        items = List.copyOf(items);
    }
}
