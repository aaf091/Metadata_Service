package io.github.aaf091.metadata;

/** Thrown when a conditional write or delete sees a different version than expected. */
public class VersionConflictException extends RuntimeException {
    private final ObjectId id;
    private final long expected;
    private final long actual;

    public VersionConflictException(ObjectId id, long expected, long actual) {
        super("version conflict on " + id + ": expected " + expected + ", found " + actual);
        this.id = id;
        this.expected = expected;
        this.actual = actual;
    }

    public ObjectId id() { return id; }
    public long expected() { return expected; }
    /** 0 means the object does not exist. */
    public long actual() { return actual; }
}
