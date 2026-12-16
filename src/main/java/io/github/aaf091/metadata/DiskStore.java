package io.github.aaf091.metadata;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import java.util.zip.CRC32;

/**
 * Durable storage for the service: a write-ahead log plus a periodic snapshot.
 *
 * <p>Every mutation is appended to {@code wal.log} before it is applied in
 * memory. {@link #checkpoint} writes all live objects to {@code snapshot.dat}
 * (via a temp file and an atomic rename) and then empties the log. Recovery
 * loads the snapshot and replays the log over it.
 *
 * <p>Both files are a magic header followed by frames of
 * {@code [int length][int crc32][payload]}. A frame that is cut short or fails
 * its checksum at the end of the log is treated as a torn write from a crash:
 * it and anything after it are dropped. Replaying log entries that are already
 * in the snapshot is harmless because each entry carries the object's full state.
 *
 * <p>A {@code LOCK} file stops two processes from opening the same directory.
 */
public final class DiskStore implements Closeable {

    /** When appends are forced to stable storage. */
    public enum Fsync {
        /** fsync after every write: survives power loss, slower. */
        ALWAYS,
        /** Leave flushing to the OS: survives a process crash, not power loss. */
        NEVER
    }

    static final String WAL = "wal.log";
    static final String SNAPSHOT = "snapshot.dat";
    static final String LOCK = "LOCK";
    static final byte[] WAL_MAGIC = "MDWAL001".getBytes(StandardCharsets.US_ASCII);
    static final byte[] SNAPSHOT_MAGIC = "MDSNP001".getBytes(StandardCharsets.US_ASCII);

    private static final byte PUT = 1;
    private static final byte DELETE = 2;
    private static final int MAX_FRAME = 64 * 1024 * 1024;

    private final Path dir;
    private final Fsync fsync;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private final FileChannel wal;
    private long walSize;
    private IOException failure;
    private boolean closed;

    private DiskStore(Path dir, Fsync fsync, FileChannel lockChannel, FileLock lock, FileChannel wal, long walSize) {
        this.dir = dir;
        this.fsync = fsync;
        this.lockChannel = lockChannel;
        this.lock = lock;
        this.wal = wal;
        this.walSize = walSize;
    }

    /**
     * Opens (creating if needed) the store in {@code dir}, feeding every recovered
     * mutation to {@code sink} in order before returning.
     */
    static DiskStore open(Path dir, Fsync fsync, Consumer<Mutation> sink) throws IOException {
        Files.createDirectories(dir);
        FileChannel lockChannel = FileChannel.open(dir.resolve(LOCK),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        FileLock lock;
        try {
            lock = lockChannel.tryLock();
        } catch (OverlappingFileLockException e) {
            lock = null;
        }
        if (lock == null) {
            lockChannel.close();
            throw new IOException("data directory is already in use: " + dir);
        }
        try {
            Files.deleteIfExists(dir.resolve(SNAPSHOT + ".tmp")); // leftover from an interrupted checkpoint

            Path snap = dir.resolve(SNAPSHOT);
            if (Files.exists(snap)) {
                long end = read(snap, SNAPSHOT_MAGIC, sink);
                if (end != Files.size(snap)) throw new IOException("snapshot is corrupt: " + snap);
            }

            Path walPath = dir.resolve(WAL);
            FileChannel wal = FileChannel.open(walPath,
                    StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
            long good;
            if (wal.size() < WAL_MAGIC.length) {
                // New, or a crash before the header was fully written: start fresh.
                wal.truncate(0);
                wal.write(ByteBuffer.wrap(WAL_MAGIC), 0);
                wal.force(true);
                syncDir(dir);
                good = WAL_MAGIC.length;
            } else {
                good = read(walPath, WAL_MAGIC, sink);
                if (good < wal.size()) {
                    wal.truncate(good); // drop the torn tail so new appends follow valid data
                    wal.force(true);
                }
            }
            wal.position(good);
            return new DiskStore(dir, fsync, lockChannel, lock, wal, good);
        } catch (IOException | RuntimeException e) {
            lock.release();
            lockChannel.close();
            throw e;
        }
    }

    /** Appends one mutation. On failure, nothing is left half-written. */
    synchronized void append(Mutation m) {
        if (closed) throw new IllegalStateException("store is closed");
        if (failure != null) throw new UncheckedIOException("store failed earlier; restart to recover", failure);
        byte[] frame = frame(encode(m));
        long before = walSize;
        try {
            ByteBuffer buf = ByteBuffer.wrap(frame);
            while (buf.hasRemaining()) wal.write(buf);
            if (fsync == Fsync.ALWAYS) wal.force(false);
            walSize += frame.length;
        } catch (IOException e) {
            try {
                wal.truncate(before);
                wal.position(before);
            } catch (IOException again) {
                e.addSuppressed(again);
                failure = e; // the log may now hold a partial frame; refuse further writes
            }
            throw new UncheckedIOException("could not append to write-ahead log", e);
        }
    }

    /**
     * Replaces the snapshot with {@code objects} and empties the log. The caller
     * must make sure no appends happen concurrently.
     */
    synchronized void checkpoint(Iterable<ObjectMetadata> objects) {
        if (closed) throw new IllegalStateException("store is closed");
        if (failure != null) throw new UncheckedIOException("store failed earlier; restart to recover", failure);
        Path tmp = dir.resolve(SNAPSHOT + ".tmp");
        try {
            try (FileChannel out = FileChannel.open(tmp, StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                var bytes = new ByteArrayOutputStream(1 << 16);
                bytes.write(SNAPSHOT_MAGIC);
                for (ObjectMetadata m : objects) {
                    bytes.write(frame(encode(new Mutation.Put(m))));
                    if (bytes.size() >= 1 << 20) {
                        writeFully(out, bytes.toByteArray());
                        bytes.reset();
                    }
                }
                writeFully(out, bytes.toByteArray());
                out.force(true);
            }
            Files.move(tmp, dir.resolve(SNAPSHOT), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            syncDir(dir);
            // Only now is it safe to drop the log. A crash before this line just
            // replays entries the snapshot already contains.
            wal.truncate(WAL_MAGIC.length);
            wal.position(WAL_MAGIC.length);
            wal.force(true);
            walSize = WAL_MAGIC.length;
        } catch (IOException e) {
            throw new UncheckedIOException("checkpoint failed", e);
        }
    }

    /** Current size of the write-ahead log in bytes. */
    synchronized long walSize() {
        return walSize;
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        try {
            wal.force(true);
            wal.close();
        } finally {
            lock.release();
            lockChannel.close();
        }
    }

    // ---- encoding ------------------------------------------------------------

    static byte[] encode(Mutation m) {
        var bytes = new ByteArrayOutputStream(128);
        try (var out = new DataOutputStream(bytes)) {
            switch (m) {
                case Mutation.Put p -> {
                    ObjectMetadata o = p.metadata();
                    out.writeByte(PUT);
                    writeString(out, o.id().bucket());
                    writeString(out, o.id().key());
                    out.writeLong(o.size());
                    writeString(out, o.contentType());
                    writeString(out, o.etag());
                    out.writeLong(o.version());
                    out.writeLong(o.lastModified().getEpochSecond());
                    out.writeInt(o.lastModified().getNano());
                    out.writeInt(o.userMetadata().size());
                    for (var e : o.userMetadata().entrySet()) {
                        writeString(out, e.getKey());
                        writeString(out, e.getValue());
                    }
                }
                case Mutation.Delete d -> {
                    out.writeByte(DELETE);
                    writeString(out, d.id().bucket());
                    writeString(out, d.id().key());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e); // cannot happen with an in-memory stream
        }
        return bytes.toByteArray();
    }

    static Mutation decode(byte[] payload) throws IOException {
        var in = new DataInputStream(new java.io.ByteArrayInputStream(payload));
        byte type = in.readByte();
        ObjectId id = new ObjectId(readString(in), readString(in));
        switch (type) {
            case PUT -> {
                long size = in.readLong();
                String contentType = readString(in);
                String etag = readString(in);
                long version = in.readLong();
                Instant modified = Instant.ofEpochSecond(in.readLong(), in.readInt());
                int n = in.readInt();
                Map<String, String> user = new HashMap<>();
                for (int i = 0; i < n; i++) user.put(readString(in), readString(in));
                return new Mutation.Put(new ObjectMetadata(id, size, contentType, etag, user, version, modified));
            }
            case DELETE -> {
                return new Mutation.Delete(id);
            }
            default -> throw new IOException("unknown record type " + type);
        }
    }

    private static byte[] frame(byte[] payload) {
        CRC32 crc = new CRC32();
        crc.update(payload);
        return ByteBuffer.allocate(8 + payload.length)
                .putInt(payload.length).putInt((int) crc.getValue()).put(payload).array();
    }

    /**
     * Reads frames from {@code file}, passing each to {@code sink}. Returns the
     * offset just past the last valid frame; stops early at a torn or corrupt frame.
     */
    private static long read(Path file, byte[] magic, Consumer<Mutation> sink) throws IOException {
        long size = Files.size(file);
        try (InputStream raw = Files.newInputStream(file);
             var in = new DataInputStream(new BufferedInputStream(raw, 1 << 16))) {
            byte[] header = in.readNBytes(magic.length);
            if (!Arrays.equals(header, magic)) throw new IOException("not a metadata-service file: " + file);
            long pos = magic.length;
            while (size - pos >= 8) {
                int len = in.readInt();
                int crc = in.readInt();
                if (len < 1 || len > MAX_FRAME || len > size - pos - 8) break;
                byte[] payload = in.readNBytes(len);
                if (payload.length != len) break;
                CRC32 c = new CRC32();
                c.update(payload);
                if ((int) c.getValue() != crc) break;
                sink.accept(decode(payload));
                pos += 8 + len;
            }
            return pos;
        } catch (EOFException e) {
            throw new IOException("unexpected end of " + file, e);
        }
    }

    private static void writeString(DataOutputStream out, String s) throws IOException {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    private static String readString(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0 || len > MAX_FRAME) throw new IOException("bad string length " + len);
        return new String(in.readNBytes(len), StandardCharsets.UTF_8);
    }

    private static void writeFully(FileChannel ch, byte[] data) throws IOException {
        ByteBuffer buf = ByteBuffer.wrap(data);
        while (buf.hasRemaining()) ch.write(buf);
    }

    /** Makes a rename or file creation durable. Not supported on every platform. */
    private static void syncDir(Path dir) {
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException ignored) {
            // e.g. not possible on Windows; the data files themselves were already forced
        }
    }
}
