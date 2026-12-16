package io.github.aaf091.metadata;

import static org.junit.jupiter.api.Assertions.*;

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PersistenceTest {

    private static final List<String> SHARDS = List.of("s0", "s1", "s2");

    @TempDir
    Path dir;

    private final List<MetadataService> open = new ArrayList<>();

    @AfterEach
    void closeAll() {
        for (MetadataService s : open) {
            try {
                s.close();
            } catch (RuntimeException ignored) {
                // already closed
            }
        }
    }

    private MetadataService openSvc() {
        return openSvc(SHARDS, MetadataService.DEFAULT_CHECKPOINT_BYTES);
    }

    private MetadataService openSvc(List<String> shards, long checkpointBytes) {
        return openSvc(shards, checkpointBytes, DiskStore.Fsync.ALWAYS);
    }

    /**
     * Bulk tests use Fsync.NEVER to stay fast: they test recovery logic, and
     * close() still forces everything to disk before the "restart".
     */
    private MetadataService openFast(long checkpointBytes) {
        return openSvc(SHARDS, checkpointBytes, DiskStore.Fsync.NEVER);
    }

    private MetadataService openSvc(List<String> shards, long checkpointBytes, DiskStore.Fsync fsync) {
        MetadataService s = MetadataService.open(dir, shards, 64, Clock.systemUTC(), fsync, checkpointBytes);
        open.add(s);
        return s;
    }

    /** Close and reopen, as a clean restart would. */
    private MetadataService restart(MetadataService s) {
        s.close();
        return openSvc();
    }

    private static ObjectId id(String key) { return new ObjectId("b", key); }

    private static MetadataWrite w(long size) { return MetadataWrite.of(size, "text/plain", "e" + size); }

    private Path wal() { return dir.resolve(DiskStore.WAL); }

    @Test
    void dataSurvivesRestart() {
        MetadataService s = openSvc();
        ObjectMetadata written = s.put(id("a"), new MetadataWrite(5, "image/png", "etag-1",
                Map.of("owner", "ana", "note", "héllo ✓")));
        s.put(id("b"), w(1));
        s.put(id("b"), w(2));

        MetadataService r = restart(s);
        assertEquals(written, r.get(id("a")).orElseThrow(), "every field, incl. timestamp and user metadata");
        assertEquals(2, r.get(id("b")).orElseThrow().version());
        assertEquals(2, r.get(id("b")).orElseThrow().size());
        assertEquals(3, r.put(id("b"), w(3), 2).version(), "versions continue after restart");
    }

    @Test
    void deletesSurviveRestart() {
        MetadataService s = openSvc();
        s.put(id("a"), w(1));
        s.put(id("b"), w(1));
        s.delete(id("a"));
        MetadataService r = restart(s);
        assertTrue(r.get(id("a")).isEmpty());
        assertTrue(r.get(id("b")).isPresent());
    }

    @Test
    void failedConditionalWritesAreNotLogged() {
        MetadataService s = openSvc();
        s.put(id("a"), w(1));
        long size = s.walSize();
        assertThrows(VersionConflictException.class, () -> s.put(id("a"), w(2), 7));
        assertThrows(VersionConflictException.class, () -> s.delete(id("a"), 7));
        s.delete(id("missing"));
        assertEquals(size, s.walSize());
        assertEquals(1, restart(s).get(id("a")).orElseThrow().size());
    }

    @Test
    void restartWithDifferentShardsKeepsEverything() {
        MetadataService s = openFast(MetadataService.DEFAULT_CHECKPOINT_BYTES);
        for (int i = 0; i < 500; i++) s.put(id("k" + i), w(i));
        s.close();
        MetadataService r = openSvc(List.of("x", "y", "z", "w", "v"), MetadataService.DEFAULT_CHECKPOINT_BYTES);
        for (int i = 0; i < 500; i++) assertEquals(i, r.get(id("k" + i)).orElseThrow().size());
        assertEquals(500, r.shardSizes().values().stream().mapToInt(Integer::intValue).sum());
    }

    @Test
    void checkpointEmptiesLogAndKeepsData() {
        MetadataService s = openSvc();
        for (int i = 0; i < 100; i++) s.put(id("k" + i), w(i));
        s.delete(id("k0"));
        assertTrue(s.walSize() > DiskStore.WAL_MAGIC.length);
        s.checkpoint();
        assertEquals(DiskStore.WAL_MAGIC.length, s.walSize());
        assertTrue(Files.exists(dir.resolve(DiskStore.SNAPSHOT)));
        s.put(id("after"), w(7));

        MetadataService r = restart(s);
        assertTrue(r.get(id("k0")).isEmpty());
        for (int i = 1; i < 100; i++) assertEquals(i, r.get(id("k" + i)).orElseThrow().size());
        assertEquals(7, r.get(id("after")).orElseThrow().size());
    }

    @Test
    void automaticCheckpointWhenLogGrows() {
        MetadataService s = openFast(4 * 1024);
        for (int i = 0; i < 1000; i++) s.put(id("k" + (i % 50)), w(i));
        assertTrue(Files.exists(dir.resolve(DiskStore.SNAPSHOT)), "a checkpoint should have run");
        assertTrue(s.walSize() < 4 * 1024 + 200, "log stays near the limit, was " + s.walSize());
        MetadataService r = restart(s);
        for (int i = 950; i < 1000; i++) {
            ObjectMetadata m = r.get(id("k" + (i % 50))).orElseThrow();
            assertEquals(i, m.size());
            assertEquals(20, m.version());
        }
    }

    @Test
    void crashBeforeLogTruncationReplaysSafely() throws Exception {
        // Simulates dying after the new snapshot is in place but before the log is
        // emptied: the old log is replayed over a snapshot that already contains it.
        MetadataService s = openSvc();
        for (int i = 0; i < 50; i++) s.put(id("k" + i), w(i));
        s.delete(id("k3"));
        s.put(id("k4"), w(400));
        Path saved = dir.resolve("wal.saved");
        Files.copy(wal(), saved);
        s.checkpoint();
        s.close();
        Files.copy(saved, wal(), StandardCopyOption.REPLACE_EXISTING);
        Files.delete(saved);

        MetadataService r = openSvc();
        assertTrue(r.get(id("k3")).isEmpty());
        assertEquals(400, r.get(id("k4")).orElseThrow().size());
        assertEquals(2, r.get(id("k4")).orElseThrow().version());
        assertEquals(49, r.shardSizes().values().stream().mapToInt(Integer::intValue).sum());
    }

    @Test
    void tornTailIsDroppedAndWritesContinue() throws Exception {
        MetadataService s = openSvc();
        s.put(id("a"), w(1));
        s.put(id("b"), w(2));
        long goodSize = Files.size(wal());
        s.put(id("c"), w(3));
        s.close();
        // Cut the last record in half, as a crash mid-write would.
        long full = Files.size(wal());
        try (var ch = java.nio.channels.FileChannel.open(wal(), StandardOpenOption.WRITE)) {
            ch.truncate(goodSize + (full - goodSize) / 2);
        }

        MetadataService r = openSvc();
        assertTrue(r.get(id("a")).isPresent());
        assertTrue(r.get(id("b")).isPresent());
        assertTrue(r.get(id("c")).isEmpty(), "the torn record is dropped");
        assertEquals(goodSize, Files.size(wal()), "torn bytes are trimmed");

        r.put(id("d"), w(4));
        MetadataService again = restart(r);
        assertTrue(again.get(id("d")).isPresent(), "writes after recovery are readable on the next restart");
        assertTrue(again.get(id("a")).isPresent());
    }

    @Test
    void corruptLastRecordIsDropped() throws Exception {
        MetadataService s = openSvc();
        s.put(id("a"), w(1));
        s.put(id("b"), w(2));
        s.close();
        byte[] bytes = Files.readAllBytes(wal());
        bytes[bytes.length - 1] ^= 0x5A; // flip bits in the last record's payload
        Files.write(wal(), bytes);

        MetadataService r = openSvc();
        assertTrue(r.get(id("a")).isPresent());
        assertTrue(r.get(id("b")).isEmpty());
    }

    @Test
    void garbageAppendedToLogIsIgnored() throws Exception {
        MetadataService s = openSvc();
        s.put(id("a"), w(1));
        s.close();
        Files.write(wal(), new byte[] {0, 0, 0, 9, 1, 2, 3}, StandardOpenOption.APPEND);
        assertTrue(openSvc().get(id("a")).isPresent());
    }

    @Test
    void emptyOrHeaderlessLogIsRecreated() throws Exception {
        Files.write(wal(), new byte[] {'M', 'D'});
        MetadataService s = openSvc();
        s.put(id("a"), w(1));
        assertTrue(restart(s).get(id("a")).isPresent());
    }

    @Test
    void wrongFileIsRejected() throws Exception {
        Files.writeString(wal(), "this is not a log file at all");
        assertThrows(UncheckedIOException.class, this::openSvc);
    }

    @Test
    void corruptSnapshotIsRejected() throws Exception {
        MetadataService s = openSvc();
        s.put(id("a"), w(1));
        s.checkpoint();
        s.close();
        Path snap = dir.resolve(DiskStore.SNAPSHOT);
        byte[] bytes = Files.readAllBytes(snap);
        bytes[bytes.length - 1] ^= 0x5A;
        Files.write(snap, bytes);
        assertThrows(UncheckedIOException.class, this::openSvc, "a bad snapshot must not silently lose data");
    }

    @Test
    void leftoverTempSnapshotIsIgnored() throws Exception {
        MetadataService s = openSvc();
        s.put(id("a"), w(1));
        s.close();
        Files.writeString(dir.resolve(DiskStore.SNAPSHOT + ".tmp"), "half-written");
        assertTrue(openSvc().get(id("a")).isPresent());
        assertFalse(Files.exists(dir.resolve(DiskStore.SNAPSHOT + ".tmp")));
    }

    @Test
    void directoryCannotBeOpenedTwice() {
        openSvc();
        var e = assertThrows(UncheckedIOException.class, this::openSvc);
        assertTrue(e.getCause().getMessage().contains("already in use"), e.getCause().getMessage());
    }

    @Test
    void writesAfterCloseFail() {
        MetadataService s = openSvc();
        s.close();
        assertThrows(IllegalStateException.class, () -> s.put(id("a"), w(1)));
    }

    @Test
    void concurrentWritersAllRecovered() throws Exception {
        MetadataService s = openFast(32 * 1024); // small limit so checkpoints run during the writes
        int threads = 6, per = 400;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<?>> fs = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            int tid = t;
            fs.add(pool.submit(() -> {
                for (int i = 0; i < per; i++) {
                    s.put(id("t" + tid + "-" + (i % 100)), w(i));
                    if (i % 7 == 0) s.delete(id("t" + tid + "-" + ((i + 50) % 100)));
                }
                return null;
            }));
        }
        for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS);
        pool.shutdown();

        var expected = new java.util.HashMap<ObjectId, ObjectMetadata>();
        for (int t = 0; t < threads; t++) {
            for (int k = 0; k < 100; k++) {
                ObjectId oid = id("t" + t + "-" + k);
                s.get(oid).ifPresent(m -> expected.put(oid, m));
            }
        }
        MetadataService r = restart(s);
        for (var e : expected.entrySet()) assertEquals(e.getValue(), r.get(e.getKey()).orElse(null));
        assertEquals(expected.size(), r.shardSizes().values().stream().mapToInt(Integer::intValue).sum());
    }

    @Test
    void inMemoryServiceIsNotPersistent() {
        MetadataService m = new MetadataService(SHARDS);
        assertFalse(m.isPersistent());
        assertEquals(0, m.walSize());
        m.checkpoint(); // no-op
        m.close(); // no-op
    }

    @Test
    void encodingRoundTrips() throws Exception {
        var m = new ObjectMetadata(new ObjectId("bü", "k/ä"), 42, "t", "", Map.of("x", ""), 9,
                java.time.Instant.parse("2026-01-02T03:04:05.123456789Z"));
        assertEquals(new Mutation.Put(m), DiskStore.decode(DiskStore.encode(new Mutation.Put(m))));
        var d = new Mutation.Delete(new ObjectId("b", "k"));
        assertEquals(d, DiskStore.decode(DiskStore.encode(d)));
    }
}
