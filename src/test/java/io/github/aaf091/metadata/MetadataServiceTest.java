package io.github.aaf091.metadata;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class MetadataServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-16T12:00:00Z");
    private MetadataService svc;

    @BeforeEach
    void setUp() {
        svc = new MetadataService(List.of("s0", "s1", "s2", "s3"), 64, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static ObjectId id(String key) { return new ObjectId("photos", key); }

    private static MetadataWrite w(long size) { return MetadataWrite.of(size, "image/jpeg", "etag-" + size); }

    @Nested
    class Crud {
        @Test
        void putThenGet() {
            ObjectMetadata stored = svc.put(id("a.jpg"),
                    new MetadataWrite(10, "image/jpeg", "e1", Map.of("camera", "x100")));
            assertEquals(1, stored.version());
            assertEquals(NOW, stored.lastModified());
            assertEquals(stored, svc.get(id("a.jpg")).orElseThrow());
            assertEquals("x100", stored.userMetadata().get("camera"));
        }

        @Test
        void getMissingIsEmpty() {
            assertTrue(svc.get(id("nope")).isEmpty());
        }

        @Test
        void overwriteBumpsVersion() {
            svc.put(id("a"), w(1));
            svc.put(id("a"), w(2));
            ObjectMetadata m = svc.put(id("a"), w(3));
            assertEquals(3, m.version());
            assertEquals(3, svc.get(id("a")).orElseThrow().size());
        }

        @Test
        void deleteRemovesAndReturnsOld() {
            svc.put(id("a"), w(1));
            assertEquals(1, svc.delete(id("a")).orElseThrow().size());
            assertTrue(svc.get(id("a")).isEmpty());
            assertTrue(svc.delete(id("a")).isEmpty());
        }

        @Test
        void bucketsAreIsolated() {
            svc.put(new ObjectId("b1", "k"), w(1));
            assertTrue(svc.get(new ObjectId("b2", "k")).isEmpty());
        }

        @Test
        void userMetadataIsDefensivelyCopied() {
            var mutable = new java.util.HashMap<String, String>();
            mutable.put("k", "v");
            svc.put(id("a"), new MetadataWrite(1, "t", "e", mutable));
            mutable.put("k", "changed");
            assertEquals("v", svc.get(id("a")).orElseThrow().userMetadata().get("k"));
        }

        @Test
        void rejectsInvalidInput() {
            assertThrows(IllegalArgumentException.class, () -> new ObjectId("", "k"));
            assertThrows(IllegalArgumentException.class, () -> new ObjectId("b", ""));
            assertThrows(IllegalArgumentException.class, () -> new ObjectId("b\u0000x", "k"));
            assertThrows(IllegalArgumentException.class, () -> svc.put(id("a"), w(-1)));
            assertThrows(IllegalArgumentException.class, () -> new MetadataService(List.of()));
            assertThrows(IllegalArgumentException.class, () -> new MetadataService(List.of("a", "a")));
        }
    }

    @Nested
    class ConditionalWrites {
        @Test
        void createOnlySucceedsOnce() {
            svc.put(id("a"), w(1), MetadataService.MUST_NOT_EXIST);
            var ex = assertThrows(VersionConflictException.class,
                    () -> svc.put(id("a"), w(2), MetadataService.MUST_NOT_EXIST));
            assertEquals(0, ex.expected());
            assertEquals(1, ex.actual());
            assertEquals(1, svc.get(id("a")).orElseThrow().size(), "failed write must not change state");
        }

        @Test
        void compareAndSet() {
            long v = svc.put(id("a"), w(1)).version();
            long v2 = svc.put(id("a"), w(2), v).version();
            assertEquals(v + 1, v2);
            assertThrows(VersionConflictException.class, () -> svc.put(id("a"), w(3), v));
        }

        @Test
        void conditionalDelete() {
            svc.put(id("a"), w(1));
            assertThrows(VersionConflictException.class, () -> svc.delete(id("a"), 5));
            assertTrue(svc.get(id("a")).isPresent());
            assertTrue(svc.delete(id("a"), 1).isPresent());
            assertThrows(VersionConflictException.class, () -> svc.delete(id("a"), 1));
        }

        @Test
        void recreateAfterDeleteRestartsAtVersionOne() {
            svc.put(id("a"), w(1));
            svc.put(id("a"), w(2));
            svc.delete(id("a"));
            assertEquals(1, svc.put(id("a"), w(3), MetadataService.MUST_NOT_EXIST).version());
        }

        @Test
        void concurrentCasHasExactlyOneWinnerPerRound() throws Exception {
            svc.put(id("counter"), w(0));
            int threads = 8, rounds = 200;
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            AtomicInteger successes = new AtomicInteger();
            List<Future<?>> fs = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                fs.add(pool.submit(() -> {
                    for (int i = 0; i < rounds; i++) {
                        while (true) {
                            ObjectMetadata cur = svc.get(id("counter")).orElseThrow();
                            try {
                                svc.put(id("counter"), w(cur.size() + 1), cur.version());
                                successes.incrementAndGet();
                                break;
                            } catch (VersionConflictException retry) {
                                // lost the race; reread and retry
                            }
                        }
                    }
                }));
            }
            for (Future<?> f : fs) f.get(30, TimeUnit.SECONDS);
            pool.shutdown();
            ObjectMetadata end = svc.get(id("counter")).orElseThrow();
            assertEquals(threads * rounds, successes.get());
            assertEquals(threads * rounds, end.size(), "no lost updates");
            assertEquals(threads * rounds + 1, end.version());
        }
    }

    @Nested
    class Listing {
        @BeforeEach
        void seed() {
            for (String k : List.of("2025/a", "2025/b", "2026/a", "2026/b", "2026/c", "other")) {
                svc.put(id(k), w(1));
            }
            svc.put(new ObjectId("videos", "2026/z"), w(1));
        }

        private List<String> keys(ListResult r) {
            return r.items().stream().map(m -> m.id().key()).toList();
        }

        @Test
        void listsWholeBucketInOrder() {
            ListResult r = svc.list("photos", null, null, 100);
            assertEquals(List.of("2025/a", "2025/b", "2026/a", "2026/b", "2026/c", "other"), keys(r));
            assertFalse(r.truncated());
            assertTrue(r.nextStartAfter().isEmpty());
        }

        @Test
        void filtersByPrefix() {
            assertEquals(List.of("2026/a", "2026/b", "2026/c"), keys(svc.list("photos", "2026/", null, 100)));
            assertEquals(List.of(), keys(svc.list("photos", "1999/", null, 100)));
        }

        @Test
        void paginates() {
            ListResult p1 = svc.list("photos", "2026/", null, 2);
            assertEquals(List.of("2026/a", "2026/b"), keys(p1));
            assertTrue(p1.truncated());
            ListResult p2 = svc.list("photos", "2026/", p1.nextStartAfter().orElseThrow(), 2);
            assertEquals(List.of("2026/c"), keys(p2));
            assertFalse(p2.truncated());
        }

        @Test
        void exactlyFullPageIsNotTruncated() {
            ListResult r = svc.list("photos", "2026/", null, 3);
            assertEquals(3, r.items().size());
            assertFalse(r.truncated());
        }

        @Test
        void startAfterBeforePrefixIsIgnored() {
            assertEquals(List.of("2026/a", "2026/b", "2026/c"), keys(svc.list("photos", "2026/", "0000", 100)));
        }

        @Test
        void unknownBucketIsEmpty() {
            assertTrue(svc.list("nope", null, null, 10).items().isEmpty());
        }

        @Test
        void rejectsBadLimit() {
            assertThrows(IllegalArgumentException.class, () -> svc.list("photos", null, null, 0));
            assertThrows(IllegalArgumentException.class,
                    () -> svc.list("photos", null, null, MetadataService.MAX_LIST_LIMIT + 1));
        }

        @Test
        void paginationAcrossManyShardsVisitsEveryKeyOnce() {
            for (int i = 0; i < 500; i++) svc.put(id(String.format("bulk/%04d", i)), w(i));
            Set<String> seen = new HashSet<>();
            List<String> order = new ArrayList<>();
            String after = null;
            do {
                ListResult r = svc.list("photos", "bulk/", after, 37);
                for (ObjectMetadata m : r.items()) {
                    assertTrue(seen.add(m.id().key()), "duplicate " + m.id());
                    order.add(m.id().key());
                }
                after = r.nextStartAfter().orElse(null);
            } while (after != null);
            assertEquals(500, seen.size());
            assertEquals(order.stream().sorted().toList(), order);
        }
    }

    @Nested
    class Sharding {
        @Test
        void routingIsDeterministic() {
            var other = new MetadataService(List.of("s0", "s1", "s2", "s3"), 64, Clock.systemUTC());
            for (int i = 0; i < 100; i++) {
                ObjectId oid = id("k" + i);
                assertEquals(svc.shardOf(oid), other.shardOf(oid));
            }
        }

        @Test
        void keysSpreadAcrossAllShards() {
            int n = 20_000;
            for (int i = 0; i < n; i++) svc.put(id("k" + i), w(i));
            Map<String, Integer> sizes = svc.shardSizes();
            assertEquals(n, sizes.values().stream().mapToInt(Integer::intValue).sum());
            int expected = n / 4;
            sizes.forEach((shard, count) ->
                    assertTrue(count > expected * 0.6 && count < expected * 1.4,
                            shard + " holds " + count + ", expected about " + expected));
        }

        @Test
        void addingShardMovesOnlyAFractionAndKeepsData() {
            int n = 10_000;
            for (int i = 0; i < n; i++) svc.put(id("k" + i), w(i));
            Map<ObjectId, String> before = new java.util.HashMap<>();
            for (int i = 0; i < n; i++) before.put(id("k" + i), svc.shardOf(id("k" + i)));

            int moved = svc.addShard("s4");

            // Ideal is n/5 = 2000. Allow slack for hash variance.
            assertTrue(moved > n * 0.10 && moved < n * 0.30, "moved " + moved);
            int changed = 0;
            for (int i = 0; i < n; i++) {
                ObjectId oid = id("k" + i);
                ObjectMetadata m = svc.get(oid).orElseThrow(() -> new AssertionError("lost " + oid));
                assertEquals(oid, m.id());
                String now = svc.shardOf(oid);
                if (!now.equals(before.get(oid))) {
                    changed++;
                    assertEquals("s4", now, "keys may only move to the new shard");
                }
            }
            assertEquals(moved, changed);
            assertEquals(n, svc.shardSizes().values().stream().mapToInt(Integer::intValue).sum());
        }

        @Test
        void removingShardRehomesItsKeys() {
            int n = 5_000;
            for (int i = 0; i < n; i++) svc.put(id("k" + i), w(i));
            int held = svc.shardSizes().get("s2");
            assertEquals(held, svc.removeShard("s2"));
            assertFalse(svc.shardSizes().containsKey("s2"));
            for (int i = 0; i < n; i++) assertEquals(i, svc.get(id("k" + i)).orElseThrow().size());
            assertEquals(n, countAll());
        }

        private int countAll() {
            int c = 0;
            String after = null;
            do {
                ListResult r = svc.list("photos", null, after, 1000);
                c += r.items().size();
                after = r.nextStartAfter().orElse(null);
            } while (after != null);
            return c;
        }

        @Test
        void topologyErrors() {
            assertThrows(IllegalArgumentException.class, () -> svc.addShard("s0"));
            assertThrows(IllegalArgumentException.class, () -> svc.removeShard("nope"));
            var single = new MetadataService(List.of("only"));
            assertThrows(IllegalStateException.class, () -> single.removeShard("only"));
        }

        @Test
        void versionsSurviveRebalance() {
            for (int i = 0; i < 1000; i++) {
                svc.put(id("k" + i), w(1));
                svc.put(id("k" + i), w(2));
            }
            svc.addShard("s4");
            for (int i = 0; i < 1000; i++) {
                assertEquals(3, svc.put(id("k" + i), w(3), 2).version());
            }
        }

        @Test
        void writesDuringRebalanceAreNotLost() throws Exception {
            int writers = 4, perWriter = 2_000;
            ExecutorService pool = Executors.newFixedThreadPool(writers + 1);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> fs = new ArrayList<>();
            for (int t = 0; t < writers; t++) {
                int tid = t;
                fs.add(pool.submit(() -> {
                    start.await();
                    for (int i = 0; i < perWriter; i++) svc.put(id("w" + tid + "-" + i), w(i));
                    return null;
                }));
            }
            fs.add(pool.submit(() -> {
                start.await();
                svc.addShard("s4");
                svc.addShard("s5");
                svc.removeShard("s0");
                return null;
            }));
            start.countDown();
            for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS);
            pool.shutdown();

            IntStream.range(0, writers).forEach(t -> {
                for (int i = 0; i < perWriter; i++) {
                    ObjectId oid = id("w" + t + "-" + i);
                    assertEquals(i, svc.get(oid).orElseThrow(() -> new AssertionError("lost " + oid)).size());
                }
            });
            assertEquals(writers * perWriter, countAll());
        }
    }
}
