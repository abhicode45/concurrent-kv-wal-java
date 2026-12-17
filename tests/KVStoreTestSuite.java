import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

import kvstore.ConcurrentKVStore;
import kvstore.KVHttpServer;

/**
 * Zero-dependency unit and HTTP integration test suite for ConcurrentKVStore.
 */
public final class KVStoreTestSuite {

    private static void assertTrue(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("Assertion failed: " + msg);
        }
    }

    private static void assertEquals(Object expected, Object actual, String msg) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(msg + " | expected=" + expected + ", actual=" + actual);
        }
    }

    private static void testCrudAndPrefixSearch() throws IOException {
        Path tmp = Files.createTempDirectory("kv-crud-");
        try (ConcurrentKVStore store = new ConcurrentKVStore(tmp.resolve("wal.log"), () -> 1000L, false)) {
            store.set("user:2", "bob", 0L);
            store.set("user:1", "alice", 0L);
            store.set("config:env", "prod", 0L);

            assertEquals(Optional.of("alice"), store.get("user:1"), "get user:1");
            store.set("user:1", "alice-v2", 0L);
            assertEquals(Optional.of("alice-v2"), store.get("user:1"), "overwrite user:1");

            assertEquals(Arrays.asList("user:1", "user:2"), store.keys("user:"), "prefix query");
            assertTrue(store.delete("user:2"), "delete existing key");
            assertTrue(!store.delete("user:2"), "delete missing key returns false");
            assertEquals(Optional.empty(), store.get("user:2"), "deleted key absent");
        }
    }

    private static void testDeterministicTtlExpiration() throws IOException {
        Path tmp = Files.createTempDirectory("kv-ttl-");
        AtomicLong fakeClock = new AtomicLong(10_000L);
        try (ConcurrentKVStore store = new ConcurrentKVStore(tmp.resolve("wal.log"), fakeClock::get, false)) {
            store.set("otp:42", "991122", 500L);
            fakeClock.set(10_400L);
            assertEquals(Optional.of("991122"), store.get("otp:42"), "valid before ttl");

            fakeClock.set(10_500L);
            assertEquals(Optional.empty(), store.get("otp:42"), "expired at ttl boundary");
            assertEquals(0, store.keys("otp:").size(), "expired key excluded from keys()");
        }
    }

    private static void testWalCrashRecoveryAndCompaction() throws IOException {
        Path tmp = Files.createTempDirectory("kv-wal-");
        Path wal = tmp.resolve("wal.log");
        AtomicLong fakeClock = new AtomicLong(1_000L);

        try (ConcurrentKVStore s1 = new ConcurrentKVStore(wal, fakeClock::get, false)) {
            for (int i = 0; i < 50; i++) {
                s1.set("hot:key", "v" + i, 0L);
            }
            s1.set("temp:key", "ephemeral", 100L);
            s1.set("perm:key", "value\nwith newline", 0L);
            s1.set("del:key", "gone", 0L);
            s1.delete("del:key");
        }

        long rawSize = Files.size(wal);
        fakeClock.set(1_200L); // expire temp:key

        try (ConcurrentKVStore s2 = new ConcurrentKVStore(wal, fakeClock::get, false)) {
            assertEquals(Optional.of("v49"), s2.get("hot:key"), "recovered latest overwrite");
            assertEquals(Optional.of("value\nwith newline"), s2.get("perm:key"), "newline value preserved");
            assertEquals(Optional.empty(), s2.get("temp:key"), "expired ttl skipped during replay");
            assertEquals(Optional.empty(), s2.get("del:key"), "deleted key stays deleted");

            s2.compactLog();
            long compactedSize = Files.size(wal);
            assertTrue(compactedSize < rawSize, "compaction reduces WAL size");
        }

        try (ConcurrentKVStore s3 = new ConcurrentKVStore(wal, fakeClock::get, false)) {
            assertEquals(2, s3.stats().liveKeys, "post-compaction replay restores exact live keys");
            assertEquals(Optional.of("v49"), s3.get("hot:key"), "post-compaction value intact");
        }
    }

    private static void testAtomicTransactionAndValidation() throws IOException {
        Path tmp = Files.createTempDirectory("kv-tx-");
        try (ConcurrentKVStore store = new ConcurrentKVStore(tmp.resolve("wal.log"), () -> 5_000L, false)) {
            store.set("acct:A", "100", 0L);
            store.executeTransaction(Arrays.asList(
                    ConcurrentKVStore.TxCommand.set("acct:A", "70", 0L),
                    ConcurrentKVStore.TxCommand.set("acct:B", "30", 0L)));
            assertEquals(Optional.of("70"), store.get("acct:A"), "tx updated A");
            assertEquals(Optional.of("30"), store.get("acct:B"), "tx created B");

            boolean rejected = false;
            try {
                store.executeTransaction(Arrays.asList(
                        ConcurrentKVStore.TxCommand.set("acct:A", "0", 0L),
                        ConcurrentKVStore.TxCommand.set(" ", "bad", 0L)));
            } catch (IllegalArgumentException expected) {
                rejected = true;
            }
            assertTrue(rejected, "invalid tx batch rejected atomically");
            assertEquals(Optional.of("70"), store.get("acct:A"), "state unchanged after failed tx");
        }
    }

    private static void testMultithreadedConcurrency() throws Exception {
        Path tmp = Files.createTempDirectory("kv-mt-");
        try (ConcurrentKVStore store = new ConcurrentKVStore(tmp.resolve("wal.log"), System::currentTimeMillis, false)) {
            ExecutorService pool = Executors.newFixedThreadPool(8);
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int t = 0; t < 8; t++) {
                final int tid = t;
                tasks.add(() -> {
                    for (int i = 0; i < 100; i++) {
                        String key = "k:" + tid + ":" + (i % 10);
                        store.set(key, "val-" + i, 0L);
                        assertTrue(store.get(key).isPresent(), "concurrent read hits key");
                    }
                    return null;
                });
            }
            List<Future<Void>> futures = pool.invokeAll(tasks);
            for (Future<Void> f : futures) {
                f.get();
            }
            pool.shutdownNow();
            assertEquals(80, store.stats().liveKeys, "8 threads x 10 distinct keys = 80 keys");
        }
    }

    private static void testHttpApiIntegration() throws Exception {
        Path tmp = Files.createTempDirectory("kv-http-");
        try (ConcurrentKVStore store = new ConcurrentKVStore(tmp.resolve("wal.log"), System::currentTimeMillis, false)) {
            KVHttpServer server = new KVHttpServer("127.0.0.1", 0, store, null);
            server.start();
            try {
                String base = "http://127.0.0.1:" + server.getPort();
                HttpClient client = HttpClient.newHttpClient();

                HttpResponse<String> putResp = client.send(
                        HttpRequest.newBuilder(URI.create(base + "/api/kv/session:1"))
                                .header("Content-Type", "application/json")
                                .PUT(HttpRequest.BodyPublishers.ofString("{\"value\":\"jwt-ok\",\"ttl_ms\":0}"))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, putResp.statusCode(), "HTTP PUT status");

                HttpResponse<String> getResp = client.send(
                        HttpRequest.newBuilder(URI.create(base + "/api/kv/session:1")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, getResp.statusCode(), "HTTP GET status");
                assertTrue(getResp.body().contains("jwt-ok"), "HTTP GET body contains value");

                HttpResponse<String> txResp = client.send(
                        HttpRequest.newBuilder(URI.create(base + "/api/tx"))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(
                                        "{\"ops\":[{\"op\":\"SET\",\"key\":\"tx:1\",\"value\":\"v1\"},"
                                                + "{\"op\":\"DEL\",\"key\":\"session:1\"}]}"))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, txResp.statusCode(), "HTTP POST /api/tx status");

                HttpResponse<String> healthResp = client.send(
                        HttpRequest.newBuilder(URI.create(base + "/api/health")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, healthResp.statusCode(), "HTTP health status");
                assertTrue(healthResp.body().contains("\"live_keys\":1"), "HTTP health reports live_keys=1");
            } finally {
                server.stop();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        testCrudAndPrefixSearch();
        testDeterministicTtlExpiration();
        testWalCrashRecoveryAndCompaction();
        testAtomicTransactionAndValidation();
        testMultithreadedConcurrency();
        testHttpApiIntegration();
        System.out.println("All Java ConcurrentKVStore unit & HTTP integration tests PASSED (6/6 suites).");
    }
}
