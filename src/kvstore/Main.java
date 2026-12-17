package kvstore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;

/**
 * CLI & Server entry point for Concurrent Key-Value Store & WAL Engine.
 */
public final class Main {

    public static void main(String[] args) throws IOException {
        if (args.length > 0 && "--demo".equals(args[0])) {
            runBenchmarkAndRecoveryDemo();
            return;
        }

        int port = 8090;
        for (int i = 0; i < args.length - 1; i++) {
            if ("--port".equals(args[i])) {
                port = Integer.parseInt(args[i + 1]);
            }
        }

        Path walPath = Paths.get("data", "wal.log");
        Path webIndex = Paths.get("web", "index.html");
        ConcurrentKVStore store = new ConcurrentKVStore(walPath);
        KVHttpServer httpServer = new KVHttpServer("127.0.0.1", port, store, webIndex);
        httpServer.start();

        System.out.println("ConcurrentKVStore API & Web Console running at http://127.0.0.1:" + httpServer.getPort());
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            httpServer.stop();
            store.close();
        }));
    }

    private static void runBenchmarkAndRecoveryDemo() throws IOException {
        Path tempDir = Files.createTempDirectory("kvstore-demo-");
        Path walPath = tempDir.resolve("demo-wal.log");

        long startNs = System.nanoTime();
        try (ConcurrentKVStore store = new ConcurrentKVStore(walPath, System::currentTimeMillis, false)) {
            for (int i = 0; i < 2000; i++) {
                store.set("user:" + (i % 500), "payload-" + i, 0L);
            }
            store.executeTransaction(Arrays.asList(
                    ConcurrentKVStore.TxCommand.set("session:abc", "active", 60_000L),
                    ConcurrentKVStore.TxCommand.delete("user:0")));
            store.compactLog();
            ConcurrentKVStore.StoreStats stats = store.stats();
            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
            System.out.printf(
                    "[KVStore Demo] 2000 WAL writes + compaction in %d ms | Live keys: %d | WAL bytes: %d%n",
                    elapsedMs, stats.liveKeys, stats.walBytes);
        }

        // Verify crash recovery on fresh instance replaying compacted WAL
        try (ConcurrentKVStore recovered = new ConcurrentKVStore(walPath, System::currentTimeMillis, false)) {
            System.out.println("[KVStore Recovery] Recovered keys: " + recovered.stats().liveKeys
                    + " | session:abc=" + recovered.get("session:abc").orElse("missing"));
        }
    }
}
