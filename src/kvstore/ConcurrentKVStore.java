package kvstore;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongSupplier;

/**
 * Thread-safe in-memory Key-Value store with TTL expiration, atomic batch
 * transactions, and Write-Ahead Log (WAL) crash recovery and compaction.
 */
public final class ConcurrentKVStore implements AutoCloseable {

    public static final class TxCommand {
        private final WriteAheadLog.OpType op;
        private final String key;
        private final String value;
        private final long ttlMs;

        private TxCommand(WriteAheadLog.OpType op, String key, String value, long ttlMs) {
            this.op = op;
            this.key = key;
            this.value = value;
            this.ttlMs = ttlMs;
        }

        public static TxCommand set(String key, String value, long ttlMs) {
            return new TxCommand(WriteAheadLog.OpType.SET, key, value, ttlMs);
        }

        public static TxCommand delete(String key) {
            return new TxCommand(WriteAheadLog.OpType.DEL, key, null, 0L);
        }

        public WriteAheadLog.OpType getOp() {
            return op;
        }

        public String getKey() {
            return key;
        }

        public String getValue() {
            return value;
        }

        public long getTtlMs() {
            return ttlMs;
        }
    }

    public static final class StoreStats {
        public final int liveKeys;
        public final long totalGets;
        public final long hits;
        public final long misses;
        public final long totalSets;
        public final long totalDeletes;
        public final long expiredPurged;
        public final long walAppends;
        public final long compactions;
        public final long walBytes;

        public StoreStats(
                int liveKeys,
                long totalGets,
                long hits,
                long misses,
                long totalSets,
                long totalDeletes,
                long expiredPurged,
                long walAppends,
                long compactions,
                long walBytes) {
            this.liveKeys = liveKeys;
            this.totalGets = totalGets;
            this.hits = hits;
            this.misses = misses;
            this.totalSets = totalSets;
            this.totalDeletes = totalDeletes;
            this.expiredPurged = expiredPurged;
            this.walAppends = walAppends;
            this.compactions = compactions;
            this.walBytes = walBytes;
        }
    }

    private static final class ExpiryNode {
        final String key;
        final long expiresAtMs;
        final long version;

        ExpiryNode(String key, long expiresAtMs, long version) {
            this.key = key;
            this.expiresAtMs = expiresAtMs;
            this.version = version;
        }
    }

    private final Map<String, StoreEntry> store = new HashMap<>();
    private final PriorityQueue<ExpiryNode> expiryHeap =
            new PriorityQueue<>(Comparator.comparingLong(n -> n.expiresAtMs));
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final WriteAheadLog wal;
    private final LongSupplier clock;
    private final ScheduledExecutorService reaper;

    private final AtomicLong versionSeq = new AtomicLong(0);
    private final AtomicLong totalGets = new AtomicLong(0);
    private final AtomicLong hits = new AtomicLong(0);
    private final AtomicLong misses = new AtomicLong(0);
    private final AtomicLong totalSets = new AtomicLong(0);
    private final AtomicLong totalDeletes = new AtomicLong(0);
    private final AtomicLong expiredPurged = new AtomicLong(0);
    private final AtomicLong walAppends = new AtomicLong(0);
    private final AtomicLong compactions = new AtomicLong(0);

    public ConcurrentKVStore(Path walPath) throws IOException {
        this(walPath, System::currentTimeMillis, true);
    }

    public ConcurrentKVStore(Path walPath, LongSupplier clock, boolean enableBackgroundReaper) throws IOException {
        this.wal = new WriteAheadLog(walPath);
        this.clock = clock;
        recoverFromWal();
        if (enableBackgroundReaper) {
            this.reaper = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "kv-ttl-reaper");
                t.setDaemon(true);
                return t;
            });
            this.reaper.scheduleAtFixedRate(this::purgeExpired, 500, 500, TimeUnit.MILLISECONDS);
        } else {
            this.reaper = null;
        }
    }

    private void recoverFromWal() throws IOException {
        long nowMs = clock.getAsLong();
        rwLock.writeLock().lock();
        try {
            wal.replay(record -> {
                if (record.getOp() == WriteAheadLog.OpType.SET) {
                    long exp = record.getExpiresAtMs();
                    if (exp >= 0 && nowMs >= exp) {
                        store.remove(record.getKey());
                    } else {
                        long ver = versionSeq.incrementAndGet();
                        StoreEntry entry = new StoreEntry(record.getValue(), exp, ver);
                        store.put(record.getKey(), entry);
                        if (exp >= 0) {
                            expiryHeap.offer(new ExpiryNode(record.getKey(), exp, ver));
                        }
                    }
                } else if (record.getOp() == WriteAheadLog.OpType.DEL) {
                    store.remove(record.getKey());
                }
            });
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public void set(String key, String value, long ttlMs) {
        validateKey(key);
        if (value == null) {
            throw new IllegalArgumentException("Value must not be null");
        }
        if (ttlMs < 0) {
            throw new IllegalArgumentException("ttlMs must be >= 0");
        }

        long nowMs = clock.getAsLong();
        long expiresAtMs = ttlMs > 0 ? nowMs + ttlMs : -1L;

        rwLock.writeLock().lock();
        try {
            purgeExpiredLocked(nowMs);
            wal.appendSet(nowMs, expiresAtMs, key, value);
            walAppends.incrementAndGet();
            long ver = versionSeq.incrementAndGet();
            store.put(key, new StoreEntry(value, expiresAtMs, ver));
            if (expiresAtMs >= 0) {
                expiryHeap.offer(new ExpiryNode(key, expiresAtMs, ver));
            }
            totalSets.incrementAndGet();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append SET to WAL", e);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public Optional<String> get(String key) {
        validateKey(key);
        totalGets.incrementAndGet();
        long nowMs = clock.getAsLong();

        boolean needsCleanup = false;
        rwLock.readLock().lock();
        try {
            StoreEntry entry = store.get(key);
            if (entry == null) {
                misses.incrementAndGet();
                return Optional.empty();
            }
            if (!entry.isExpired(nowMs)) {
                hits.incrementAndGet();
                return Optional.of(entry.getValue());
            }
            needsCleanup = true;
        } finally {
            rwLock.readLock().unlock();
        }

        if (needsCleanup) {
            // Re-acquire write lock cleanly without lock upgrade deadlock
            rwLock.writeLock().lock();
            try {
                StoreEntry entry = store.get(key);
                if (entry != null && entry.isExpired(nowMs)) {
                    store.remove(key);
                    expiredPurged.incrementAndGet();
                } else if (entry != null) {
                    hits.incrementAndGet();
                    return Optional.of(entry.getValue());
                }
            } finally {
                rwLock.writeLock().unlock();
            }
        }
        misses.incrementAndGet();
        return Optional.empty();
    }

    public boolean delete(String key) {
        validateKey(key);
        long nowMs = clock.getAsLong();

        rwLock.writeLock().lock();
        try {
            purgeExpiredLocked(nowMs);
            StoreEntry existing = store.remove(key);
            if (existing == null) {
                return false;
            }
            wal.appendDelete(nowMs, key);
            walAppends.incrementAndGet();
            totalDeletes.incrementAndGet();
            return true;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append DEL to WAL", e);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public void executeTransaction(List<TxCommand> commands) {
        if (commands == null || commands.isEmpty()) {
            throw new IllegalArgumentException("Transaction must contain at least one command");
        }
        // Validate entire batch upfront for all-or-nothing semantics
        for (TxCommand cmd : commands) {
            if (cmd == null) {
                throw new IllegalArgumentException("Transaction command must not be null");
            }
            validateKey(cmd.getKey());
            if (cmd.getOp() == WriteAheadLog.OpType.SET) {
                if (cmd.getValue() == null) {
                    throw new IllegalArgumentException("SET value must not be null");
                }
                if (cmd.getTtlMs() < 0) {
                    throw new IllegalArgumentException("ttlMs must be >= 0");
                }
            }
        }

        long nowMs = clock.getAsLong();
        rwLock.writeLock().lock();
        try {
            purgeExpiredLocked(nowMs);
            for (TxCommand cmd : commands) {
                if (cmd.getOp() == WriteAheadLog.OpType.SET) {
                    long exp = cmd.getTtlMs() > 0 ? nowMs + cmd.getTtlMs() : -1L;
                    wal.appendSet(nowMs, exp, cmd.getKey(), cmd.getValue());
                    walAppends.incrementAndGet();
                    long ver = versionSeq.incrementAndGet();
                    store.put(cmd.getKey(), new StoreEntry(cmd.getValue(), exp, ver));
                    if (exp >= 0) {
                        expiryHeap.offer(new ExpiryNode(cmd.getKey(), exp, ver));
                    }
                    totalSets.incrementAndGet();
                } else {
                    if (store.remove(cmd.getKey()) != null) {
                        wal.appendDelete(nowMs, cmd.getKey());
                        walAppends.incrementAndGet();
                        totalDeletes.incrementAndGet();
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Transaction failed during WAL append", e);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public List<String> keys(String prefix) {
        String safePrefix = prefix == null ? "" : prefix;
        long nowMs = clock.getAsLong();

        rwLock.readLock().lock();
        try {
            List<String> result = new ArrayList<>();
            for (Map.Entry<String, StoreEntry> entry : store.entrySet()) {
                if (!entry.getValue().isExpired(nowMs) && entry.getKey().startsWith(safePrefix)) {
                    result.add(entry.getKey());
                }
            }
            Collections.sort(result);
            return result;
        } finally {
            rwLock.readLock().unlock();
        }
    }

    public int purgeExpired() {
        long nowMs = clock.getAsLong();
        rwLock.writeLock().lock();
        try {
            return purgeExpiredLocked(nowMs);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    private int purgeExpiredLocked(long nowMs) {
        int removed = 0;
        while (!expiryHeap.isEmpty()) {
            ExpiryNode top = expiryHeap.peek();
            if (top.expiresAtMs > nowMs) {
                break;
            }
            expiryHeap.poll();
            StoreEntry current = store.get(top.key);
            if (current != null && current.getVersion() == top.version && current.isExpired(nowMs)) {
                store.remove(top.key);
                expiredPurged.incrementAndGet();
                removed++;
            }
        }
        return removed;
    }

    public void compactLog() {
        long nowMs = clock.getAsLong();
        rwLock.writeLock().lock();
        try {
            purgeExpiredLocked(nowMs);
            wal.compact(store, nowMs);
            compactions.incrementAndGet();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to compact WAL", e);
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    public StoreStats stats() {
        long nowMs = clock.getAsLong();
        rwLock.readLock().lock();
        try {
            int live = 0;
            for (StoreEntry entry : store.values()) {
                if (!entry.isExpired(nowMs)) {
                    live++;
                }
            }
            long bytes = wal.sizeBytes();
            return new StoreStats(
                    live,
                    totalGets.get(),
                    hits.get(),
                    misses.get(),
                    totalSets.get(),
                    totalDeletes.get(),
                    expiredPurged.get(),
                    walAppends.get(),
                    compactions.get(),
                    bytes);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read WAL size", e);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    private static void validateKey(String key) {
        if (key == null || key.trim().isEmpty()) {
            throw new IllegalArgumentException("Key must be a non-empty string");
        }
        if (key.length() > 256) {
            throw new IllegalArgumentException("Key length must be <= 256");
        }
    }

    @Override
    public void close() {
        if (reaper != null) {
            reaper.shutdownNow();
        }
    }
}
