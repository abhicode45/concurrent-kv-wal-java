package kvstore;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Base64;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Append-only Write-Ahead Log (WAL) with Base64 payload encoding and log compaction.
 */
public final class WriteAheadLog {

    public enum OpType {
        SET,
        DEL
    }

    public static final class WalRecord {
        private final OpType op;
        private final long timestampMs;
        private final long expiresAtMs;
        private final String key;
        private final String value;

        public WalRecord(OpType op, long timestampMs, long expiresAtMs, String key, String value) {
            this.op = op;
            this.timestampMs = timestampMs;
            this.expiresAtMs = expiresAtMs;
            this.key = key;
            this.value = value;
        }

        public OpType getOp() {
            return op;
        }

        public long getTimestampMs() {
            return timestampMs;
        }

        public long getExpiresAtMs() {
            return expiresAtMs;
        }

        public String getKey() {
            return key;
        }

        public String getValue() {
            return value;
        }
    }

    private final Path logPath;
    private final Object ioLock = new Object();

    public WriteAheadLog(Path logPath) throws IOException {
        this.logPath = logPath;
        Path parent = logPath.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        if (!Files.exists(logPath)) {
            Files.createFile(logPath);
        }
    }

    public void appendSet(long timestampMs, long expiresAtMs, String key, String value) throws IOException {
        String line = "SET " + timestampMs + " " + expiresAtMs + " " + encode(key) + " " + encode(value);
        appendLine(line);
    }

    public void appendDelete(long timestampMs, String key) throws IOException {
        String line = "DEL " + timestampMs + " -1 " + encode(key);
        appendLine(line);
    }

    private void appendLine(String line) throws IOException {
        synchronized (ioLock) {
            try (BufferedWriter writer = Files.newBufferedWriter(
                    logPath,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND)) {
                writer.write(line);
                writer.newLine();
                writer.flush();
            }
        }
    }

    public void replay(Consumer<WalRecord> consumer) throws IOException {
        synchronized (ioLock) {
            if (!Files.exists(logPath)) {
                return;
            }
            try (BufferedReader reader = Files.newBufferedReader(logPath, StandardCharsets.UTF_8)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String trimmed = line.trim();
                    if (trimmed.isEmpty()) {
                        continue;
                    }
                    WalRecord record = parseLine(trimmed);
                    if (record != null) {
                        consumer.accept(record);
                    }
                }
            }
        }
    }

    public void compact(Map<String, StoreEntry> liveEntries, long nowMs) throws IOException {
        synchronized (ioLock) {
            Path tempPath = logPath.resolveSibling(logPath.getFileName().toString() + ".compact.tmp");
            try (BufferedWriter writer = Files.newBufferedWriter(
                    tempPath,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE)) {
                for (Map.Entry<String, StoreEntry> entry : liveEntries.entrySet()) {
                    StoreEntry val = entry.getValue();
                    if (val.isExpired(nowMs)) {
                        continue;
                    }
                    String line = "SET " + nowMs + " " + val.getExpiresAtMs() + " "
                            + encode(entry.getKey()) + " " + encode(val.getValue());
                    writer.write(line);
                    writer.newLine();
                }
                writer.flush();
            }
            try {
                Files.move(tempPath, logPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException ignored) {
                Files.move(tempPath, logPath, StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }

    public long sizeBytes() throws IOException {
        synchronized (ioLock) {
            return Files.exists(logPath) ? Files.size(logPath) : 0L;
        }
    }

    private static String encode(String raw) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String b64) {
        return new String(Base64.getUrlDecoder().decode(b64), StandardCharsets.UTF_8);
    }

    private static WalRecord parseLine(String line) {
        String[] parts = line.split(" ");
        if (parts.length < 4) {
            return null;
        }
        OpType op = OpType.valueOf(parts[0]);
        long ts = Long.parseLong(parts[1]);
        long expiresAt = Long.parseLong(parts[2]);
        String key = decode(parts[3]);
        String value = (op == OpType.SET && parts.length >= 5) ? decode(parts[4]) : null;
        return new WalRecord(op, ts, expiresAt, key, value);
    }
}
