package kvstore;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Lightweight zero-dependency HTTP REST API & Web Console for ConcurrentKVStore.
 */
public final class KVHttpServer {

    private static final Pattern VALUE_FIELD = Pattern.compile("\"value\"\\s*:\\s*\"((?:\\\\.|[^\"])*)\"");
    private static final Pattern TTL_FIELD = Pattern.compile("\"ttl_ms\"\\s*:\\s*(-?\\d+)");
    private static final Pattern TX_ITEM = Pattern.compile("\\{([^}]*)\\}");
    private static final Pattern OP_FIELD = Pattern.compile("\"op\"\\s*:\\s*\"(SET|DEL)\"");
    private static final Pattern KEY_FIELD = Pattern.compile("\"key\"\\s*:\\s*\"((?:\\\\.|[^\"])*)\"");

    private final HttpServer server;
    private final ExecutorService pool;
    private final ConcurrentKVStore store;
    private final Path webIndex;

    public KVHttpServer(String host, int port, ConcurrentKVStore store, Path webIndex) throws IOException {
        this.store = store;
        this.webIndex = webIndex;
        this.server = HttpServer.create(new InetSocketAddress(host, port), 64);
        this.pool = Executors.newFixedThreadPool(8);
        this.server.setExecutor(pool);
        registerRoutes();
    }

    private void registerRoutes() {
        server.createContext("/", this::handleRoot);
        server.createContext("/api/health", this::handleHealth);
        server.createContext("/api/keys", this::handleKeys);
        server.createContext("/api/kv/", this::handleKv);
        server.createContext("/api/tx", this::handleTx);
        server.createContext("/api/compact", this::handleCompact);
    }

    public void start() {
        server.start();
    }

    public void stop() {
        server.stop(0);
        pool.shutdownNow();
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    private void handleRoot(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod()) || !"/".equals(ex.getRequestURI().getPath())) {
            sendJson(ex, 404, "{\"error\":\"not_found\"}");
            return;
        }
        byte[] html;
        if (webIndex != null && Files.exists(webIndex)) {
            html = Files.readAllBytes(webIndex);
        } else {
            html = "<html><body><h1>Concurrent KV Store API</h1></body></html>".getBytes(StandardCharsets.UTF_8);
        }
        Headers headers = ex.getResponseHeaders();
        headers.set("Content-Type", "text/html; charset=utf-8");
        ex.sendResponseHeaders(200, html.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(html);
        }
    }

    private void handleHealth(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"method_not_allowed\"}");
            return;
        }
        ConcurrentKVStore.StoreStats s = store.stats();
        String json = String.format(
                "{\"status\":\"healthy\",\"live_keys\":%d,\"total_gets\":%d,\"hits\":%d,\"misses\":%d,"
                        + "\"total_sets\":%d,\"total_deletes\":%d,\"expired_purged\":%d,\"wal_appends\":%d,"
                        + "\"compactions\":%d,\"wal_bytes\":%d}",
                s.liveKeys, s.totalGets, s.hits, s.misses, s.totalSets,
                s.totalDeletes, s.expiredPurged, s.walAppends, s.compactions, s.walBytes);
        sendJson(ex, 200, json);
    }

    private void handleKeys(HttpExchange ex) throws IOException {
        if (!"GET".equalsIgnoreCase(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"method_not_allowed\"}");
            return;
        }
        String query = ex.getRequestURI().getRawQuery();
        String prefix = "";
        if (query != null && query.startsWith("prefix=")) {
            prefix = URLDecoder.decode(query.substring("prefix=".length()), StandardCharsets.UTF_8);
        }
        List<String> keys = store.keys(prefix);
        StringBuilder sb = new StringBuilder("{\"keys\":[");
        for (int i = 0; i < keys.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('"').append(escapeJson(keys.get(i))).append('"');
        }
        sb.append("]}");
        sendJson(ex, 200, sb.toString());
    }

    private void handleKv(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        String rawKey = path.substring("/api/kv/".length());
        String key = URLDecoder.decode(rawKey, StandardCharsets.UTF_8);
        if (key.isEmpty()) {
            sendJson(ex, 400, "{\"error\":\"missing_key\"}");
            return;
        }

        String method = ex.getRequestMethod().toUpperCase();
        try {
            switch (method) {
                case "GET": {
                    Optional<String> val = store.get(key);
                    if (val.isEmpty()) {
                        sendJson(ex, 404, "{\"error\":\"key_not_found\"}");
                    } else {
                        sendJson(ex, 200, "{\"key\":\"" + escapeJson(key) + "\",\"value\":\""
                                + escapeJson(val.get()) + "\"}");
                    }
                    break;
                }
                case "PUT": {
                    String body = readBody(ex);
                    Matcher valMatch = VALUE_FIELD.matcher(body);
                    if (!valMatch.find()) {
                        sendJson(ex, 400, "{\"error\":\"missing_value_field\"}");
                        return;
                    }
                    String value = unescapeJson(valMatch.group(1));
                    long ttlMs = 0L;
                    Matcher ttlMatch = TTL_FIELD.matcher(body);
                    if (ttlMatch.find()) {
                        ttlMs = Long.parseLong(ttlMatch.group(1));
                    }
                    store.set(key, value, ttlMs);
                    sendJson(ex, 200, "{\"status\":\"ok\",\"key\":\"" + escapeJson(key)
                            + "\",\"ttl_ms\":" + ttlMs + "}");
                    break;
                }
                case "DELETE": {
                    boolean deleted = store.delete(key);
                    if (!deleted) {
                        sendJson(ex, 404, "{\"error\":\"key_not_found\"}");
                    } else {
                        sendJson(ex, 200, "{\"status\":\"deleted\",\"key\":\"" + escapeJson(key) + "\"}");
                    }
                    break;
                }
                default:
                    sendJson(ex, 405, "{\"error\":\"method_not_allowed\"}");
            }
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":\"" + escapeJson(e.getMessage()) + "\"}");
        }
    }

    private void handleTx(HttpExchange ex) throws IOException {
        if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"method_not_allowed\"}");
            return;
        }
        String body = readBody(ex);
        List<ConcurrentKVStore.TxCommand> commands = new ArrayList<>();
        Matcher itemMatcher = TX_ITEM.matcher(body);
        while (itemMatcher.find()) {
            String item = itemMatcher.group(1);
            Matcher opM = OP_FIELD.matcher(item);
            Matcher keyM = KEY_FIELD.matcher(item);
            if (!opM.find() || !keyM.find()) {
                continue;
            }
            String op = opM.group(1);
            String key = unescapeJson(keyM.group(1));
            if ("SET".equals(op)) {
                Matcher valM = VALUE_FIELD.matcher(item);
                if (!valM.find()) {
                    sendJson(ex, 400, "{\"error\":\"tx_set_missing_value\"}");
                    return;
                }
                long ttlMs = 0L;
                Matcher ttlM = TTL_FIELD.matcher(item);
                if (ttlM.find()) {
                    ttlMs = Long.parseLong(ttlM.group(1));
                }
                commands.add(ConcurrentKVStore.TxCommand.set(key, unescapeJson(valM.group(1)), ttlMs));
            } else {
                commands.add(ConcurrentKVStore.TxCommand.delete(key));
            }
        }
        try {
            store.executeTransaction(commands);
            sendJson(ex, 200, "{\"status\":\"committed\",\"ops_count\":" + commands.size() + "}");
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, "{\"error\":\"" + escapeJson(e.getMessage()) + "\"}");
        }
    }

    private void handleCompact(HttpExchange ex) throws IOException {
        if (!"POST".equalsIgnoreCase(ex.getRequestMethod())) {
            sendJson(ex, 405, "{\"error\":\"method_not_allowed\"}");
            return;
        }
        store.compactLog();
        ConcurrentKVStore.StoreStats s = store.stats();
        sendJson(ex, 200, "{\"status\":\"compacted\",\"wal_bytes\":" + s.walBytes
                + ",\"live_keys\":" + s.liveKeys + "}");
    }

    private static String readBody(HttpExchange ex) throws IOException {
        try (InputStream is = ex.getRequestBody()) {
            byte[] bytes = is.readAllBytes();
            if (bytes.length > 65_536) {
                throw new IllegalArgumentException("Payload exceeds 64KB limit");
            }
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    private static void sendJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String escapeJson(String s) {
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }

    private static String unescapeJson(String s) {
        return s.replace("\\\"", "\"")
                .replace("\\n", "\n")
                .replace("\\r", "\r")
                .replace("\\t", "\t")
                .replace("\\\\", "\\");
    }
}
