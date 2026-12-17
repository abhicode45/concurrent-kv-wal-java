# Concurrent In-Memory Key-Value Store & Write-Ahead Log Engine (Java)

A zero-dependency **Java 17+** storage engine combining thread-safe in-memory reads/writes, **Write-Ahead Logging (WAL)** for crash recovery, **Min-Heap TTL expiration**, **atomic multi-key transactions**, and an embedded **HTTP REST API + Web Console**.

## Architecture & Engineering Highlights

| Component | File | Design & Complexity |
| :--- | :--- | :--- |
| **Concurrency Engine** | `src/kvstore/ConcurrentKVStore.java` | `ReentrantReadWriteLock` for concurrent reads & serialized durable writes without lock-upgrade deadlocks |
| **Crash Recovery & Compaction** | `src/kvstore/WriteAheadLog.java` | Append-only Base64-framed WAL with startup `replay()` and atomic `compact()` via temp-file replacement |
| **TTL Expiration** | `src/kvstore/ConcurrentKVStore.java` | Min-Heap (`PriorityQueue`) active eviction + lazy expiry check on `get()` |
| **Atomic Batch Transactions** | `src/kvstore/ConcurrentKVStore.java` | Pre-validated all-or-nothing `executeTransaction()` batching `SET`/`DEL` commands |
| **REST API & Web Console** | `src/kvstore/KVHttpServer.java`, `web/index.html` | Multi-threaded `com.sun.net.httpserver.HttpServer` (`PUT/GET/DELETE /api/kv/<key>`, `POST /api/tx`, `POST /api/compact`, `GET /api/health`) |

## Build, Test & Run

```bash
mkdir -p build/classes
javac --release 17 -Xlint:all -d build/classes src/kvstore/*.java tests/KVStoreTestSuite.java

# Run automated unit, concurrency, recovery & HTTP integration tests (6 suites)
java -cp build/classes KVStoreTestSuite

# Run benchmark + crash recovery demo
java -cp build/classes kvstore.Main --demo

# Start local HTTP API & Web Console on http://127.0.0.1:8090
java -cp build/classes kvstore.Main --port 8090
```
