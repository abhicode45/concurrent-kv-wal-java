package kvstore;

/**
 * Value record stored in memory along with optional expiration timestamp and version.
 */
public final class StoreEntry {
    private final String value;
    private final long expiresAtMs; // -1 indicates no expiration
    private final long version;

    public StoreEntry(String value, long expiresAtMs, long version) {
        this.value = value;
        this.expiresAtMs = expiresAtMs;
        this.version = version;
    }

    public String getValue() {
        return value;
    }

    public long getExpiresAtMs() {
        return expiresAtMs;
    }

    public long getVersion() {
        return version;
    }

    public boolean hasTtl() {
        return expiresAtMs >= 0;
    }

    public boolean isExpired(long nowMs) {
        return expiresAtMs >= 0 && nowMs >= expiresAtMs;
    }
}
