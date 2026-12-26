using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;
using SQLitePCL;

namespace RePark.Iceberg;

/// <summary>
/// Persistent, bounded, SHA-256-verified local disk cache backed by a SQLite WAL LRU index
/// and sharded immutable blob files. Never persists credentials, URIs, or secrets in filenames or index rows.
/// </summary>
internal sealed partial class IcebergDiskCache : IIcebergDiskCacheBackend
{
    internal const long DefaultLruTouchIntervalMs = 60_000;
    private const int MaxPendingTouches = 4_096;

    private readonly Lock gate = new();
    private readonly string rootDir;
    private readonly string blobsDir;
    private readonly long maxDiskBytes;
    private readonly long lruTouchIntervalMs;
    private readonly SqliteConnection connection;
    private readonly Dictionary<string, long> pendingTouches = new(StringComparer.Ordinal);
    private bool statsValid;
    private long statsDataVersion;
    private int statsEntries;
    private long statsBytes;
    private bool disposed;

    public IcebergDiskCache(string directory, long maxDiskBytes, long lruTouchIntervalMs = DefaultLruTouchIntervalMs)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        if (maxDiskBytes <= 0) throw new ArgumentOutOfRangeException(nameof(maxDiskBytes));
        if (lruTouchIntervalMs < 0) throw new ArgumentOutOfRangeException(nameof(lruTouchIntervalMs));
        rootDir = Path.GetFullPath(directory);
        this.maxDiskBytes = maxDiskBytes;
        this.lruTouchIntervalMs = lruTouchIntervalMs;

        EnsurePrivateDirectory(rootDir);
        blobsDir = Path.Combine(rootDir, "blobs");
        EnsurePrivateDirectory(blobsDir);

        string dbPath = Path.Combine(rootDir, "cache_index.sqlite");
        foreach (string suffix in new[] { "", "-journal", "-wal", "-shm" })
            IcebergLocalFileIO.RejectLinks(dbPath + suffix);
        var csb = new SqliteConnectionStringBuilder
        {
            DataSource = dbPath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Cache = SqliteCacheMode.Private,
            Pooling = false
        };
        connection = new SqliteConnection(csb.ToString());
        try
        {
            connection.Open();
            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = "PRAGMA trusted_schema=OFF; PRAGMA busy_timeout=15000; PRAGMA synchronous=NORMAL;";
                cmd.ExecuteNonQuery();
            }
            EnsureSchema();
            if (!OperatingSystem.IsWindows())
            {
                TryRestrictFileMode(dbPath, linksVerified: true);
                TryRestrictFileMode(dbPath + "-wal", linksVerified: true);
                TryRestrictFileMode(dbPath + "-shm", linksVerified: true);
            }
            ReconcileFiles();
        }
        catch
        {
            connection.Dispose();
            throw;
        }
    }

    private bool IsSchemaReady()
    {
        try
        {
            using var modeCmd = connection.CreateCommand();
            modeCmd.CommandText = "PRAGMA journal_mode;";
            if (!string.Equals(Convert.ToString(modeCmd.ExecuteScalar()), "wal", StringComparison.OrdinalIgnoreCase))
                return false;
            using var schemaCmd = connection.CreateCommand();
            schemaCmd.CommandText = """
                SELECT COUNT(*) FROM sqlite_master
                WHERE (type = 'table' AND name IN ('cache_entries', 'cache_meta'))
                   OR (type = 'index' AND name = 'idx_cache_lru');
                """;
            if (Convert.ToInt64(schemaCmd.ExecuteScalar()) != 3)
                return false;
            using var metaCmd = connection.CreateCommand();
            metaCmd.CommandText = "SELECT 1 FROM cache_meta WHERE id = 1;";
            return metaCmd.ExecuteScalar() is not null;
        }
        catch (SqliteException)
        {
            return false;
        }
    }

    private static bool IsBusyOrLocked(SqliteException ex) =>
        ex.SqliteErrorCode is raw.SQLITE_BUSY or raw.SQLITE_LOCKED;

    private void EnsureSchema()
    {
        if (IsSchemaReady()) return;

        const int maxAttempts = 12;
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = """
                    PRAGMA journal_mode=WAL;
                    CREATE TABLE IF NOT EXISTS cache_entries (
                        key_hash TEXT PRIMARY KEY NOT NULL,
                        size_bytes INTEGER NOT NULL,
                        sha256 TEXT NOT NULL,
                        last_access_ms INTEGER NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS idx_cache_lru ON cache_entries(last_access_ms);
                    CREATE TABLE IF NOT EXISTS cache_meta (
                        id INTEGER PRIMARY KEY CHECK(id = 1),
                        entry_count INTEGER NOT NULL,
                        total_bytes INTEGER NOT NULL
                    );
                    INSERT OR IGNORE INTO cache_meta(id, entry_count, total_bytes) VALUES (1, 0, 0);
                    """;
                cmd.ExecuteNonQuery();
                return;
            }
            catch (SqliteException ex) when (IsBusyOrLocked(ex) && attempt < maxAttempts - 1)
            {
                if (IsSchemaReady()) return;
                int maxDelayMs = Math.Min(250, 20 * (attempt + 1));
                Thread.Sleep(Random.Shared.Next(10, maxDelayMs + 1));
            }
        }
    }

    public bool TryRead(string key, out byte[] data)
    {
        string keyHash = HashKey(key);
        long expectedSize;
        string expectedSha;
        long lastAccessMs;

        lock (gate)
        {
            if (disposed)
            {
                data = default!;
                return false;
            }
            try
            {
                if (!TryGetEntry(keyHash, transaction: null, out expectedSize, out expectedSha, out lastAccessMs))
                {
                    data = default!;
                    return false;
                }
            }
            catch (SqliteException)
            {
                data = default!;
                return false;
            }
        }

        if (!TryReadBlob(keyHash, expectedSize, expectedSha, out byte[] bytes))
        {
            RemoveInvalidEntry(keyHash, expectedSize, expectedSha);
            data = default!;
            return false;
        }

        long nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        lock (gate)
        {
            if (!disposed)
            {
                if (nowMs - lastAccessMs > lruTouchIntervalMs)
                {
                    pendingTouches.Remove(keyHash);
                    try
                    {
                        using var touch = connection.CreateCommand();
                        touch.CommandText = """
                            UPDATE cache_entries SET last_access_ms = $ts
                            WHERE key_hash = $h AND size_bytes = $sz AND sha256 = $sha;
                            """;
                        touch.Parameters.AddWithValue("$ts", nowMs);
                        touch.Parameters.AddWithValue("$h", keyHash);
                        touch.Parameters.AddWithValue("$sz", expectedSize);
                        touch.Parameters.AddWithValue("$sha", expectedSha);
                        touch.ExecuteNonQuery();
                    }
                    catch (SqliteException) { /* Best-effort LRU touch */ }
                }
                else if (pendingTouches.ContainsKey(keyHash) || pendingTouches.Count < MaxPendingTouches)
                {
                    pendingTouches[keyHash] = nowMs;
                }
            }
        }

        data = bytes;
        return true;
    }

    public void Write(string key, ReadOnlySpan<byte> data)
    {
        if (data.Length == 0 || data.Length > maxDiskBytes || data.Length > Math.Max(4096L, maxDiskBytes / 2))
            return;
        string keyHash = HashKey(key);
        string shardDir = Path.Combine(blobsDir, keyHash[..2]);
        string destPath = Path.Combine(shardDir, keyHash + ".bin");
        string tmpPath = Path.Combine(shardDir, keyHash + "." + Guid.NewGuid().ToString("N") + ".tmp");
        byte[] copy = data.ToArray();
        string sha256 = Convert.ToHexStringLower(SHA256.HashData(copy));

        lock (gate)
        {
            if (disposed) return;
            try
            {
                // The SQLite writer reservation also owns all file changes. A second process
                // cannot publish, evict or clean up a temporary file until this writer finishes.
                using var tx = connection.BeginTransaction(deferred: false);
                bool published = false;
                try
                {
                    EnsurePrivateDirectory(shardDir);
                    IcebergLocalFileIO.RejectLinks(destPath);
                    using (var fs = new FileStream(tmpPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024))
                        fs.Write(copy);
                    TryRestrictFileMode(tmpPath);
                    File.Move(tmpPath, destPath, overwrite: true);
                    published = true;

                    bool existed = false;
                    long oldSize = 0;
                    using (var lookup = connection.CreateCommand())
                    {
                        lookup.Transaction = tx;
                        lookup.CommandText = "SELECT size_bytes FROM cache_entries WHERE key_hash = $h;";
                        lookup.Parameters.AddWithValue("$h", keyHash);
                        if (lookup.ExecuteScalar() is long prevSize)
                        {
                            existed = true;
                            oldSize = prevSize;
                        }
                    }

                    using (var upsert = connection.CreateCommand())
                    {
                        upsert.Transaction = tx;
                        upsert.CommandText = """
                            INSERT INTO cache_entries(key_hash, size_bytes, sha256, last_access_ms)
                            VALUES ($h, $sz, $sha, $ts)
                            ON CONFLICT(key_hash) DO UPDATE SET
                                size_bytes = excluded.size_bytes,
                                sha256 = excluded.sha256,
                                last_access_ms = excluded.last_access_ms;
                            """;
                        upsert.Parameters.AddWithValue("$h", keyHash);
                        upsert.Parameters.AddWithValue("$sz", copy.LongLength);
                        upsert.Parameters.AddWithValue("$sha", sha256);
                        upsert.Parameters.AddWithValue("$ts", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                        upsert.ExecuteNonQuery();
                    }
                    pendingTouches.Remove(keyHash);

                    int entries;
                    long totalBytes;
                    if (TryReadMetaLocked(tx, out int prevEntries, out long prevTotal))
                    {
                        entries = existed ? prevEntries : checked(prevEntries + 1);
                        totalBytes = Math.Max(0L, prevTotal - oldSize + copy.LongLength);
                    }
                    else
                    {
                        (entries, totalBytes) = RecomputeTotalsLocked(tx);
                    }

                    EvictToBudgetLocked(tx, protectedHash: keyHash, ref entries, ref totalBytes);
                    SetMetaLocked(tx, entries, totalBytes);
                    statsValid = false;
                    tx.Commit();
                }
                catch (Exception ex) when (ex is SqliteException or IOException or UnauthorizedAccessException)
                {
                    // Clean up before releasing the writer lock, so this cannot erase a
                    // replacement that another process has published in the meantime.
                    TryDeleteFile(tmpPath);
                    if (published) TryDeleteFile(destPath);
                }
            }
            catch (SqliteException) { }
        }
    }

    public void Remove(string key)
    {
        string keyHash = HashKey(key);
        RemoveEntry(keyHash);
    }

    public void Clear()
    {
        lock (gate)
        {
            if (disposed) return;
            try
            {
                using var tx = connection.BeginTransaction(deferred: false);
                // No indexed files should survive a clear. Use the same ownership and link checks as recovery.
                ScanOwnedFiles(new(StringComparer.Ordinal), deleteUnexpected: true, out _);
                using var cmd = connection.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = "DELETE FROM cache_entries;";
                cmd.ExecuteNonQuery();
                SetMetaLocked(tx, 0, 0L);
                pendingTouches.Clear();
                long version = ReadDataVersionLocked(tx);
                statsValid = false;
                tx.Commit();
                CacheStatsLocked(0, 0L, version);
            }
            catch (Exception ex) when (ex is SqliteException or IOException or UnauthorizedAccessException) { }
        }
    }

    public (int Entries, long Bytes, long MaxBytes) GetDiskStats()
    {
        lock (gate)
        {
            if (disposed) return (0, 0L, maxDiskBytes);
            try
            {
                if (statsValid && ReadDataVersionLocked() == statsDataVersion)
                    return (statsEntries, statsBytes, maxDiskBytes);
                using var tx = connection.BeginTransaction(deferred: true);
                int entries;
                long bytes;
                bool read;
                using (var cmd = connection.CreateCommand())
                {
                    cmd.Transaction = tx;
                    cmd.CommandText = "SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM cache_entries;";
                    using var reader = cmd.ExecuteReader();
                    read = reader.Read();
                    entries = read ? reader.GetInt32(0) : 0;
                    bytes = read ? reader.GetInt64(1) : 0L;
                }
                if (read)
                {
                    long version = ReadDataVersionLocked(tx);
                    CacheStatsLocked(entries, bytes, version);
                    return (entries, bytes, maxDiskBytes);
                }
            }
            catch (SqliteException) { }
            return (0, 0L, maxDiskBytes);
        }
    }

    private bool TryReadMetaLocked(SqliteTransaction tx, out int entryCount, out long totalBytes)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "SELECT entry_count, total_bytes FROM cache_meta WHERE id = 1;";
        using var reader = cmd.ExecuteReader();
        if (reader.Read() &&
            reader.GetValue(0) is long rawEntries && rawEntries >= 0 && rawEntries <= int.MaxValue &&
            reader.GetValue(1) is long rawBytes && rawBytes >= 0)
        {
            entryCount = (int)rawEntries;
            totalBytes = rawBytes;
            return true;
        }
        entryCount = 0;
        totalBytes = 0;
        return false;
    }

    private void SetMetaLocked(SqliteTransaction tx, int entryCount, long totalBytes)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO cache_meta(id, entry_count, total_bytes) VALUES (1, $c, $b)
            ON CONFLICT(id) DO UPDATE SET entry_count = excluded.entry_count, total_bytes = excluded.total_bytes;
            """;
        cmd.Parameters.AddWithValue("$c", Math.Max(0, entryCount));
        cmd.Parameters.AddWithValue("$b", Math.Max(0L, totalBytes));
        cmd.ExecuteNonQuery();
    }

    private (int Entries, long Bytes) RecomputeTotalsLocked(SqliteTransaction tx)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM cache_entries;";
        using var reader = cmd.ExecuteReader();
        return reader.Read() ? (reader.GetInt32(0), reader.GetInt64(1)) : (0, 0L);
    }

    private long ReadDataVersionLocked(SqliteTransaction? transaction = null)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "PRAGMA data_version;";
        return Convert.ToInt64(cmd.ExecuteScalar());
    }

    private void CacheStatsLocked(int entries, long bytes, long dataVersion)
    {
        statsEntries = entries;
        statsBytes = bytes;
        statsDataVersion = dataVersion;
        statsValid = true;
    }

    private void RemoveEntry(string keyHash)
    {
        lock (gate)
        {
            if (disposed) return;
            try
            {
                using var tx = connection.BeginTransaction(deferred: false);
                bool existed = TryGetEntry(keyHash, tx, out long oldSize, out _, out _);
                TryDeleteFile(BlobPath(keyHash));
                int deleted = DeleteEntry(keyHash, tx);
                pendingTouches.Remove(keyHash);
                if (deleted > 0 && existed && TryReadMetaLocked(tx, out int entries, out long totalBytes))
                    SetMetaLocked(tx, Math.Max(0, entries - deleted), Math.Max(0L, totalBytes - oldSize));
                statsValid = false;
                tx.Commit();
            }
            catch (SqliteException) { }
        }
    }

    private void FlushPendingTouchesLocked(SqliteTransaction tx)
    {
        if (pendingTouches.Count == 0) return;
        using var cmd = connection.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "UPDATE cache_entries SET last_access_ms = $ts WHERE key_hash = $h AND last_access_ms < $ts;";
        var pHash = cmd.Parameters.Add("$h", SqliteType.Text);
        var pTs = cmd.Parameters.Add("$ts", SqliteType.Integer);
        cmd.Prepare();
        foreach (var (h, ts) in pendingTouches)
        {
            pHash.Value = h;
            pTs.Value = ts;
            cmd.ExecuteNonQuery();
        }
        pendingTouches.Clear();
    }

    private void EvictToBudgetLocked(SqliteTransaction tx, string? protectedHash, ref int entryCount, ref long totalBytes)
    {
        if (totalBytes <= maxDiskBytes) return;

        FlushPendingTouchesLocked(tx);

        var victims = new List<(string Hash, long Size)>();
        long remaining = totalBytes;
        using (var sel = connection.CreateCommand())
        {
            sel.Transaction = tx;
            sel.CommandText = """
                SELECT key_hash, size_bytes FROM cache_entries
                WHERE key_hash != $p ORDER BY last_access_ms;
                """;
            sel.Parameters.AddWithValue("$p", protectedHash ?? string.Empty);
            using var reader = sel.ExecuteReader();
            while (remaining > maxDiskBytes && reader.Read())
            {
                string h = reader.GetString(0);
                long sz = reader.GetInt64(1);
                victims.Add((h, sz));
                remaining -= sz;
            }
        }
        using var delCmd = connection.CreateCommand();
        delCmd.Transaction = tx;
        delCmd.CommandText = "DELETE FROM cache_entries WHERE key_hash = $h;";
        var delHashParam = delCmd.Parameters.Add("$h", SqliteType.Text);
        delCmd.Prepare();

        foreach (var (h, size) in victims)
        {
            if (totalBytes <= maxDiskBytes) break;
            if (!IsLowerHex(h, 64) || TryDeleteFile(BlobPath(h)))
            {
                delHashParam.Value = h;
                int deleted = delCmd.ExecuteNonQuery();
                if (deleted > 0)
                {
                    entryCount = Math.Max(0, entryCount - deleted);
                    totalBytes = Math.Max(0L, totalBytes - size);
                }
                pendingTouches.Remove(h);
            }
        }
        // A busy or unwritable victim must not make a newly admitted item exceed the quota.
        // Falling back to the new entry keeps the ordinary path to one short indexed scan.
        if (totalBytes > maxDiskBytes && protectedHash is not null &&
            TryGetEntry(protectedHash, tx, out long protectedSize, out _, out _) &&
            TryDeleteFile(BlobPath(protectedHash)))
        {
            delHashParam.Value = protectedHash;
            int deleted = delCmd.ExecuteNonQuery();
            if (deleted > 0)
            {
                entryCount = Math.Max(0, entryCount - deleted);
                totalBytes = Math.Max(0L, totalBytes - protectedSize);
            }
            pendingTouches.Remove(protectedHash);
        }
    }

    private string BlobPath(string keyHash) => Path.Combine(blobsDir, keyHash[..2], keyHash + ".bin");

    private static string HashKey(string key) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(key)));

    private static void EnsurePrivateDirectory(string path)
    {
        IcebergLocalFileIO.RejectLinks(path);
        bool exists = Directory.Exists(path);
        if (!exists)
        {
            if (OperatingSystem.IsWindows())
            {
                Directory.CreateDirectory(path);
            }
            else
            {
                const UnixFileMode desired = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;
                Directory.CreateDirectory(path, desired);
            }
            IcebergLocalFileIO.RejectLinks(path);
        }
        if (!OperatingSystem.IsWindows())
        {
            const UnixFileMode desired = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;
            try
            {
                if (File.GetUnixFileMode(path) != desired)
                    File.SetUnixFileMode(path, desired);
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
        }
    }

    private static void TryRestrictFileMode(string path, bool linksVerified = false)
    {
        if (OperatingSystem.IsWindows()) return;
        const UnixFileMode desired = UnixFileMode.UserRead | UnixFileMode.UserWrite;
        try
        {
            if (!linksVerified) IcebergLocalFileIO.RejectLinks(path);
            if (File.Exists(path) && File.GetUnixFileMode(path) != desired)
                File.SetUnixFileMode(path, desired);
        }
        catch (IOException) { }
        catch (UnauthorizedAccessException) { }
    }

    private static bool TryDeleteFile(string path)
    {
        try
        {
            IcebergLocalFileIO.RejectLinks(path);
            File.Delete(path);
            return true;
        }
        catch (IOException) { }
        catch (UnauthorizedAccessException) { }
        return false;
    }

    public void Dispose()
    {
        lock (gate)
        {
            if (disposed) return;
            disposed = true;
            pendingTouches.Clear();
            connection.Dispose();
        }
    }
}
