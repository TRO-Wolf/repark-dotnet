using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

/// <summary>
/// Persistent, bounded, SHA-256-verified local disk cache backed by a SQLite WAL LRU index
/// and sharded immutable blob files. Never persists credentials, URIs, or secrets in filenames or index rows.
/// </summary>
internal sealed partial class IcebergDiskCache : IIcebergDiskCacheBackend
{
    private readonly Lock gate = new();
    private readonly string rootDir;
    private readonly string blobsDir;
    private readonly long maxDiskBytes;
    private readonly SqliteConnection connection;
    private bool statsValid;
    private long statsDataVersion;
    private int statsEntries;
    private long statsBytes;
    private bool disposed;

    public IcebergDiskCache(string directory, long maxDiskBytes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        if (maxDiskBytes <= 0) throw new ArgumentOutOfRangeException(nameof(maxDiskBytes));
        rootDir = Path.GetFullPath(directory);
        this.maxDiskBytes = maxDiskBytes;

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
        connection.Open();
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "PRAGMA busy_timeout=5000; PRAGMA synchronous=NORMAL;";
            cmd.ExecuteNonQuery();
        }
        EnsureSchema();
        if (!OperatingSystem.IsWindows())
            TryRestrictFileMode(dbPath, linksVerified: true);
        ReconcileFiles();
    }

    private void EnsureSchema()
    {
        bool ready = false;
        try
        {
            using var modeCmd = connection.CreateCommand();
            modeCmd.CommandText = "PRAGMA journal_mode;";
            if (string.Equals(Convert.ToString(modeCmd.ExecuteScalar()), "wal", StringComparison.OrdinalIgnoreCase))
            {
                using var schemaCmd = connection.CreateCommand();
                schemaCmd.CommandText = """
                    SELECT COUNT(*) FROM sqlite_master
                    WHERE (type = 'table' AND name = 'cache_entries')
                       OR (type = 'index' AND name = 'idx_cache_lru');
                    """;
                ready = Convert.ToInt64(schemaCmd.ExecuteScalar()) == 2;
            }
        }
        catch (SqliteException) { }
        if (ready) return;

        using var cmd = connection.CreateCommand();
        cmd.CommandText = """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS cache_entries (
                key_hash TEXT PRIMARY KEY,
                size_bytes INTEGER NOT NULL,
                sha256 TEXT NOT NULL,
                last_access_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_cache_lru ON cache_entries(last_access_ms);
            """;
        cmd.ExecuteNonQuery();
    }

    public bool TryRead(string key, out byte[] data)
    {
        string keyHash = HashKey(key);
        long expectedSize;
        string expectedSha;

        lock (gate)
        {
            if (disposed)
            {
                data = default!;
                return false;
            }
            try
            {
                if (!TryGetEntry(keyHash, transaction: null, out expectedSize, out expectedSha))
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

        lock (gate)
        {
            if (!disposed)
            {
                try
                {
                    using var touch = connection.CreateCommand();
                    touch.CommandText = """
                        UPDATE cache_entries SET last_access_ms = $ts
                        WHERE key_hash = $h AND size_bytes = $sz AND sha256 = $sha;
                        """;
                    touch.Parameters.AddWithValue("$ts", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                    touch.Parameters.AddWithValue("$h", keyHash);
                    touch.Parameters.AddWithValue("$sz", expectedSize);
                    touch.Parameters.AddWithValue("$sha", expectedSha);
                    touch.ExecuteNonQuery();
                }
                catch (SqliteException) { /* Best-effort LRU touch */ }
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

                    EvictToBudgetLocked(tx, protectedHash: keyHash);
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
                TryDeleteFile(BlobPath(keyHash));
                DeleteEntry(keyHash, tx);
                statsValid = false;
                tx.Commit();
            }
            catch (SqliteException) { }
        }
    }

    private void EvictToBudgetLocked(SqliteTransaction tx, string? protectedHash, long? reconciledBytes = null)
    {
        long total;
        if (reconciledBytes.HasValue)
            total = reconciledBytes.Value;
        else
        {
            using var sumCmd = connection.CreateCommand();
            sumCmd.Transaction = tx;
            sumCmd.CommandText = "SELECT COALESCE(SUM(size_bytes), 0) FROM cache_entries;";
            total = Convert.ToInt64(sumCmd.ExecuteScalar());
        }
        if (total <= maxDiskBytes) return;

        var victims = new List<(string Hash, long Size)>();
        long remaining = total;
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
        foreach (var (h, size) in victims)
        {
            if (total <= maxDiskBytes) break;
            if (!IsLowerHex(h, 64) || TryDeleteFile(BlobPath(h)))
            {
                DeleteEntry(h, tx);
                total -= size;
            }
        }
        // A busy or unwritable victim must not make a newly admitted item exceed the quota.
        // Falling back to the new entry keeps the ordinary path to one short indexed scan.
        if (total > maxDiskBytes && protectedHash is not null &&
            TryGetEntry(protectedHash, tx, out _, out _) && TryDeleteFile(BlobPath(protectedHash)))
            DeleteEntry(protectedHash, tx);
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
            Directory.CreateDirectory(path);
            IcebergLocalFileIO.RejectLinks(path);
        }
        if (!OperatingSystem.IsWindows())
        {
            const UnixFileMode desired = UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute;
            try
            {
                if (!exists || File.GetUnixFileMode(path) != desired)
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
            connection.Dispose();
        }
    }
}
