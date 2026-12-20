using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

/// <summary>
/// Persistent, bounded, SHA-256-verified local disk cache backed by a SQLite WAL LRU index
/// and sharded immutable blob files. Never persists credentials, URIs, or secrets in filenames or index rows.
/// </summary>
internal sealed class IcebergDiskCache : IIcebergDiskCacheBackend
{
    private readonly Lock gate = new();
    private readonly string rootDir;
    private readonly string blobsDir;
    private readonly long maxDiskBytes;
    private readonly SqliteConnection connection;
    private bool disposed;

    public IcebergDiskCache(string directory, long maxDiskBytes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        if (maxDiskBytes <= 0) throw new ArgumentOutOfRangeException(nameof(maxDiskBytes));
        rootDir = Path.GetFullPath(directory);
        this.maxDiskBytes = maxDiskBytes;

        EnsurePrivateDirectory(rootDir);
        IcebergLocalFileIO.RejectLinks(rootDir);
        blobsDir = Path.Combine(rootDir, "blobs");
        EnsurePrivateDirectory(blobsDir);
        IcebergLocalFileIO.RejectLinks(blobsDir);

        CleanupOrphanTempFiles(blobsDir);

        string dbPath = Path.Combine(rootDir, "cache_index.sqlite");
        IcebergLocalFileIO.RejectLinks(dbPath);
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
            cmd.CommandText = """
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=NORMAL;
                PRAGMA busy_timeout=5000;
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
        if (!OperatingSystem.IsWindows())
            TryRestrictFileMode(dbPath);
    }

    public bool TryRead(string key, out byte[] data)
    {
        string keyHash = HashKey(key);
        string blobPath = BlobPath(keyHash);
        long expectedSize;
        string expectedSha;

        lock (gate)
        {
            if (disposed)
            {
                data = default!;
                return false;
            }
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT size_bytes, sha256 FROM cache_entries WHERE key_hash = $h;";
            cmd.Parameters.AddWithValue("$h", keyHash);
            using var reader = cmd.ExecuteReader();
            if (!reader.Read())
            {
                data = default!;
                return false;
            }
            expectedSize = reader.GetInt64(0);
            expectedSha = reader.GetString(1);
        }

        byte[]? bytes = null;
        try
        {
            IcebergLocalFileIO.RejectLinks(blobPath);
            if (!File.Exists(blobPath))
            {
                RemoveEntry(keyHash, blobPath);
                data = default!;
                return false;
            }
            var info = new FileInfo(blobPath);
            if (info.Length != expectedSize || expectedSize < 0 || expectedSize > int.MaxValue)
            {
                RemoveEntry(keyHash, blobPath);
                data = default!;
                return false;
            }
            bytes = File.ReadAllBytes(blobPath);
            if (bytes.Length != expectedSize)
            {
                RemoveEntry(keyHash, blobPath);
                data = default!;
                return false;
            }
            string actualSha = Convert.ToHexStringLower(SHA256.HashData(bytes));
            if (!string.Equals(actualSha, expectedSha, StringComparison.Ordinal))
            {
                RemoveEntry(keyHash, blobPath);
                data = default!;
                return false;
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            RemoveEntry(keyHash, blobPath);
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
                    touch.CommandText = "UPDATE cache_entries SET last_access_ms = $ts WHERE key_hash = $h;";
                    touch.Parameters.AddWithValue("$ts", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
                    touch.Parameters.AddWithValue("$h", keyHash);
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
        if (data.Length == 0 || data.Length > Math.Max(4096L, maxDiskBytes / 2))
            return;
        string keyHash = HashKey(key);
        string shardDir = Path.Combine(blobsDir, keyHash[..2]);
        string destPath = Path.Combine(shardDir, keyHash + ".bin");
        string tmpPath = Path.Combine(shardDir, keyHash + "." + Guid.NewGuid().ToString("N") + ".tmp");
        string sha256 = Convert.ToHexStringLower(SHA256.HashData(data));
        byte[] copy = data.ToArray();

        try
        {
            EnsurePrivateDirectory(shardDir);
            IcebergLocalFileIO.RejectLinks(shardDir);
            using (var fs = new FileStream(tmpPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024))
                fs.Write(copy);
            if (!OperatingSystem.IsWindows())
                TryRestrictFileMode(tmpPath);
            File.Move(tmpPath, destPath, overwrite: true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            TryDeleteFile(tmpPath);
            return;
        }

        lock (gate)
        {
            if (disposed)
            {
                TryDeleteFile(destPath);
                return;
            }
            try
            {
                using var tx = connection.BeginTransaction();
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
                tx.Commit();
            }
            catch (SqliteException)
            {
                TryDeleteFile(destPath);
            }
        }
    }

    public void Remove(string key)
    {
        string keyHash = HashKey(key);
        RemoveEntry(keyHash, BlobPath(keyHash));
    }

    public void Clear()
    {
        lock (gate)
        {
            if (disposed) return;
            try
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = "DELETE FROM cache_entries;";
                cmd.ExecuteNonQuery();
            }
            catch (SqliteException) { }

            if (Directory.Exists(blobsDir))
            {
                foreach (string file in Directory.EnumerateFiles(blobsDir, "*", SearchOption.AllDirectories))
                    TryDeleteFile(file);
            }
        }
    }

    public (int Entries, long Bytes, long MaxBytes) GetDiskStats()
    {
        lock (gate)
        {
            if (disposed) return (0, 0L, maxDiskBytes);
            try
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = "SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM cache_entries;";
                using var reader = cmd.ExecuteReader();
                if (reader.Read())
                    return (reader.GetInt32(0), reader.GetInt64(1), maxDiskBytes);
            }
            catch (SqliteException) { }
            return (0, 0L, maxDiskBytes);
        }
    }

    private void RemoveEntry(string keyHash, string blobPath)
    {
        TryDeleteFile(blobPath);
        lock (gate)
        {
            if (disposed) return;
            try
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = "DELETE FROM cache_entries WHERE key_hash = $h;";
                cmd.Parameters.AddWithValue("$h", keyHash);
                cmd.ExecuteNonQuery();
            }
            catch (SqliteException) { }
        }
    }

    private void EvictToBudgetLocked(SqliteTransaction tx, string protectedHash)
    {
        long total;
        using (var sumCmd = connection.CreateCommand())
        {
            sumCmd.Transaction = tx;
            sumCmd.CommandText = "SELECT COALESCE(SUM(size_bytes), 0) FROM cache_entries;";
            total = Convert.ToInt64(sumCmd.ExecuteScalar());
        }
        if (total <= maxDiskBytes) return;

        var victims = new List<(string Hash, long Size)>();
        using (var sel = connection.CreateCommand())
        {
            sel.Transaction = tx;
            sel.CommandText = "SELECT key_hash, size_bytes FROM cache_entries WHERE key_hash != $p ORDER BY last_access_ms ASC;";
            sel.Parameters.AddWithValue("$p", protectedHash);
            using var reader = sel.ExecuteReader();
            while (total > maxDiskBytes && reader.Read())
            {
                string h = reader.GetString(0);
                long sz = reader.GetInt64(1);
                victims.Add((h, sz));
                total -= sz;
            }
        }
        foreach (var (h, _) in victims)
        {
            using var del = connection.CreateCommand();
            del.Transaction = tx;
            del.CommandText = "DELETE FROM cache_entries WHERE key_hash = $h;";
            del.Parameters.AddWithValue("$h", h);
            del.ExecuteNonQuery();
            TryDeleteFile(BlobPath(h));
        }
    }

    private string BlobPath(string keyHash) => Path.Combine(blobsDir, keyHash[..2], keyHash + ".bin");

    private static string HashKey(string key) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(key)));

    private static void EnsurePrivateDirectory(string path)
    {
        Directory.CreateDirectory(path);
        if (!OperatingSystem.IsWindows())
        {
            try
            {
                File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
        }
    }

    private static void TryRestrictFileMode(string path)
    {
        if (OperatingSystem.IsWindows()) return;
        try
        {
            if (File.Exists(path))
                File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite);
        }
        catch (IOException) { }
        catch (UnauthorizedAccessException) { }
    }

    private static void CleanupOrphanTempFiles(string dir)
    {
        try
        {
            foreach (string tmp in Directory.EnumerateFiles(dir, "*.tmp", SearchOption.AllDirectories))
                TryDeleteFile(tmp);
        }
        catch (IOException) { }
        catch (UnauthorizedAccessException) { }
    }

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path)) File.Delete(path);
        }
        catch (IOException) { }
        catch (UnauthorizedAccessException) { }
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
