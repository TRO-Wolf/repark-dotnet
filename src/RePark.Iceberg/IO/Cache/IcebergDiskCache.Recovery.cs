using System.IO.Enumeration;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;
using SQLitePCL;

namespace QEngine.Iceberg;

internal sealed partial class IcebergDiskCache
{
    private bool TryGetEntry(string keyHash, SqliteTransaction? transaction, out long size, out string sha)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "SELECT size_bytes, sha256 FROM cache_entries WHERE key_hash = $h;";
        cmd.Parameters.AddWithValue("$h", keyHash);
        using var reader = cmd.ExecuteReader();
        if (reader.Read())
        {
            size = reader.GetInt64(0);
            sha = reader.GetString(1);
            return true;
        }
        size = 0;
        sha = string.Empty;
        return false;
    }

    private bool TryReadBlob(string keyHash, long expectedSize, string expectedSha, out byte[] data)
    {
        data = default!;
        if (expectedSize <= 0 || expectedSize > int.MaxValue) return false;
        try
        {
            string path = BlobPath(keyHash);
            IcebergLocalFileIO.RejectLinks(path);
            // A reader can finish validating its immutable open file after another process
            // replaces or evicts the path, including on Windows.
            using var stream = new FileStream(path, FileMode.Open, FileAccess.Read,
                FileShare.Read | FileShare.Delete, 64 * 1024, FileOptions.SequentialScan);
            if (stream.Length != expectedSize) return false;
            byte[] bytes = new byte[(int)expectedSize];
            stream.ReadExactly(bytes);
            if (stream.Length != expectedSize ||
                !string.Equals(Convert.ToHexStringLower(SHA256.HashData(bytes)), expectedSha, StringComparison.Ordinal))
                return false;
            data = bytes;
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }

    // The observation may be stale by the time a reader acquires a write reservation.
    internal void RemoveInvalidEntry(string keyHash, long observedSize, string observedSha)
    {
        lock (gate)
        {
            if (disposed) return;
            try
            {
                using var tx = connection.BeginTransaction(deferred: false);
                if (!IsLowerHex(keyHash, 64) ||
                    !TryGetEntry(keyHash, tx, out long currentSize, out string currentSha) ||
                    currentSize != observedSize || currentSha != observedSha)
                    return;
                // Metadata can be unchanged after another writer repaired the same bytes.
                // Only the failed-read path takes this lock and revalidates the current file.
                if (TryReadBlob(keyHash, currentSize, currentSha, out _)) return;
                TryDeleteFile(BlobPath(keyHash));
                DeleteEntry(keyHash, tx);
                statsValid = false;
                tx.Commit();
            }
            catch (SqliteException) { }
        }
    }

    private void DeleteEntry(string keyHash, SqliteTransaction transaction)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "DELETE FROM cache_entries WHERE key_hash = $h;";
        cmd.Parameters.AddWithValue("$h", keyHash);
        cmd.ExecuteNonQuery();
    }

    private void ReconcileFiles()
    {
        try
        {
            // Verify index and blob shards under a read snapshot first so concurrent
            // clean opens run in parallel without taking SQLite's writer lock.
            if (TryVerifyCleanFiles(out int cleanEntries, out long cleanBytes, out long cleanVersion))
            {
                CacheStatsLocked(cleanEntries, cleanBytes, cleanVersion);
                return;
            }

            using var tx = connection.BeginTransaction(deferred: false);
            ReadIndexedEntries(tx, out var indexedSizes, out var invalidHashes);
            int validCount = indexedSizes.Count;

            // Remove each confirmed match from the pending index. Only missing
            // or invalid entries remain after a complete traversal. An interrupted
            // same-length replacement is SHA-verified on its next read.
            long reconciledBytes = ScanOwnedFiles(indexedSizes, deleteUnexpected: true, out _);

            foreach (string hash in invalidHashes) DeleteEntry(hash, tx);
            foreach (string hash in indexedSizes.Keys) DeleteEntry(hash, tx);
            int remainingEntries = validCount - indexedSizes.Count;
            bool evicted = reconciledBytes > maxDiskBytes;
            EvictToBudgetLocked(tx, protectedHash: null, reconciledBytes);
            long version = ReadDataVersionLocked(tx);
            statsValid = false;
            tx.Commit();
            if (!evicted) CacheStatsLocked(remainingEntries, reconciledBytes, version);
        }
        // A partial directory listing cannot establish that an indexed file is missing.
        // Leave the index for a later open or an individual verified cache miss.
        catch (Exception ex) when (ex is SqliteException or IOException or UnauthorizedAccessException or OverflowException) { }
    }

    private bool TryVerifyCleanFiles(out int entries, out long bytes, out long dataVersion)
    {
        entries = 0;
        bytes = 0;
        dataVersion = 0;
        using var tx = connection.BeginTransaction(deferred: true);
        ReadIndexedEntries(tx, out var indexedSizes, out var invalidHashes);
        long version = ReadDataVersionLocked(tx);
        if (invalidHashes.Count != 0) return false;
        int validCount = indexedSizes.Count;
        long reconciledBytes = ScanOwnedFiles(indexedSizes, deleteUnexpected: false, out bool hasUnexpected);
        if (hasUnexpected || indexedSizes.Count != 0 || reconciledBytes > maxDiskBytes)
            return false;
        entries = validCount;
        bytes = reconciledBytes;
        dataVersion = version;
        return true;
    }

    private void ReadIndexedEntries(SqliteTransaction tx, out Dictionary<string, long> indexedSizes,
        out List<string> invalidHashes)
    {
        int capacity = 0;
        using (var countCmd = connection.CreateCommand())
        {
            countCmd.Transaction = tx;
            countCmd.CommandText = "SELECT COUNT(*) FROM cache_entries;";
            long count = Convert.ToInt64(countCmd.ExecuteScalar());
            if (count > 0 && count <= int.MaxValue) capacity = (int)count;
        }

        indexedSizes = new Dictionary<string, long>(capacity, StringComparer.Ordinal);
        invalidHashes = [];
        int rc = raw.sqlite3_prepare_v2(connection.Handle,
            "SELECT key_hash, size_bytes, sha256 FROM cache_entries;", out var stmt);
        SqliteException.ThrowExceptionForRC(rc, connection.Handle);
        using (stmt)
        {
            while (true)
            {
                rc = raw.sqlite3_step(stmt);
                if (rc == raw.SQLITE_DONE) break;
                if (rc != raw.SQLITE_ROW) SqliteException.ThrowExceptionForRC(rc, connection.Handle);

                if (raw.sqlite3_column_type(stmt, 0) == raw.SQLITE_TEXT
                    && raw.sqlite3_column_type(stmt, 1) == raw.SQLITE_INTEGER
                    && raw.sqlite3_column_type(stmt, 2) == raw.SQLITE_TEXT)
                {
                    ReadOnlySpan<byte> keyBytes = raw.sqlite3_column_blob(stmt, 0);
                    long size = raw.sqlite3_column_int64(stmt, 1);
                    if (size > 0 && size <= int.MaxValue
                        && IsLowerHex(keyBytes, 64)
                        && IsLowerHex(raw.sqlite3_column_blob(stmt, 2), 64))
                    {
                        indexedSizes.Add(Encoding.ASCII.GetString(keyBytes), size);
                        continue;
                    }
                }
                if (raw.sqlite3_column_type(stmt, 0) != raw.SQLITE_NULL)
                    invalidHashes.Add(raw.sqlite3_column_text(stmt, 0).utf8_to_string());
            }
        }
    }

    private long ScanOwnedFiles(Dictionary<string, long> indexedSizes, bool deleteUnexpected, out bool hasUnexpected)
    {
        long total = 0;
        bool unexpected = false;
        var pending = indexedSizes.GetAlternateLookup<ReadOnlySpan<char>>();
        // Match names directly from the directory entry. Healthy files need neither
        // a FileInfo/full path nor a copied hash string during this complete scan.
        var options = new EnumerationOptions { AttributesToSkip = 0, IgnoreInaccessible = false };
        foreach (var (shardName, shardPath) in EnumerateOwnedShards())
        {
            var files = new FileSystemEnumerable<long>(shardPath, (ref FileSystemEntry file) =>
            {
                ReadOnlySpan<char> name = file.FileName;
                if (file.IsDirectory || !IsOwnedFileName(name, shardName, out bool temporary)
                    || (file.Attributes & FileAttributes.ReparsePoint) != 0)
                    return 0;
                if (!temporary && pending.TryGetValue(name[..64], out long size) && file.Length == size)
                {
                    pending.Remove(name[..64]);
                    return size;
                }
                unexpected = true;
                if (deleteUnexpected) TryDeleteFile(file.ToFullPath());
                return 0;
            }, options);
            foreach (long size in files)
            {
                if (!deleteUnexpected && unexpected) break;
                total = checked(total + size);
            }
            if (!deleteUnexpected && unexpected) break;
        }
        hasUnexpected = unexpected;
        return total;
    }

    private IEnumerable<(string Name, string FullPath)> EnumerateOwnedShards()
    {
        IcebergLocalFileIO.RejectLinks(blobsDir);
        var options = new EnumerationOptions { AttributesToSkip = 0, IgnoreInaccessible = false };
        var shards = new FileSystemEnumerable<(string Name, string FullPath)?>(blobsDir, (ref FileSystemEntry entry) =>
        {
            if (!entry.IsDirectory || !IsLowerHex(entry.FileName, 2)
                || (entry.Attributes & FileAttributes.ReparsePoint) != 0)
                return null;
            return (entry.FileName.ToString(), entry.ToFullPath());
        }, options);
        foreach (var shard in shards)
            if (shard is { } valid) yield return valid;
    }

    private static bool IsOwnedFileName(ReadOnlySpan<char> name, ReadOnlySpan<char> shard, out bool temporary)
    {
        temporary = name.Length == 101 && name[64] == '.' && name.EndsWith(".tmp", StringComparison.Ordinal)
            && IsLowerHex(name.Slice(65, 32), 32);
        return (temporary || (name.Length == 68 && name.EndsWith(".bin", StringComparison.Ordinal)))
            && name.StartsWith(shard, StringComparison.Ordinal) && IsLowerHex(name[..64], 64);
    }

    private static bool IsLowerHex(ReadOnlySpan<char> value, int length)
    {
        if (value.Length != length) return false;
        foreach (char c in value)
            if (c is not (>= '0' and <= '9') and not (>= 'a' and <= 'f')) return false;
        return true;
    }

    private static bool IsLowerHex(ReadOnlySpan<byte> value, int length)
    {
        if (value.Length != length) return false;
        foreach (byte b in value)
            if (b is not (>= (byte)'0' and <= (byte)'9') and not (>= (byte)'a' and <= (byte)'f')) return false;
        return true;
    }
}
