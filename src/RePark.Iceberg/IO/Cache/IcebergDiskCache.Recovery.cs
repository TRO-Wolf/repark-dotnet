using System.IO.Enumeration;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;
using SQLitePCL;

namespace RePark.Iceberg;

internal sealed partial class IcebergDiskCache
{
    private bool TryGetEntry(string keyHash, SqliteTransaction? transaction, out long size, out string sha, out long lastAccessMs)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "SELECT size_bytes, sha256, last_access_ms FROM cache_entries WHERE key_hash = $h;";
        cmd.Parameters.AddWithValue("$h", keyHash);
        using var reader = cmd.ExecuteReader();
        if (reader.Read())
        {
            size = reader.GetInt64(0);
            sha = reader.GetString(1);
            lastAccessMs = reader.GetInt64(2);
            return true;
        }
        size = 0;
        sha = string.Empty;
        lastAccessMs = 0;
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
                    !TryGetEntry(keyHash, tx, out long currentSize, out string currentSha, out _) ||
                    currentSize != observedSize || currentSha != observedSha)
                    return;
                // Metadata can be unchanged after another writer repaired the same bytes.
                // Only the failed-read path takes this lock and revalidates the current file.
                if (TryReadBlob(keyHash, currentSize, currentSha, out _)) return;
                TryDeleteFile(BlobPath(keyHash));
                int deleted = DeleteEntry(keyHash, tx);
                pendingTouches.Remove(keyHash);
                if (deleted > 0 && TryReadMetaLocked(tx, out int entries, out long totalBytes))
                    SetMetaLocked(tx, Math.Max(0, entries - deleted), Math.Max(0L, totalBytes - currentSize));
                statsValid = false;
                tx.Commit();
            }
            catch (SqliteException) { }
        }
    }

    private int DeleteEntry(string keyHash, SqliteTransaction transaction)
    {
        using var cmd = connection.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "DELETE FROM cache_entries WHERE key_hash = $h;";
        cmd.Parameters.AddWithValue("$h", keyHash);
        return cmd.ExecuteNonQuery();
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
            int capacityHint = TryReadMetaLocked(tx, out int hintEntries, out _) ? Math.Clamp(hintEntries, 0, 1_000_000) : 0;
            ReadIndexedEntries(capacityHint, out var indexedSizes, out var invalidRowIds);
            int validCount = indexedSizes.Count;

            // Remove each confirmed match from the pending index. Only missing
            // or invalid entries remain after a complete traversal. An interrupted
            // same-length replacement is SHA-verified on its next read.
            long reconciledBytes = ScanOwnedFiles(indexedSizes, deleteUnexpected: true, out _);

            if (invalidRowIds.Count > 0)
            {
                using var delRowId = connection.CreateCommand();
                delRowId.Transaction = tx;
                delRowId.CommandText = "DELETE FROM cache_entries WHERE rowid = $rid;";
                var ridParam = delRowId.Parameters.Add("$rid", SqliteType.Integer);
                delRowId.Prepare();
                foreach (long rid in invalidRowIds)
                {
                    ridParam.Value = rid;
                    delRowId.ExecuteNonQuery();
                }
            }
            if (indexedSizes.Count > 0)
            {
                using var delHash = connection.CreateCommand();
                delHash.Transaction = tx;
                delHash.CommandText = "DELETE FROM cache_entries WHERE key_hash = $h;";
                var hashParam = delHash.Parameters.Add("$h", SqliteType.Text);
                delHash.Prepare();
                foreach (string hash in indexedSizes.Keys)
                {
                    hashParam.Value = hash;
                    delHash.ExecuteNonQuery();
                }
            }

            int remainingEntries = validCount - indexedSizes.Count;
            long remainingBytes = reconciledBytes;
            EvictToBudgetLocked(tx, protectedHash: null, ref remainingEntries, ref remainingBytes);
            SetMetaLocked(tx, remainingEntries, remainingBytes);
            long version = ReadDataVersionLocked(tx);
            statsValid = false;
            tx.Commit();
            CacheStatsLocked(remainingEntries, remainingBytes, version);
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
        if (!TryReadMetaLocked(tx, out int metaEntries, out long metaBytes))
            return false;
        ReadIndexedEntries(Math.Clamp(metaEntries, 0, 1_000_000), out var indexedSizes, out var invalidRowIds);
        long version = ReadDataVersionLocked(tx);
        if (invalidRowIds.Count != 0) return false;
        int validCount = indexedSizes.Count;
        long reconciledBytes = ScanOwnedFiles(indexedSizes, deleteUnexpected: false, out bool hasUnexpected);
        if (hasUnexpected || indexedSizes.Count != 0 || reconciledBytes > maxDiskBytes ||
            metaEntries != validCount || metaBytes != reconciledBytes)
            return false;
        entries = validCount;
        bytes = reconciledBytes;
        dataVersion = version;
        return true;
    }

    private void ReadIndexedEntries(int capacityHint, out Dictionary<string, long> indexedSizes,
        out List<long> invalidRowIds)
    {
        indexedSizes = new Dictionary<string, long>(capacityHint, StringComparer.Ordinal);
        invalidRowIds = [];
        int rc = raw.sqlite3_prepare_v2(connection.Handle,
            "SELECT rowid, key_hash, size_bytes, sha256 FROM cache_entries;", out var stmt);
        SqliteException.ThrowExceptionForRC(rc, connection.Handle);
        using (stmt)
        {
            while (true)
            {
                rc = raw.sqlite3_step(stmt);
                if (rc == raw.SQLITE_DONE) break;
                if (rc != raw.SQLITE_ROW) SqliteException.ThrowExceptionForRC(rc, connection.Handle);

                if (raw.sqlite3_column_type(stmt, 1) == raw.SQLITE_TEXT
                    && raw.sqlite3_column_type(stmt, 2) == raw.SQLITE_INTEGER
                    && raw.sqlite3_column_type(stmt, 3) == raw.SQLITE_TEXT)
                {
                    ReadOnlySpan<byte> keyBytes = raw.sqlite3_column_blob(stmt, 1);
                    long size = raw.sqlite3_column_int64(stmt, 2);
                    if (size > 0 && size <= int.MaxValue
                        && IsLowerHex(keyBytes, 64)
                        && IsLowerHex(raw.sqlite3_column_blob(stmt, 3), 64))
                    {
                        indexedSizes.Add(Encoding.ASCII.GetString(keyBytes), size);
                        continue;
                    }
                }
                invalidRowIds.Add(raw.sqlite3_column_int64(stmt, 0));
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
