using System.Security.Cryptography;
using Microsoft.Data.Sqlite;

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
            using var tx = connection.BeginTransaction(deferred: false);
            var indexedSizes = new Dictionary<string, long>(StringComparer.Ordinal);
            var invalidHashes = new List<string>();
            using (var cmd = connection.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = "SELECT key_hash, size_bytes, sha256 FROM cache_entries;";
                using var reader = cmd.ExecuteReader();
                while (reader.Read())
                {
                    string hash = reader.GetString(0);
                    long size = reader.GetInt64(1);
                    if (IsLowerHex(hash, 64) && size > 0 && size <= int.MaxValue && IsLowerHex(reader.GetString(2), 64))
                        indexedSizes.Add(hash, size);
                    else
                        invalidHashes.Add(hash);
                }
            }

            // Remove each confirmed match from the pending index. Only missing
            // or invalid entries remain after a complete traversal. An interrupted
            // same-length replacement is SHA-verified on its next read.
            foreach (var (file, hash, temporary) in EnumerateOwnedFiles())
            {
                if (!temporary && indexedSizes.TryGetValue(hash, out long size) && file.Length == size)
                    indexedSizes.Remove(hash);
                else
                    TryDeleteFile(file.FullName);
            }

            foreach (string hash in invalidHashes) DeleteEntry(hash, tx);
            foreach (string hash in indexedSizes.Keys) DeleteEntry(hash, tx);
            EvictToBudgetLocked(tx, protectedHash: null);
            tx.Commit();
        }
        // A partial directory listing cannot establish that an indexed file is missing.
        // Leave the index for a later open or an individual verified cache miss.
        catch (Exception ex) when (ex is SqliteException or IOException or UnauthorizedAccessException) { }
    }

    private IEnumerable<(FileInfo File, string Hash, bool Temporary)> EnumerateOwnedFiles()
    {
        IcebergLocalFileIO.RejectLinks(blobsDir);
        foreach (var shard in new DirectoryInfo(blobsDir).EnumerateDirectories())
        {
            if (!IsLowerHex(shard.Name, 2) || (shard.Attributes & FileAttributes.ReparsePoint) != 0) continue;
            IcebergLocalFileIO.RejectLinks(shard.FullName);
            foreach (var file in shard.EnumerateFiles())
            {
                string name = file.Name;
                bool temporary = name.Length == 101 && name[64] == '.' && name.EndsWith(".tmp", StringComparison.Ordinal)
                    && IsLowerHex(name.AsSpan(65, 32), 32);
                if (!temporary && (name.Length != 68 || !name.EndsWith(".bin", StringComparison.Ordinal))) continue;
                if (!name.StartsWith(shard.Name, StringComparison.Ordinal) || !IsLowerHex(name.AsSpan(0, 64), 64)
                    || (file.Attributes & FileAttributes.ReparsePoint) != 0) continue;
                yield return (file, name[..64], temporary);
            }
        }
    }

    private static bool IsLowerHex(ReadOnlySpan<char> value, int length)
    {
        if (value.Length != length) return false;
        foreach (char c in value)
            if (c is not (>= '0' and <= '9') and not (>= 'a' and <= 'f')) return false;
        return true;
    }
}
