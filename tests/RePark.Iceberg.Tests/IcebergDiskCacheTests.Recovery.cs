using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed partial class IcebergDiskCacheTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(64)]
    [InlineData(4095)]
    public void DiskCache_TinyQuotaRejectsOversizedItemsAndRetainsExactFit(int quota)
    {
        using var files = new DiskCacheFiles();
        using var cache = new IcebergDiskCache(files.Root, quota);
        byte[] exact = Enumerable.Repeat((byte)1, quota).ToArray();
        byte[] oversized = new byte[quota + 1];

        cache.Write("too-large", oversized);
        Assert.Equal((0, 0L, (long)quota), cache.GetDiskStats());
        Assert.Empty(files.BlobFiles());

        cache.Write("exact", exact);
        cache.Write("exact", oversized);
        Assert.True(cache.TryRead("exact", out byte[] read));
        Assert.Equal(exact, read);
        cache.Write("replacement", exact);

        Assert.False(cache.TryRead("exact", out _));
        Assert.True(cache.TryRead("replacement", out read));
        Assert.Equal(exact, read);
        Assert.Equal((1, (long)quota, (long)quota), cache.GetDiskStats());
        Assert.Equal((long)quota, Assert.Single(files.BlobFiles()).Length);
    }

    [Fact]
    public void DiskCache_ReopenRemovesInterruptedFilesAndMissingRowsButPreservesUnknownFiles()
    {
        using var files = new DiskCacheFiles();
        byte[] payload = Enumerable.Repeat((byte)7, 16).ToArray();
        using (var cache = new IcebergDiskCache(files.Root, 128))
        {
            foreach (string key in new[] { "healthy", "missing", "truncated", "same-length-replacement" })
                cache.Write(key, payload);
        }

        File.Delete(files.BlobPath("missing"));
        File.WriteAllBytes(files.BlobPath("truncated"), new byte[3]);
        File.WriteAllBytes(files.BlobPath("same-length-replacement"), new byte[payload.Length]);
        string orphan = files.BlobPath("unindexed-publication");
        files.Put(orphan, new byte[11]);
        string temporary = files.TempPath("interrupted-temp");
        files.Put(temporary, new byte[9]);

        string hash = CacheHash("wrong-shard");
        string wrongShard = hash[..2] == "00" ? "01" : "00";
        string[] unknown =
        [
            Path.Combine(files.Root, "blobs", "notes.tmp"),
            Path.Combine(Path.GetDirectoryName(orphan)!, "manual.tmp"),
            Path.Combine(Path.GetDirectoryName(orphan)!, "notes.bin"),
            Path.Combine(files.Root, "blobs", wrongShard, hash + ".bin"),
            Path.Combine(Path.GetDirectoryName(orphan)!, "nested", hash + "." + Guid.NewGuid().ToString("N") + ".tmp")
        ];
        foreach (string path in unknown) files.Put(path, payload);

        using var reopened = new IcebergDiskCache(files.Root, 128);
        Assert.Equal((2, 32L, 128L), reopened.GetDiskStats());
        Assert.False(File.Exists(orphan));
        Assert.False(File.Exists(temporary));
        Assert.False(File.Exists(files.BlobPath("truncated")));
        Assert.False(reopened.TryRead("missing", out _));
        Assert.False(reopened.TryRead("truncated", out _));
        Assert.True(reopened.TryRead("healthy", out byte[] read));
        Assert.Equal(payload, read);

        // A same-length interrupted replacement is validated lazily, without hashing all
        // healthy cache contents on startup.
        Assert.False(reopened.TryRead("same-length-replacement", out _));
        Assert.False(File.Exists(files.BlobPath("same-length-replacement")));
        Assert.Equal((1, 16L, 128L), reopened.GetDiskStats());
        Assert.All(unknown, path => Assert.Equal(payload, File.ReadAllBytes(path)));

        reopened.Clear();
        Assert.Equal((0, 0L, 128L), reopened.GetDiskStats());
        Assert.False(File.Exists(files.BlobPath("healthy")));
        Assert.All(unknown, path => Assert.Equal(payload, File.ReadAllBytes(path)));
    }

    [Fact]
    public void DiskCache_ReopenWithSmallerQuotaEvictsByPersistedLru()
    {
        using var files = new DiskCacheFiles();
        byte[] payload = new byte[16];
        using (var cache = new IcebergDiskCache(files.Root, 128))
        {
            cache.Write("first", payload);
            cache.Write("second", payload);
            cache.Write("third", payload);
        }
        using (var index = files.OpenIndex())
        {
            using var cmd = index.CreateCommand();
            cmd.CommandText = """
                UPDATE cache_entries SET last_access_ms = CASE key_hash
                    WHEN $first THEN 1 WHEN $second THEN 2 ELSE 3 END;
                """;
            cmd.Parameters.AddWithValue("$first", CacheHash("first"));
            cmd.Parameters.AddWithValue("$second", CacheHash("second"));
            cmd.ExecuteNonQuery();
        }

        using var reopened = new IcebergDiskCache(files.Root, 16);
        Assert.Equal((1, 16L, 16L), reopened.GetDiskStats());
        Assert.False(reopened.TryRead("first", out _));
        Assert.False(reopened.TryRead("second", out _));
        Assert.True(reopened.TryRead("third", out byte[] read));
        Assert.Equal(payload, read);
        Assert.Equal(files.BlobPath("third"), Assert.Single(files.BlobFiles()).FullName);
    }

    [Fact]
    public void DiskCache_ReopenRejectsMalformedRowsAndDirectoriesBeforeBudgeting()
    {
        using var files = new DiskCacheFiles();
        byte[] payload = new byte[16];
        using (var cache = new IcebergDiskCache(files.Root, 256))
        {
            foreach (string key in new[] { "first", "newest", "missing", "truncated", "invalid-sha", "invalid-size", "directory" })
                cache.Write(key, payload);
        }
        File.Delete(files.BlobPath("missing"));
        File.WriteAllBytes(files.BlobPath("truncated"), new byte[1]);
        File.Delete(files.BlobPath("directory"));
        Directory.CreateDirectory(files.BlobPath("directory"));
        string nested = Path.Combine(files.BlobPath("directory"), "preserved.txt");
        File.WriteAllBytes(nested, payload);
        using (var index = files.OpenIndex())
        {
            using var cmd = index.CreateCommand();
            cmd.CommandText = """
                UPDATE cache_entries SET last_access_ms = CASE key_hash WHEN $newest THEN 2 ELSE 1 END;
                UPDATE cache_entries SET sha256 = $invalidSha WHERE key_hash = $shaHash;
                UPDATE cache_entries SET size_bytes = $invalidSize WHERE key_hash = $sizeHash;
                INSERT INTO cache_entries(key_hash, size_bytes, sha256, last_access_ms)
                VALUES ('not-a-cache-hash', 16, $invalidSha, 0);
                """;
            cmd.Parameters.AddWithValue("$newest", CacheHash("newest"));
            cmd.Parameters.AddWithValue("$invalidSha", new string('A', 64));
            cmd.Parameters.AddWithValue("$shaHash", CacheHash("invalid-sha"));
            cmd.Parameters.AddWithValue("$invalidSize", long.MaxValue);
            cmd.Parameters.AddWithValue("$sizeHash", CacheHash("invalid-size"));
            cmd.ExecuteNonQuery();
        }

        using var reopened = new IcebergDiskCache(files.Root, 16);
        Assert.Equal((1, 16L, 16L), reopened.GetDiskStats());
        Assert.True(reopened.TryRead("newest", out byte[] read));
        Assert.Equal(payload, read);
        foreach (string key in new[] { "first", "missing", "truncated", "invalid-sha", "invalid-size", "directory" })
            Assert.False(reopened.TryRead(key, out _));
        Assert.Equal(payload, File.ReadAllBytes(nested));
        Assert.Equal(files.BlobPath("newest"), Assert.Single(files.BlobFiles()).FullName);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DiskCache_StaleFailedReadPreservesConcurrentRepair(bool changeMetadata)
    {
        using var files = new DiskCacheFiles();
        using var reader = new IcebergDiskCache(files.Root, 128);
        using var writer = new IcebergDiskCache(files.Root, 128);
        byte[] original = Enumerable.Repeat((byte)3, 16).ToArray();
        byte[] repaired = changeMetadata ? Enumerable.Repeat((byte)4, 17).ToArray() : original;
        writer.Write("shared", original);
        string observedSha = Convert.ToHexStringLower(SHA256.HashData(original));

        // Capture the exact failed-read observation, then let the other instance repair
        // before the pending cleanup acquires its SQLite writer reservation.
        File.WriteAllBytes(files.BlobPath("shared"), new byte[original.Length]);
        writer.Write("shared", repaired);
        reader.RemoveInvalidEntry(CacheHash("shared"), original.Length, observedSha);

        Assert.True(reader.TryRead("shared", out byte[] read));
        Assert.Equal(repaired, read);
        Assert.Equal((1, repaired.LongLength, 128L), reader.GetDiskStats());
        Assert.Equal(repaired.LongLength, Assert.Single(files.BlobFiles()).Length);
    }

    [Fact]
    public void DiskCache_FailedIndexPublicationCleansOwnedFilesAndAllowsRetry()
    {
        using var files = new DiskCacheFiles();
        using var cache = new IcebergDiskCache(files.Root, 128);
        byte[] payload = new byte[16];
        cache.Write("healthy", payload);
        using var index = files.OpenIndex();
        using var cmd = index.CreateCommand();
        cmd.CommandText = """
            CREATE TRIGGER reject_publication BEFORE INSERT ON cache_entries
            BEGIN SELECT RAISE(ABORT, 'synthetic publication failure'); END;
            """;
        cmd.ExecuteNonQuery();

        cache.Write("retry", payload);
        Assert.False(cache.TryRead("retry", out _));
        Assert.True(cache.TryRead("healthy", out byte[] read));
        Assert.Equal(payload, read);
        Assert.Equal((1, 16L, 128L), cache.GetDiskStats());
        Assert.Equal(files.BlobPath("healthy"), Assert.Single(files.BlobFiles()).FullName);
        Assert.Empty(Directory.EnumerateFiles(Path.Combine(files.Root, "blobs"), "*.tmp", SearchOption.AllDirectories));

        cmd.CommandText = "DROP TRIGGER reject_publication;";
        cmd.ExecuteNonQuery();
        cache.Write("retry", payload);
        Assert.True(cache.TryRead("retry", out read));
        Assert.Equal(payload, read);
    }

    [Fact]
    public void DiskCache_CleanupAndWritesPreserveLinksAndTheirTargets()
    {
        if (OperatingSystem.IsWindows()) return;
        using var files = new DiskCacheFiles();
        using (var initial = new IcebergDiskCache(files.Root, 128)) { }
        byte[] payload = new byte[16];
        string target = Path.Combine(files.Root, "outside.bin");
        files.Put(target, payload);
        string linkedBlob = files.BlobPath("linked");
        Directory.CreateDirectory(Path.GetDirectoryName(linkedBlob)!);
        File.CreateSymbolicLink(linkedBlob, target);

        string shardName = CacheHash("linked")[..2] == "ff" ? "fe" : "ff";
        string linkedShard = Path.Combine(files.Root, "blobs", shardName);
        string outside = Path.Combine(files.Root, "outside-shard");
        Directory.CreateDirectory(outside);
        string outsideBlob = Path.Combine(outside, shardName + new string('f', 62) + ".bin");
        files.Put(outsideBlob, payload);
        Directory.CreateSymbolicLink(linkedShard, outside);

        using var cache = new IcebergDiskCache(files.Root, 128);
        cache.Write("linked", new byte[17]);
        Assert.False(cache.TryRead("linked", out _));
        cache.Remove("linked");
        cache.Clear();
        Assert.NotNull(new FileInfo(linkedBlob).LinkTarget);
        Assert.NotNull(new DirectoryInfo(linkedShard).LinkTarget);
        Assert.Equal(payload, File.ReadAllBytes(target));
        Assert.Equal(payload, File.ReadAllBytes(outsideBlob));
        Assert.Equal((0, 0L, 128L), cache.GetDiskStats());
    }

    [Fact]
    public void DiskCache_GetDiskStatsRefreshesAcrossConnectionsAndLocalMutations()
    {
        using var files = new DiskCacheFiles();
        byte[] a = Enumerable.Repeat((byte)1, 32).ToArray();
        byte[] b = Enumerable.Repeat((byte)2, 48).ToArray();
        using var reader = new IcebergDiskCache(files.Root, 256);
        using var writer = new IcebergDiskCache(files.Root, 256);

        Assert.Equal((0, 0L, 256L), reader.GetDiskStats());
        Assert.Equal((0, 0L, 256L), reader.GetDiskStats());

        writer.Write("k1", a);
        Assert.Equal((1, 32L, 256L), reader.GetDiskStats());
        Assert.Equal((1, 32L, 256L), reader.GetDiskStats());

        reader.Write("k2", b);
        Assert.Equal((2, 80L, 256L), reader.GetDiskStats());
        Assert.Equal((2, 80L, 256L), writer.GetDiskStats());

        using (var external = files.OpenIndex())
        {
            byte[] c = Enumerable.Repeat((byte)3, 16).ToArray();
            files.Put(files.BlobPath("k3"), c);
            using var cmd = external.CreateCommand();
            cmd.CommandText = "INSERT INTO cache_entries(key_hash, size_bytes, sha256, last_access_ms) VALUES ($h, $sz, $sha, 10);";
            cmd.Parameters.AddWithValue("$h", CacheHash("k3"));
            cmd.Parameters.AddWithValue("$sz", c.LongLength);
            cmd.Parameters.AddWithValue("$sha", Convert.ToHexStringLower(SHA256.HashData(c)));
            cmd.ExecuteNonQuery();
        }
        Assert.Equal((3, 96L, 256L), reader.GetDiskStats());

        reader.Remove("k2");
        Assert.Equal((2, 48L, 256L), reader.GetDiskStats());
        Assert.Equal((2, 48L, 256L), writer.GetDiskStats());

        writer.Clear();
        Assert.Equal((0, 0L, 256L), writer.GetDiskStats());
        Assert.Equal((0, 0L, 256L), reader.GetDiskStats());
    }

    [Fact]
    public async Task DiskCache_ConcurrentCleanReopensAndAnomalyFallbackPreserveIntegrity()
    {
        using var files = new DiskCacheFiles();
        byte[] payload = Enumerable.Repeat((byte)9, 64).ToArray();
        using (var seed = new IcebergDiskCache(files.Root, 16 * 1024))
        {
            for (int i = 0; i < 64; i++)
                seed.Write($"entry-{i}", payload);
        }

        using var cleanBarrier = new Barrier(8);
        var cleanTasks = Enumerable.Range(0, 8).Select(_ => Task.Factory.StartNew(() =>
        {
            Assert.True(cleanBarrier.SignalAndWait(TimeSpan.FromSeconds(15)));
            using var cache = new IcebergDiskCache(files.Root, 16 * 1024);
            Assert.Equal((64, 64L * 64, 16L * 1024), cache.GetDiskStats());
            Assert.True(cache.TryRead("entry-0", out byte[] read));
            Assert.Equal(payload, read);
        }, TaskCreationOptions.LongRunning)).ToArray();
        await Task.WhenAll(cleanTasks);

        // Inject orphan, temp file, missing blob, and smaller quota simultaneously across 4 concurrent opens.
        File.Delete(files.BlobPath("entry-0"));
        string orphan = files.BlobPath("orphan-entry");
        files.Put(orphan, new byte[20]);
        string temp = files.TempPath("abandoned-temp");
        files.Put(temp, new byte[12]);

        using var repairBarrier = new Barrier(4);
        var repairTasks = Enumerable.Range(0, 4).Select(_ => Task.Factory.StartNew(() =>
        {
            Assert.True(repairBarrier.SignalAndWait(TimeSpan.FromSeconds(15)));
            using var cache = new IcebergDiskCache(files.Root, 1024);
            var stats = cache.GetDiskStats();
            Assert.True(stats.Entries is > 0 and <= 16, $"Expected <= 16 entries, got {stats.Entries}");
            Assert.True(stats.Bytes <= 1024, $"Expected <= 1024 bytes, got {stats.Bytes}");
        }, TaskCreationOptions.LongRunning)).ToArray();
        await Task.WhenAll(repairTasks);

        Assert.False(File.Exists(orphan));
        Assert.False(File.Exists(temp));
        using var finalCheck = new IcebergDiskCache(files.Root, 1024);
        var finalStats = finalCheck.GetDiskStats();
        Assert.Equal(16, finalStats.Entries);
        Assert.Equal(1024L, finalStats.Bytes);
        Assert.Equal(16, files.BlobFiles().Length);
    }

    private static string CacheHash(string key) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(key)));

    private sealed class DiskCacheFiles : IDisposable
    {
        public string Root { get; } = Path.Combine(Path.GetTempPath(), "qengine-cache-recovery-" + Guid.NewGuid().ToString("N"));

        public string BlobPath(string key)
        {
            string hash = CacheHash(key);
            return Path.Combine(Root, "blobs", hash[..2], hash + ".bin");
        }

        public string TempPath(string key)
        {
            string hash = CacheHash(key);
            return Path.Combine(Root, "blobs", hash[..2], hash + "." + Guid.NewGuid().ToString("N") + ".tmp");
        }

        public void Put(string path, byte[] data)
        {
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            File.WriteAllBytes(path, data);
        }

        public FileInfo[] BlobFiles() =>
            new DirectoryInfo(Path.Combine(Root, "blobs")).GetFiles("*.bin", SearchOption.AllDirectories);

        public SqliteConnection OpenIndex()
        {
            var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = Path.Combine(Root, "cache_index.sqlite"),
                Pooling = false
            }.ToString());
            connection.Open();
            return connection;
        }

        public void Dispose()
        {
            if (Directory.Exists(Root)) Directory.Delete(Root, recursive: true);
        }
    }
}
