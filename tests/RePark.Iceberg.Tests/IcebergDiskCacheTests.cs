using System.Text;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed partial class IcebergDiskCacheTests
{
    [Fact]
    public void DiskCache_PersistsAcrossRestartsEnforcesLruBudgetAndSelfHealsCorruption()
    {
        string dir = Path.Combine(Path.GetTempPath(), "qengine-disk-cache-" + Guid.NewGuid().ToString("N"));
        try
        {
            byte[] b1 = Encoding.UTF8.GetBytes(new string('1', 2500));
            byte[] b2 = Encoding.UTF8.GetBytes(new string('2', 2500));
            byte[] b3 = Encoding.UTF8.GetBytes(new string('3', 2500));

            using (var cache = new IcebergDiskCache(dir, maxDiskBytes: 6000))
            {
                cache.Write("secret-token-should-not-appear-in-filename:key1", b1);
                Thread.Sleep(15);
                cache.Write("key2", b2);
                Thread.Sleep(15);
                // Touch key1 so key2 becomes the LRU victim.
                Assert.True(cache.TryRead("secret-token-should-not-appear-in-filename:key1", out var r1));
                Assert.Equal(b1, r1);
                Thread.Sleep(15);
                // Writing b3 (2500 bytes) pushes total to 7500 > 6000 -> evicts key2.
                cache.Write("key3", b3);

                var stats = cache.GetDiskStats();
                Assert.True(stats.Bytes <= 6000, $"Expected disk bytes <= 6000, got {stats.Bytes}");
                Assert.Equal(2, stats.Entries);
                Assert.False(cache.TryRead("key2", out _));
                Assert.True(cache.TryRead("secret-token-should-not-appear-in-filename:key1", out _));
                Assert.True(cache.TryRead("key3", out _));
            }

            // Filenames must be SHA-256 hashes, never raw keys/URIs/secrets.
            var blobFiles = Directory.EnumerateFiles(Path.Combine(dir, "blobs"), "*.bin", SearchOption.AllDirectories).ToList();
            Assert.Equal(2, blobFiles.Count);
            Assert.All(blobFiles, f =>
            {
                Assert.DoesNotContain("secret", f, StringComparison.OrdinalIgnoreCase);
                Assert.Matches("^[0-9a-f]{64}\\.bin$", Path.GetFileName(f));
            });

            if (!OperatingSystem.IsWindows())
            {
                var mode = File.GetUnixFileMode(dir);
                Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute, mode);
            }

            // Reopen fresh instance on the same directory -> persists across restarts!
            using (var reopened = new IcebergDiskCache(dir, maxDiskBytes: 6000))
            {
                Assert.True(reopened.TryRead("key3", out var r3));
                Assert.Equal(b3, r3);

                // Corrupt all blob files on disk -> TryRead detects SHA-256 mismatch, deletes file & returns false.
                foreach (string f in blobFiles)
                {
                    byte[] raw = File.ReadAllBytes(f);
                    raw[0] ^= 0xFF;
                    File.WriteAllBytes(f, raw);
                }

                Assert.False(reopened.TryRead("key3", out _));
                Assert.False(reopened.TryRead("secret-token-should-not-appear-in-filename:key1", out _));
                Assert.Equal(0, reopened.GetDiskStats().Entries);

                reopened.Write("key4", b1);
                Assert.Equal(1, reopened.GetDiskStats().Entries);
                reopened.Clear();
                Assert.Equal(0, reopened.GetDiskStats().Entries);
                Assert.Empty(Directory.EnumerateFiles(Path.Combine(dir, "blobs"), "*", SearchOption.AllDirectories));
            }
        }
        finally
        {
            if (Directory.Exists(dir)) Directory.Delete(dir, recursive: true);
        }
    }
}
