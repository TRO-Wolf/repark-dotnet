using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class LocalFileTests
{
    [Fact]
    public async Task WarehouseRejectsEscapesSymlinksAndUntrustedUris()
    {
        var root = Directory.CreateTempSubdirectory();
        try
        {
            string warehouse = root.CreateSubdirectory("warehouse").FullName;
            string outside = Path.Combine(root.FullName, "other");
            File.WriteAllText(outside, "forbidden");
            string inside = Path.Combine(warehouse, "ok #1");
            File.WriteAllText(inside, "ok");
            const string prefix = "example://bucket/table/";
            var files = new IcebergLocalFileIO(warehouse, prefix);
            Assert.Equal(inside, files.Resolve(new Uri(inside).AbsoluteUri));
            if (!OperatingSystem.IsWindows())
                Assert.Equal(inside, files.Resolve(new Uri(inside).AbsoluteUri.Replace("file:///", "file:/")));
            foreach (var bad in new[] { outside, new Uri(outside).AbsoluteUri, prefix + "../other",
                prefix + "%2e%2e/other", "file://remote/other", "example://bucket/other", "relative" })
                Assert.Throws<UnauthorizedAccessException>(() => files.Resolve(bad));
            if (!OperatingSystem.IsWindows())
            {
                var link = File.CreateSymbolicLink(Path.Combine(warehouse, "link"), outside);
                Assert.Throws<UnauthorizedAccessException>(() => files.Resolve(link.FullName));
                Directory.CreateSymbolicLink(Path.Combine(warehouse, "alias"), root.FullName);
                Assert.Throws<UnauthorizedAccessException>(() => files.Resolve(prefix + "alias/other"));
            }
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => files.OpenReadAsync(inside, new(true)).AsTask());
        }
        finally { root.Delete(true); }
    }
}
