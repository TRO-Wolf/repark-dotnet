using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace RePark;

internal sealed record SnapshotManifest(Schema Schema, string[] Fragments)
{
    internal static SnapshotManifest Open(string path, string? expectedDigest)
    {
        var manifest = new FileInfo(path);
        byte[] contents = File.ReadAllBytes(manifest.FullName);
        if (expectedDigest is not null && Convert.ToHexStringLower(SHA256.HashData(contents)) != expectedDigest)
            throw new InvalidDataException($"Snapshot manifest digest changed after capture '{path}'.");
        using var document = JsonDocument.Parse(contents);
        var root = document.RootElement;
        long version = root.GetProperty("version").GetInt64();
        if (root.GetProperty("format").GetString() is not ("repark.parquet.snapshot" or "qengine.parquet.snapshot") ||
            root.GetProperty("formatVersion").GetInt32() != 1 || version < 1 ||
            root.GetProperty("parent").GetInt64() != version - 1 ||
            manifest.Name != version.ToString("D20", CultureInfo.InvariantCulture) + ".json" ||
            manifest.Directory is not { Name: "versions", Parent: { Name: "_repark" or "_qengine" } metadata })
            throw new InvalidDataException($"Invalid snapshot manifest '{path}'.");

        byte[] bytes = root.GetProperty("schema").GetBytesFromBase64();
        using var reader = new ArrowStreamReader(new ReadOnlyMemory<byte>(bytes));
        var schema = reader.Schema;
        var directory = Path.Combine(metadata.FullName, "fragments");
        var fragments = new List<string>();
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var element in root.GetProperty("fragments").EnumerateArray())
        {
            string? name = element.GetString();
            if (name is null || name.Length != 40 || !name.EndsWith(".parquet", StringComparison.Ordinal) ||
                !Guid.TryParseExact(name.AsSpan(0, 32), "N", out Guid id) || id.ToString("N") != name[..32] ||
                !names.Add(name))
                throw new InvalidDataException($"Invalid fragment in '{path}'.");
            fragments.Add(Path.Combine(directory, name));
        }
        return new SnapshotManifest(schema, fragments.ToArray());
    }
}
