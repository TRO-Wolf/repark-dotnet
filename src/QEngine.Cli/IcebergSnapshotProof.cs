using System.Security.Cryptography;
using System.Text.Json;
using QEngine.Iceberg;

namespace QEngine.Cli;

/// <summary>Hash the exact bytes parsed for a bounded, path-free snapshot audit.</summary>
internal static class IcebergSnapshotProof
{
    internal static async Task<string> ReadAsync(IcebergTable table, long snapshotId, CancellationToken token)
    {
        var snapshot = table.Metadata.SelectSnapshot(snapshotId) ?? throw new InvalidDataException("Missing snapshot.");
        await using var source = await table.Files.OpenReadAsync(snapshot.ManifestList, token);
        using var bytes = new MemoryStream();
        var block = new byte[65536];
        while (true)
        {
            int n = await source.ReadAsync(block, token);
            if (n == 0) break;
            if (bytes.Length + n > 16 << 20) throw new InvalidDataException("Manifest list exceeds the audit budget.");
            bytes.Write(block, 0, n);
        }
        bytes.Position = 0;
        int data = 0, deletes = 0;
        long added = 0, existing = 0, deleted = 0;
        await foreach (var manifest in new IcebergManifestReader().ReadManifestListAsync(bytes, token))
        {
            if (manifest.Content == IcebergManifestContent.Data) data++;
            else deletes++;
            added += manifest.AddedFilesCount ?? throw new InvalidDataException("Manifest lacks added file counts.");
            existing += manifest.ExistingFilesCount ?? throw new InvalidDataException("Manifest lacks existing file counts.");
            deleted += manifest.DeletedFilesCount ?? throw new InvalidDataException("Manifest lacks deleted file counts.");
        }
        return JsonSerializer.Serialize(new
        {
            table_uuid = table.Metadata.TableUuid, format_version = table.Metadata.FormatVersion,
            metadata_sha256 = table.MetadataSha256, snapshot_id = snapshot.SnapshotId,
            manifest_list_sha256 = Convert.ToHexStringLower(SHA256.HashData(bytes.GetBuffer().AsSpan(0, (int)bytes.Length))),
            manifest_counts = new { DATA = data, DELETES = deletes },
            manifest_added_files = added, manifest_existing_files = existing, manifest_deleted_files = deleted,
            snapshot_timestamp = DateTimeOffset.FromUnixTimeMilliseconds(snapshot.TimestampMs).ToString("O")
        });
    }
}
