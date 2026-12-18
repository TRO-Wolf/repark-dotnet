using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed class IcebergRefsAndMaintenanceTests
{
    private const string SimpleSchema = """
    {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}
    """;

    private static IcebergStagedData StageFakeParquet(string dataDir, long rows, string tag)
    {
        string path = Path.Combine(dataDir, $"data-{tag}.parquet");
        byte[] content = System.Text.Encoding.UTF8.GetBytes($"PAR1-{tag}-{rows}-PAR1");
        File.WriteAllBytes(path, content);
        var df = new IcebergDataFile
        {
            Content = IcebergFileContent.Data,
            FileFormat = "PARQUET",
            FilePath = new Uri(path).AbsoluteUri,
            Partition = new Dictionary<int, object?>().AsReadOnly(),
            RecordCount = rows,
            FileSizeInBytes = content.Length
        };
        string sha = Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(content));
        return new IcebergStagedData([df], sha);
    }

    [Fact]
    public async Task BranchesTagsWapFastForwardAndRollbackWorkEndToEnd()
    {
        string dir = Directory.CreateTempSubdirectory("iceberg-refs-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");

            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "orders"], IcebergWriteMode.Create, Guid.NewGuid(), SimpleSchema),
                (_, d, _) => StageFakeParquet(d, 10, "s1"));
            var r2 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "orders"], IcebergWriteMode.Append, Guid.NewGuid(), SimpleSchema, r1.TableUuid, r1.SnapshotId),
                (_, d, _) => StageFakeParquet(d, 20, "s2"));

            // Create tag v1 pointing at r1
            var tagOp = Guid.NewGuid();
            var tagReceipt = await catalog.CreateTagAsync(["ns", "orders"], tagOp, "v1", r1.SnapshotId!.Value, r1.TableUuid, maxRefAgeMs: 86_400_000);
            Assert.False(tagReceipt.Replayed);
            var tagReplay = await catalog.CreateTagAsync(["ns", "orders"], tagOp, "v1", r1.SnapshotId!.Value, r1.TableUuid, maxRefAgeMs: 86_400_000);
            Assert.True(tagReplay.Replayed);

            // Create audit branch from r2, write to audit branch (WAP) without advancing main
            await catalog.CreateBranchAsync(["ns", "orders"], Guid.NewGuid(), "audit", r2.SnapshotId!.Value, r1.TableUuid,
                new IcebergRefOptions(MinSnapshotsToKeep: 2));
            var wap = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "orders"], IcebergWriteMode.Append, Guid.NewGuid(), SimpleSchema, r1.TableUuid)
                {
                    Branch = "audit"
                },
                (_, d, _) => StageFakeParquet(d, 30, "wap"));

            var prePublish = await catalog.LoadTableAsync(["ns", "orders"]);
            Assert.Equal(r2.SnapshotId, prePublish.Metadata.CurrentSnapshotId);
            Assert.Equal(wap.SnapshotId, prePublish.Metadata.SelectSnapshot(reference: "audit")!.SnapshotId);
            Assert.Equal(r1.SnapshotId, prePublish.Metadata.SelectSnapshot(reference: "v1")!.SnapshotId);

            // Fast-forward main to audit branch
            await catalog.FastForwardBranchAsync(["ns", "orders"], Guid.NewGuid(), "main", "audit", r1.TableUuid);
            var published = await catalog.LoadTableAsync(["ns", "orders"]);
            Assert.Equal(wap.SnapshotId, published.Metadata.CurrentSnapshotId);

            // Rollback main to r1 (ancestor)
            await catalog.RollbackToSnapshotAsync(["ns", "orders"], Guid.NewGuid(), r1.SnapshotId!.Value, expectedTableUuid: r1.TableUuid);
            var rolledBack = await catalog.LoadTableAsync(["ns", "orders"]);
            Assert.Equal(r1.SnapshotId, rolledBack.Metadata.CurrentSnapshotId);

            // Fast-forward from diverged branch must fail
            await catalog.CreateBranchAsync(["ns", "orders"], Guid.NewGuid(), "diverged", r1.SnapshotId!.Value, r1.TableUuid);
            await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "orders"], IcebergWriteMode.Append, Guid.NewGuid(), SimpleSchema, r1.TableUuid)
                {
                    Branch = "diverged"
                },
                (_, d, _) => StageFakeParquet(d, 5, "div"));
            await Assert.ThrowsAsync<IcebergConflictException>(() =>
                catalog.FastForwardBranchAsync(["ns", "orders"], Guid.NewGuid(), "audit", "diverged", r1.TableUuid));

            // Drop tag and branch; dropping main must fail
            await catalog.DropTagAsync(["ns", "orders"], Guid.NewGuid(), "v1", expectedTableUuid: r1.TableUuid);
            await catalog.DropBranchAsync(["ns", "orders"], Guid.NewGuid(), "diverged", expectedTableUuid: r1.TableUuid);
            await Assert.ThrowsAsync<ArgumentException>(() =>
                catalog.DropBranchAsync(["ns", "orders"], Guid.NewGuid(), "main", expectedTableUuid: r1.TableUuid));

            var finalTable = await catalog.LoadTableAsync(["ns", "orders"]);
            var refs = IcebergMetadataTables.Refs(finalTable.Metadata);
            Assert.Contains(refs, r => r.Name == "main" && r.SnapshotId == r1.SnapshotId);
            Assert.Contains(refs, r => r.Name == "audit" && r.SnapshotId == wap.SnapshotId);
            Assert.DoesNotContain(refs, r => r.Name == "v1" || r.Name == "diverged");

            var snapshots = IcebergMetadataTables.Snapshots(finalTable.Metadata);
            Assert.Equal(4, snapshots.Count);
            var history = IcebergMetadataTables.History(finalTable.Metadata);
            Assert.True(history.Count >= 4);
            var manifests = await IcebergMetadataTables.ManifestsAsync(finalTable);
            Assert.Single(manifests);
            var entries = await IcebergMetadataTables.EntriesAsync(finalTable);
            Assert.Single(entries);
            var files = await IcebergMetadataTables.FilesAsync(finalTable);
            Assert.Single(files);
            var partitions = await IcebergMetadataTables.PartitionsAsync(finalTable);
            Assert.Single(partitions);
            Assert.Equal(10, partitions[0].RecordCount);
            var metaLog = await IcebergMetadataTables.MetadataLogEntriesAsync(finalTable);
            Assert.True(metaLog.Count >= 5);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task MaintenanceDryRunHonorsPinsRefsAndNeverDeletesFiles()
    {
        string dir = Directory.CreateTempSubdirectory("iceberg-maint-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(dir, ["ns"]);
            catalog.CreateNamespace("ns");

            var r1 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "metrics"], IcebergWriteMode.Create, Guid.NewGuid(), SimpleSchema),
                (_, d, _) => StageFakeParquet(d, 10, "s1"));
            var r2 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "metrics"], IcebergWriteMode.Overwrite, Guid.NewGuid(), SimpleSchema, r1.TableUuid, r1.SnapshotId),
                (_, d, _) => StageFakeParquet(d, 20, "s2"));
            var r3 = await catalog.WriteAsync(
                new IcebergWriteRequest(["ns", "metrics"], IcebergWriteMode.Overwrite, Guid.NewGuid(), SimpleSchema, r1.TableUuid, r2.SnapshotId),
                (_, d, _) => StageFakeParquet(d, 30, "s3"));

            var table = await catalog.LoadTableAsync(["ns", "metrics"]);
            long futureCutoff = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 60_000;

            // Without reader pin: r1 and r2 are expirable when retainLast=1.
            var plan1 = await catalog.PlanSnapshotExpirationAsync(["ns", "metrics"],
                new IcebergExpirationDryRunOptions(futureCutoff, RetainLast: 1));
            Assert.Equal([r3.SnapshotId!.Value], plan1.RetainedSnapshotIds);
            Assert.Equal(2, plan1.ExpirableSnapshotIds.Count);
            Assert.Equal(2, plan1.CandidateReclaimableDataFiles);
            Assert.False(plan1.BlockedByActivity);

            // Register a durable reader pin on r1: r1 must now be protected!
            var readerId = Guid.NewGuid();
            await catalog.RegisterReaderAsync(["ns", "metrics"],
                new IcebergReaderRegistration(readerId, r1.SnapshotId!.Value, table.MetadataSha256));
            var plan2 = await catalog.PlanSnapshotExpirationAsync(["ns", "metrics"],
                new IcebergExpirationDryRunOptions(futureCutoff, RetainLast: 1));
            Assert.Contains(r1.SnapshotId!.Value, plan2.RetainedSnapshotIds);
            Assert.Equal([r2.SnapshotId!.Value], plan2.ExpirableSnapshotIds);
            Assert.Equal(1, plan2.CandidateReclaimableDataFiles);

            // Drop an unreferenced stale file in data/ and a fresh unreferenced file; dry-run only reports the stale one and deletes nothing!
            string tableRoot = new Uri(table.Metadata.Location).LocalPath;
            string staleOrphan = Path.Combine(tableRoot, "data", "stale-orphan.parquet");
            string freshOrphan = Path.Combine(tableRoot, "data", "fresh-orphan.parquet");
            await File.WriteAllBytesAsync(staleOrphan, [1, 2, 3, 4]);
            await File.WriteAllBytesAsync(freshOrphan, [5, 6, 7, 8]);
            File.SetLastWriteTimeUtc(staleOrphan, DateTime.UtcNow.AddDays(-5));

            long orphanCutoff = DateTimeOffset.UtcNow.AddDays(-1).ToUnixTimeMilliseconds();
            var orphanPlan = await catalog.PlanOrphanFilesAsync(["ns", "metrics"], new IcebergOrphanDryRunOptions(orphanCutoff));
            Assert.Single(orphanPlan.CandidateOrphans);
            Assert.Equal(new Uri(staleOrphan).AbsoluteUri, orphanPlan.CandidateOrphans[0].FilePath);
            Assert.Equal(4, orphanPlan.CandidateOrphanBytes);
            Assert.True(File.Exists(staleOrphan));
            Assert.True(File.Exists(freshOrphan));
        }
        finally { Directory.Delete(dir, recursive: true); }
    }
}
