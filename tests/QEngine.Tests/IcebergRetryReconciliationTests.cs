using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.Data.Sqlite;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergRetryReconciliationTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-retry-");
    private readonly IcebergLocalCatalog catalog;
    private static readonly string[] Identifier = ["lab", "events"];
    private static readonly Schema Arrow = new([
        new Field("id", Int64Type.Default, false), new Field("label", StringType.Default, true)], null);
    private static readonly string SchemaJson = IcebergDataWriter.SchemaJson(Arrow);
    private static readonly (long Id, string? Label)[] Rows = [(1, "one"), (2, null), (1, "three")];

    public IcebergRetryReconciliationTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root.FullName, ["lab"]);
        catalog.CreateNamespace("lab");
    }

    public void Dispose() => root.Delete(true);

    [Theory]
    [InlineData(IcebergWriteMode.Create, false, false)]
    [InlineData(IcebergWriteMode.Create, true, false)]
    [InlineData(IcebergWriteMode.CreateEmpty, false, true)]
    [InlineData(IcebergWriteMode.Append, false, false)]
    [InlineData(IcebergWriteMode.Append, false, true)]
    [InlineData(IcebergWriteMode.Append, true, false)]
    [InlineData(IcebergWriteMode.Overwrite, false, false)]
    [InlineData(IcebergWriteMode.Overwrite, true, false)]
    [InlineData(IcebergWriteMode.OverwritePartitions, true, false)]
    [InlineData(IcebergWriteMode.OverwritePartitions, true, true)]
    public async Task CompletedRetryHashesOnceWithoutStagingOrChangingTheHead(
        IcebergWriteMode mode, bool partitioned, bool empty)
    {
        var create = mode is IcebergWriteMode.Create or IcebergWriteMode.CreateEmpty;
        IcebergWriteReceipt? initial = null;
        if (!create) initial = await Write(Request(IcebergWriteMode.Create, partitioned), Rows);
        var request = Request(mode, partitioned && create) with { ExpectedSnapshotId = initial?.SnapshotId };
        var input = empty ? [] : Rows;
        var stages = 0;
        var digests = 0;
        var reads = 0;
        var first = await Write(request, input, stage: () => stages++, digest: () => digests++, read: () => reads++);
        Assert.False(first.Replayed);
        Assert.Equal(1, stages);
        Assert.Equal(0, digests);
        Assert.Equal(1, reads);

        // A later head must not invalidate an already completed intent with an older expected snapshot.
        await Write(Request(IcebergWriteMode.Append), [(9, "later")]);
        var before = Entries();
        var head = (await catalog.LoadTableAsync(Identifier)).MetadataLocation;
        var replay = await Write(request, input, batchRows: 1,
            stage: () => stages++, digest: () => digests++, read: () => reads++);
        Assert.Equal(first with { Replayed = true }, replay);
        Assert.Equal(1, stages);
        Assert.Equal(1, digests);
        Assert.Equal(2, reads);
        Assert.Equal(head, (await catalog.LoadTableAsync(Identifier)).MetadataLocation);
        Assert.Equal(before, Entries());
    }

    [Fact]
    public async Task ChangedValuesOrderAndIntentAreRejectedWithoutStaging()
    {
        await Write(Request(IcebergWriteMode.Create), Rows);
        var request = Request(IcebergWriteMode.Append);
        await Write(request, Rows);
        var before = Entries();
        var stages = 0;
        await Assert.ThrowsAsync<IcebergConflictException>(() => Write(request, [(1, "changed"), (2, null), (1, "three")],
            stage: () => stages++));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Write(request, Rows.Reverse().ToArray(), stage: () => stages++));
        foreach (var changed in new[]
        {
            request with { Mode = IcebergWriteMode.Overwrite },
            request with { InputSchemaJson = SchemaJson + " " },
            request with { ExpectedTableUuid = Guid.NewGuid().ToString("D") },
            request with { ExpectedSnapshotId = 123 },
            request with { RequireExpectedSnapshot = true },
            request with { ExpectedSchemaId = 0 },
            request with { ExpectedSpecId = 0 }
        })
            await Assert.ThrowsAsync<IcebergConflictException>(() => Write(changed, Rows, stage: () => stages++));
        Assert.Equal(0, stages);
        Assert.Equal(before, Entries());
    }

    [Fact]
    public async Task InitialPartitionAndEpochRemainPartOfReplayIdentity()
    {
        var create = Request(IcebergWriteMode.Create, partitioned: true);
        await Write(create, Rows);
        var stages = 0;
        await Assert.ThrowsAsync<IcebergConflictException>(() => Write(create with
        {
            InitialPartition = [new("add", "different_partition", "id", "bucket[2]")]
        }, Rows, stage: () => stages++));
        var table = await catalog.LoadTableAsync(Identifier);
        var epoch = new IcebergEpoch(Guid.NewGuid(), Guid.NewGuid(), "main", 1, 2, "v1", null,
            new string('a', 64), new string('b', 64));
        var request = Request(IcebergWriteMode.Append) with
        {
            ExpectedTableUuid = table.Metadata.TableUuid, ExpectedSnapshotId = table.Metadata.CurrentSnapshotId,
            RequireExpectedSnapshot = true, Epoch = epoch, ExpectedSchemaId = 0, ExpectedSpecId = table.Metadata.DefaultSpecId
        };
        var first = await Write(request, Rows);
        Assert.Equal(first with { Replayed = true }, await Write(request, Rows, stage: () => stages++));
        Assert.Equal(epoch.ContextSha256, first.ContextSha256);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Write(request with
        {
            Epoch = epoch with { TransformRevision = "v2" }
        }, Rows, stage: () => stages++));
        Assert.Equal(0, stages);
    }

    [Fact]
    public async Task OldReceiptSchemaAndStagingOnlyCallersRemainCompatible()
    {
        var request = Request(IcebergWriteMode.Create);
        var first = await Write(request, Rows, optimized: false);
        // Reproduce the data-only journal schema, before kind/context/counter columns were introduced.
        using (var db = Connection())
        using (var sql = db.CreateCommand())
        {
            sql.CommandText = """
                CREATE TABLE old_commits AS SELECT catalog_name,operation_id,namespace,table_name,fingerprint,
                    table_uuid,snapshot_id,row_count,metadata_location FROM qengine_iceberg_commits;
                DROP TABLE qengine_iceberg_commits;
                ALTER TABLE old_commits RENAME TO qengine_iceberg_commits;
                """;
            sql.ExecuteNonQuery();
        }
        var reopened = IcebergLocalCatalog.OpenWritable(root.FullName, ["lab"]);
        var stages = 0;
        var before = Entries();
        Assert.Equal(first with { Replayed = true }, await Write(request, Rows, target: reopened, stage: () => stages++));
        Assert.Equal(0, stages);
        Assert.Equal(before, Entries());
        Assert.True((await Write(request, Rows, target: reopened, optimized: false, stage: () => stages++)).Replayed);
        Assert.Equal(1, stages);
        Assert.Single(Directory.GetFiles(catalog.Files.Warehouse, "*.parquet", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task SchemaEvolutionKeepsTheExistingTargetSchemaDigestSemantics()
    {
        await Write(Request(IcebergWriteMode.Create), Rows);
        var request = Request(IcebergWriteMode.Append);
        await Write(request, Rows);
        var table = await catalog.LoadTableAsync(Identifier);
        await catalog.EvolveSchemaAsync(new(Identifier, Guid.NewGuid(), table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId, table.Metadata.CurrentSchemaId, [new("add", "extra", Type: "long")]));
        var before = Entries();
        var stages = 0;
        await Assert.ThrowsAsync<IcebergConflictException>(() => Write(request, Rows, stage: () => stages++));
        Assert.Equal(0, stages);
        // The legacy staging path also rejects: the hash includes the current target schema ID/fields.
        await Assert.ThrowsAsync<IcebergConflictException>(() => Write(request, Rows, optimized: false, stage: () => stages++));
        Assert.Equal(1, stages);
        Assert.Equal(before, Entries());
    }

    [Fact]
    public async Task UnsupportedCurrentPartitionRoutesStillFailBeforeReadingInput()
    {
        await Write(Request(IcebergWriteMode.Create), Rows);
        var request = Request(IcebergWriteMode.Append);
        await Write(request, Rows);
        var table = await catalog.LoadTableAsync(Identifier);
        await catalog.EvolvePartitionAsync(new(Identifier, Guid.NewGuid(), table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId, table.Metadata.CurrentSchemaId, table.Metadata.DefaultSpecId,
            [new("add", "invalid-avro-name", "id", "identity")]));
        var before = Entries();
        var stages = 0;
        var reads = 0;
        await Assert.ThrowsAsync<NotSupportedException>(() => Write(request, Rows, stage: () => stages++, read: () => reads++));
        Assert.Equal(0, stages);
        Assert.Equal(0, reads);
        await Assert.ThrowsAsync<NotSupportedException>(() => Write(request, Rows, optimized: false, stage: () => stages++));
        Assert.Equal(1, stages);
        Assert.Equal(before, Entries());
    }

    [Fact]
    public async Task ReceiptVerificationDetectsTableReplacementDuringDigest()
    {
        var request = Request(IcebergWriteMode.Create);
        var first = await Write(request, Rows);
        var replacement = request with { Identifier = ["lab", "replacement"], OperationId = Guid.NewGuid() };
        await Write(replacement, Rows);
        var replacementTable = await catalog.LoadTableAsync(replacement.Identifier);
        var stages = 0;
        var error = await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => Write(request, Rows,
            stage: () => stages++, digest: () =>
            {
                using var db = Connection();
                using var sql = db.CreateCommand();
                sql.CommandText = "UPDATE iceberg_tables SET metadata_location=$location WHERE table_name='events'";
                sql.Parameters.AddWithValue("$location", replacementTable.MetadataLocation);
                sql.ExecuteNonQuery();
            }));
        Assert.Equal(first.OperationId, error.OperationId);
        Assert.Equal(0, stages);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConcurrentSubmissionsStillPublishOnlyOneIntent(bool identical)
    {
        var request = Request(IcebergWriteMode.Create);
        using var staged = new Barrier(2);
        var stages = 0;
        var digests = 0;
        var submissions = Enumerable.Range(0, 2).Select(index => Task.Run(async () =>
        {
            try
            {
                var receipt = await Write(request, identical || index == 0 ? Rows : [(4, "different")],
                    stage: () =>
                    {
                        Interlocked.Increment(ref stages);
                        if (!staged.SignalAndWait(TimeSpan.FromSeconds(20))) throw new TimeoutException("Concurrent stage did not arrive.");
                    }, digest: () => Interlocked.Increment(ref digests));
                return receipt.Replayed ? "replay" : "commit";
            }
            catch (IcebergConflictException) { return "conflict"; }
        })).ToArray();
        var results = await Task.WhenAll(submissions);
        Assert.Single(results, result => result == "commit");
        Assert.Single(results, result => result == (identical ? "replay" : "conflict"));
        Assert.Equal(2, stages);
        Assert.Equal(0, digests);
        Assert.Single((await catalog.LoadTableAsync(Identifier)).Metadata.Snapshots);
        Assert.Single(Directory.GetFiles(catalog.Files.Warehouse, "*.parquet", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task MalformedJournalAndDigestCannotEstablishAReplay()
    {
        var request = Request(IcebergWriteMode.Create);
        await Write(request, Rows);
        var before = Entries();
        using (var db = Connection())
        using (var sql = db.CreateCommand())
        {
            sql.CommandText = "UPDATE qengine_iceberg_commits SET fingerprint='malformed'";
            sql.ExecuteNonQuery();
        }
        var stages = 0;
        await Assert.ThrowsAsync<IcebergConflictException>(() => Write(request, Rows, stage: () => stages++));
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.WriteAsync(request,
            (_, _, _, _) => throw new InvalidOperationException("must not stage"), default,
            (_, _, _) => "invalid"));
        Assert.Equal(0, stages);
        Assert.Equal(before, Entries());
    }

    [Fact]
    public async Task AReceiptRemovedDuringDigestDoesNotFallBackToAnotherWrite()
    {
        var request = Request(IcebergWriteMode.Create);
        await Write(request, Rows);
        var before = Entries();
        var stages = 0;
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(() => Write(request, Rows,
            stage: () => stages++, digest: () =>
            {
                using var db = Connection();
                using var sql = db.CreateCommand();
                sql.CommandText = "DELETE FROM qengine_iceberg_commits";
                sql.ExecuteNonQuery();
            }));
        Assert.Equal(0, stages);
        Assert.Equal(before, Entries());
    }

    [Fact]
    public async Task CancelledOrFailingDigestDoesNotReturnAReceiptOrStage()
    {
        var request = Request(IcebergWriteMode.Create);
        await Write(request, Rows);
        var before = Entries();
        using var cancel = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => catalog.WriteAsync(request,
            (_, _, _, _) => throw new InvalidOperationException("must not stage"), cancel.Token,
            (schema, _, _) =>
            {
                var digest = IcebergDataWriter.ComputeInputDigest(Input(Rows, 2), schema);
                cancel.Cancel();
                return digest;
            }));
        await Assert.ThrowsAsync<IOException>(() => catalog.WriteAsync(request,
            (_, _, _, _) => throw new InvalidOperationException("must not stage"), default,
            (_, _, _) => throw new IOException("synthetic input failure")));
        Assert.Equal(before, Entries());
    }

    [Fact]
    public async Task PhaseMetricsDistinguishFusedStagingCommitAndRetryDigest()
    {
        var phases = new ConcurrentQueue<(string Phase, double Milliseconds)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, active) =>
        {
            if (instrument.Meter.Name == "QEngine.Iceberg.Write" && instrument.Name == "qengine.iceberg.write.phase.duration")
            {
                Assert.Equal("ms", instrument.Unit);
                active.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<double>((_, value, tags, _) =>
        {
            foreach (var tag in tags)
                if (tag.Key == "phase" && tag.Value is string phase) phases.Enqueue((phase, value));
        });
        listener.Start();
        var request = Request(IcebergWriteMode.Create);
        await Write(request, Rows);
        Assert.Contains(phases, entry => entry.Phase == "stage");
        Assert.Contains(phases, entry => entry.Phase == "commit");
        await Write(request, Rows);
        Assert.Contains(phases, entry => entry.Phase == "retry-digest");
        Assert.All(phases, entry => Assert.True(double.IsFinite(entry.Milliseconds) && entry.Milliseconds >= 0));
    }

    private static IcebergWriteRequest Request(IcebergWriteMode mode, bool partitioned = false) =>
        new(Identifier, mode, Guid.NewGuid(), SchemaJson,
            InitialPartition: partitioned ? [new("add", "id_partition", "id", "identity")] : null);

    private Task<IcebergWriteReceipt> Write(IcebergWriteRequest request, (long Id, string? Label)[] rows,
        int batchRows = 2, Action? stage = null, Action? digest = null, Action? read = null,
        bool optimized = true, IcebergLocalCatalog? target = null)
    {
        var relation = Input(rows, batchRows, read);
        IcebergStagedData Stage(IcebergSchema schema, IcebergPartitionSpec spec, string directory, CancellationToken token)
        {
            stage?.Invoke();
            var result = IcebergDataWriter.WriteWithDigest(relation, schema, spec, directory, token);
            return new(result.Files, result.InputSha256);
        }
        return optimized ? (target ?? catalog).WriteAsync(request, Stage, default, (schema, spec, token) =>
        {
            digest?.Invoke();
            return IcebergDataWriter.ComputeInputDigest(relation, schema, spec, token);
        }) : (target ?? catalog).WriteAsync(request, Stage);
    }

    private static Relation Input((long Id, string? Label)[] rows, int batchRows, Action? read = null)
    {
        return new(Arrow, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            read?.Invoke();
            for (var offset = 0; offset < rows.Length; offset += batchRows)
            {
                token.ThrowIfCancellationRequested();
                var group = rows.Skip(offset).Take(batchRows).ToArray();
                yield return new(Arrow, [new Int64Array.Builder().AppendRange(group.Select(row => row.Id)).Build(),
                    new StringArray.Builder().AppendRange(group.Select(row => row.Label)).Build()], group.Length);
            }
        }
    }

    private string[] Entries() => Directory.GetFileSystemEntries(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();

    private SqliteConnection Connection()
    {
        var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            { DataSource = Path.Combine(root.FullName, "catalog.db"), Pooling = false }.ToString());
        connection.Open();
        return connection;
    }
}
