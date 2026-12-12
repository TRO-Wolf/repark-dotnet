#:property PublishAot=false
#:property RestorePackagesWithLockFile=false
#:project ../../src/QEngine/QEngine.csproj
// Run with the repository SDK. Each sample owns a disposable SQLite catalog.
// The listener is process-wide, so this probe runs one synthetic writer at a time.
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine;
using QEngine.Iceberg;

const int rows = 262144;
var schema = new Schema.Builder()
    .Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false))
    .Field(f => f.Name("zone").DataType(Int32Type.Default).Nullable(false))
    .Field(f => f.Name("label").DataType(StringType.Default).Nullable(false))
    .Build();

var phases = new Dictionary<string, double>();
using var listener = new MeterListener();
listener.InstrumentPublished = (instrument, subscriber) =>
{
    if (instrument.Meter.Name == "QEngine.Iceberg.Write" && instrument.Name == "qengine.iceberg.write.phase.duration")
        subscriber.EnableMeasurementEvents(instrument);
};
listener.SetMeasurementEventCallback<double>((_, value, tags, _) =>
{
    foreach (var tag in tags)
        if (tag is { Key: "phase", Value: string name }) phases[name] = phases.GetValueOrDefault(name) + value;
});
listener.Start();

for (var sample = 0; sample <= 5; sample++)
{
    var root = Directory.CreateTempSubdirectory("qengine-phases-");
    try
    {
        var catalog = IcebergLocalCatalog.OpenWritable(root.FullName, ["lab"]);
        catalog.CreateNamespace("lab");
        var create = new IcebergWriteRequest(["lab", "events"], IcebergWriteMode.Create,
            Guid.NewGuid(), IcebergDataWriter.SchemaJson(schema),
            InitialPartition: [new("add", "zone", "zone", "identity")]);
        var seed = await catalog.WriteAsync(create, Stage(Input(1, 1)));
        var append = create with { Mode = IcebergWriteMode.Append, OperationId = Guid.NewGuid(),
            InitialPartition = null, ExpectedSnapshotId = seed.SnapshotId, RequireExpectedSnapshot = true };
        long? snapshot = null;
        foreach (var replay in new[] { false, true })
        {
            var input = Input(rows, replay ? 8191 : 32768);
            phases.Clear();
            var start = Stopwatch.GetTimestamp();
            var receipt = await catalog.WriteAsync(append, Stage(input), CancellationToken.None,
                (target, spec, token) => IcebergDataWriter.ComputeInputDigest(input, target, spec, token));
            double elapsed = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            if (receipt.Rows != rows || receipt.Replayed != replay || receipt.SnapshotId is null ||
                (replay && snapshot != receipt.SnapshotId) ||
                !(replay ? phases.Keys.ToHashSet().SetEquals(["retry-digest"]) :
                    phases.ContainsKey("stage") && phases.ContainsKey("commit") && !phases.ContainsKey("retry-digest")))
                throw new InvalidDataException("Unexpected receipt or phase sequence.");
            snapshot = receipt.SnapshotId;
            // Keep every optional breakdown, but count inclusive commit only once:
            // promotion, manifest, directory-sync and publish are nested inside it.
            // data-sync runs between stage and commit, so it is a separate top-level phase.
            double topLevelMilliseconds = replay ? phases["retry-digest"] :
                phases["stage"] + phases["commit"] + phases.GetValueOrDefault("data-sync");
            Console.WriteLine(JsonSerializer.Serialize(new { sample, rows, replay, elapsed, phases, topLevelMilliseconds }));
        }
    }
    finally { root.Delete(true); }
}

Relation Input(int count, int size)
{
    return new(schema, Read);

    IEnumerable<RecordBatch> Read(CancellationToken token)
    {
        for (int start = 0; start < count; start += size)
        {
            token.ThrowIfCancellationRequested();
            int length = Math.Min(size, count - start);
            var ids = new Int64Array.Builder();
            var zones = new Int32Array.Builder();
            var labels = new StringArray.Builder();
            for (int i = start; i < start + length; i++)
            {
                ids.Append(i);
                zones.Append(i % 4);
                labels.Append(i % 2 == 0 ? "north" : "south");
            }
            yield return new RecordBatch(schema, [ids.Build(), zones.Build(), labels.Build()], length);
        }
    }
}

static Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData> Stage(Relation input) =>
    (target, spec, directory, token) =>
    {
        var staged = IcebergDataWriter.WriteWithDigest(input, target, spec, directory, token);
        return new(staged.Files, staged.InputSha256);
    };
