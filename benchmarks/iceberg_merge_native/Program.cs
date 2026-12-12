using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine;
using QEngine.Iceberg;

string pattern = Argument("--pattern", "repeated");
string kind = Argument("--kind", "merge");
int count = int.Parse(Argument("--rows", "32768"));
bool profile = args.Contains("--profile");
bool initiallyMatched = args.Contains("--matched");
string mode = Argument("--mode", "spill");
int insertWindow = int.Parse(Argument("--insert-window", "0"));
if (mode is not ("spill" or "memory") || insertWindow is not (0 or 1 or 256) || (insertWindow != 0 && kind != "probes"))
    throw new ArgumentException("Expected spill/memory and a probe-only insert window of 1 or 256.");
if (pattern is not ("repeated" or "distinct") || kind is not ("merge" or "probes") || count is < 128 or > 1_000_000)
    throw new ArgumentException("Expected repeated/distinct, merge/probes and 128..1000000 rows.");
string root = Directory.CreateTempSubdirectory("qengine-merge-native-").FullName;
var phases = new Dictionary<string, double>();
var operations = new Dictionary<string, long>();
using var listener = new MeterListener();
listener.InstrumentPublished = (instrument, sink) =>
{
    if (profile && instrument.Meter.Name is "QEngine.Iceberg.Write" or "QEngine.Iceberg.Merge")
        sink.EnableMeasurementEvents(instrument);
};
listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
{
    string phase = instrument.Meter.Name + "/" + tags[0].Value;
    phases[phase] = phases.GetValueOrDefault(phase) + value;
});
listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
{
    string operation = tags[0].Value!.ToString()!;
    operations[operation] = operations.GetValueOrDefault(operation) + value;
});
try
{
    var schema = new Schema([new Field("id", Int64Type.Default, true), new Field("k", Int64Type.Default, true),
        new Field("tag", StringType.Default, true), new Field("v", Int64Type.Default, true)], null);
    string scratch = Directory.CreateDirectory(Path.Combine(root, "spill")).FullName;
    var options = new EngineOptions(MaxStateRows: mode == "spill" ? 64 : count + 1, MaxMemoryBytes: 256L << 20, MaxSpillBytes: 256L << 20,
        SpillDirectory: scratch) { ExecutionParallelism = 1, ParquetParallelism = 1 };
    if (kind == "merge")
    {
        var catalog = IcebergLocalCatalog.OpenWritable(Path.Combine(root, "catalog"), ["bench"]);
        catalog.CreateNamespace("bench");
        string[] name = ["bench", "target"];
        var original = Input(schema, i => [(long)i, Key(i), Tag(Key(i)), -1L]);
        var first = await catalog.WriteAsync(new(name, IcebergWriteMode.Create, Guid.NewGuid(), IcebergDataWriter.SchemaJson(schema)),
            (target, spec, directory, token) =>
            {
                var result = IcebergDataWriter.WriteWithDigest(original, target, spec, directory, token);
                return new(result.Files, result.InputSha256);
            });
        var pinned = await catalog.LoadTableAsync(name);
        var incoming = new Schema([new Field("k", Int64Type.Default, true), new Field("tag", StringType.Default, true),
            new Field("delta", Int64Type.Default, true)], null);
        var changes = Input(incoming, i => [(long)i, Tag(i), (long)i + 1]);
        var clause = JsonSerializer.SerializeToElement(SqlPlanner.ParseMergeClause(
            "t.k=s.k AND s.tag=t.tag WHEN MATCHED THEN UPDATE SET v=t.id+s.delta", "t", "s"));
        listener.Start();
        var clock = Stopwatch.StartNew();
        var receipt = await IcebergRowMutation.SqlMergeAsync(catalog,
            new(name, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge", first.TableUuid, first.SnapshotId, true,
                ExpectedSchemaId: pinned.Metadata.CurrentSchemaId, ExpectedSpecId: pinned.Metadata.DefaultSpecId),
            changes, clause, options, 256L << 20);
        double seconds = clock.Elapsed.TotalSeconds;
        listener.Dispose();
        if (receipt.Updated != count || receipt.Rows != count) throw new InvalidDataException("Incorrect receipt.");
        Verify(await catalog.LoadTableAsync(name), false);
        Verify(pinned, true);
        if (Directory.EnumerateFileSystemEntries(scratch).Any()) throw new InvalidDataException("Scratch files remain.");
        Print(seconds, new { rows_verified = true, pin_verified = true, scratch_empty = true });
    }
    else
    {
        double addSeconds = 0, probeSeconds = 0;
        long probes = 0, writes = 0, commits = 0, inserts = 0, pageCounts = 0;
        QueryMetrics? budget = null;
        listener.Start();
        foreach (var batch in QueryResources.Execute(new Relation(schema, _ => Run()), options, default, report => budget = report)) batch.Dispose();
        listener.Dispose();
        if (budget is null || budget.CurrentMemoryBytes != 0 || budget.CurrentSpillBytes != 0 ||
            budget.PeakMemoryBytes > options.MaxMemoryBytes || budget.PeakSpillBytes > options.MaxSpillBytes ||
            Directory.EnumerateFileSystemEntries(scratch).Any()) throw new InvalidDataException("Resource budget or cleanup failed.");
        Print(addSeconds + probeSeconds, new { add_seconds = addSeconds, probe_seconds = probeSeconds, probes, writes, commits, inserts, pageCounts, budget });

        IEnumerable<RecordBatch> Run()
        {
            using var spill = insertWindow == 0 ? new IcebergRowMutation.MergeSpill(options, schema, [1, 2]) :
                new IcebergRowMutation.MergeSpill(options, schema, [1, 2], insertWindow);
            var clock = Stopwatch.StartNew();
            for (int start = 0; start < count; start += 1024)
            {
                spill.BeginInsertWindow();
                try
                {
                    for (int i = start; i < Math.Min(start + 1024, count); i++)
                        spill.Add(new([(long)i, (long)i, Tag(i), (long)i + 1]) { Matched = initiallyMatched });
                }
                finally { spill.EndInsertWindow(); }
            }
            spill.Match([-1L, "seal"], true);
            addSeconds = clock.Elapsed.TotalSeconds;
            clock.Restart();
            for (int start = 0; start < count; start += 1024)
            {
                using var memory = QueryResources.Current.MemoryAccount("benchmark matches");
                spill.BeginProbeWindow(memory);
                try
                {
                    for (int i = start; i < Math.Min(start + 1024, count); i++)
                    {
                        var item = spill.Match([Key(i), Tag(Key(i))], true);
                        if (item is null || (long)item.Values[1]! != Key(i)) throw new InvalidDataException("Incorrect match.");
                        spill.ReserveProbe(memory, 3 * RetainedSize.Row(item.Values));
                    }
                }
                finally { spill.EndProbeWindow(); }
            }
            probeSeconds = clock.Elapsed.TotalSeconds;
            probes = spill.DiskProbes; writes = spill.MatchedWrites; commits = spill.MatchedCommits;
            inserts = spill.Inserts; pageCounts = spill.PageCountQueries;
            int expectedWrites = initiallyMatched ? 0 : pattern == "repeated" ? 4 : count;
            int next = initiallyMatched || pattern == "distinct" ? count : 4;
            foreach (var item in spill.Unmatched(default))
            {
                if ((long)item.Values[0]! != next++ || (long)item.Values[3]! != next)
                    throw new InvalidDataException("Incorrect unmatched row or source replay order.");
            }
            if (writes != expectedWrites || next != count)
                throw new InvalidDataException("Incorrect matched flags or unmatched replay.");
            yield break;
        }
    }

    long Key(int i) => pattern == "distinct" ? i : i % 4;
    static string Tag(long key) => $"key-{key % 7}";
    Relation Input(Schema fields, Func<int, object?[]> row) => new(fields, token => Batches(fields, row, token));
    IEnumerable<RecordBatch> Batches(Schema fields, Func<int, object?[]> row, CancellationToken token)
    {
        for (int start = 0; start < count; start += 1024)
        {
            token.ThrowIfCancellationRequested();
            var values = Enumerable.Range(start, Math.Min(1024, count - start)).Select(row).ToArray();
            yield return BatchViews.Build(fields, values.Length,
                column => ArrowValues.Build(fields.GetFieldByIndex(column).DataType, values.Select(value => value[column])));
        }
    }
    void Verify(IcebergTable table, bool historical)
    {
        var seen = new bool[count];
        int rows = 0;
        foreach (var batch in QueryEngine.BindIceberg(table).Read(default))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                {
                    int id = checked((int)((Int64Array)batch.Column(0)).GetValue(i)!.Value);
                    long expected = historical ? -1L : id + Key(id) + 1;
                    if (id < 0 || id >= count || seen[id] || ((Int64Array)batch.Column(3)).GetValue(i) != expected)
                        throw new InvalidDataException("Incorrect current or pinned row.");
                    seen[id] = true; rows++;
                }
        if (rows != count) throw new InvalidDataException("Missing rows.");
    }
    void Print(double seconds, object verification) => Console.WriteLine(JsonSerializer.Serialize(new
    {
        version = typeof(QueryEngine).Assembly.GetName().Version!.ToString(3), kind, pattern, rows = count,
        mode, insert_window = insertWindow, profile, initially_matched = initiallyMatched, seconds, phases_ms = phases, spill_operations = operations, verification
    }));
}
finally { Directory.Delete(root, true); }

string Argument(string flag, string fallback)
{
    int index = System.Array.IndexOf(args, flag);
    return index < 0 ? fallback : args[index + 1];
}
