using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class JoinSpillTests
{
    [Fact]
    public void CancellingSkewReplayReleasesBothPartitionsAndKeepsOutputAlive()
    {
        var root = Directory.CreateTempSubdirectory("qengine-join-cancellation-");
        try
        {
            string file = Path.Combine(root.FullName, "data.arrows");
            string spill = Directory.CreateDirectory(Path.Combine(root.FullName, "spill")).FullName;
            var schema = new Schema([new Field("k", Int32Type.Default, false)], null);
            using (var stream = File.Create(file))
            using (var writer = new ArrowStreamWriter(stream, schema))
            using (var batch = new RecordBatch(schema,
                [new Int32Array.Builder().AppendRange(Enumerable.Repeat(7, 90)).Build()], 90))
            {
                writer.WriteStart();
                writer.WriteRecordBatch(batch);
                writer.WriteEnd();
            }

            var plan = SqlPlanner.Parse("SELECT * FROM t LEFT JOIN t USING(k)");
            QueryMetrics? metrics = null;
            var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan),
                new Dictionary<string, string> { ["t"] = file },
                new(BatchSize: 3, MaxStateRows: 4, MaxMemoryBytes: 20 * 1024, SpillDirectory: spill),
                complete => metrics = complete);
            using var cts = new CancellationTokenSource();
            using var iterator = query.Read(cts.Token).GetEnumerator();
            Assert.True(iterator.MoveNext());
            using var output = iterator.Current;
            Assert.NotEmpty(Directory.EnumerateFileSystemEntries(spill));
            cts.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
            Assert.NotNull(metrics);
            Assert.True(metrics.SpillRuns >= 2);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            Assert.Empty(Directory.EnumerateFileSystemEntries(spill));
            Assert.Equal(7, ((Int32Array)output.Column(0)).GetValue(0));
        }
        finally { root.Delete(recursive: true); }
    }
}
