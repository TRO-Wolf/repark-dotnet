using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetProjectionReuseTests : IDisposable
{
    private const int Rows = 64;
    private const int GroupRows = 16;
    private static readonly Decimal128Type Amount = new(20, 2);
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-parquet-projections-");
    private readonly List<QueryMetrics> completed = [];
    private string Source => Path.Combine(root.FullName, "lines.parquet");

    [Theory]
    [InlineData(false, 1, 100, 64)]
    [InlineData(true, 3, 100, 64)]
    [InlineData(false, 3, 39, 32)]
    [InlineData(true, 1, 39, 32)]
    [InlineData(false, 1, 5, 0)]
    public void ReusesOnlyWholeGroupsAndKeepsProjectionOrder(bool wideFirst, int workers, int maxRows, int reused)
    {
        Write(Source, 0);
        var options = new EngineOptions(BatchSize: 5, MaxStateRows: maxRows) { ParquetParallelism = workers };
        var plan = Bind(wideFirst, options);
        var baseline = Bind(wideFirst, options with { ReuseParquetPages = false });
        Assert.True(QueryEngine.SchemaMatches(baseline.Schema, plan.Schema));
        Assert.Equal(Expected(wideFirst, 0), Drain(plan.Read(default).GetEnumerator()));
        Assert.Equal(Expected(wideFirst, 0), Drain(baseline.Read(default).GetEnumerator()));
        Assert.Equal(20 - 2 * reused / GroupRows, completed[0].ParquetColumnChunksRead);
        Assert.Equal(20, completed[1].ParquetColumnChunksRead);
        Assert.Equal(reused, completed[0].ParquetPageReuseRows);
        Assert.Equal(wideFirst ? reused / GroupRows : 0, completed[0].ParquetPageReuseGroups);
        Assert.All(completed, metrics => Assert.Equal(0, metrics.CurrentMemoryBytes));
    }

    [Fact]
    public void RefusedMemoryBudgetReadsBothProjections()
    {
        Write(Source, 0);
        var plan = Bind(false, new EngineOptions(BatchSize: 5, MaxMemoryBytes: 1_024));
        Assert.Equal(Expected(false, 0), Drain(plan.Read(default).GetEnumerator()));
        var metrics = Assert.Single(completed);
        Assert.Equal(20, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.ParquetPageReuseRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void MissingColumnsUseTheSameFileAndAlignDifferentBatchBoundaries()
    {
        Write(Source, 0);
        var options = new EngineOptions(BatchSize: 5, MaxStateRows: 39);
        var narrow = ParquetScan.Bind(Source, new HashSet<string> { "k", "q" }, null, options.BatchSize);
        var wide = ParquetScan.Bind(Source, null, null, options.BatchSize);
        var projection = ParquetProjectionReuse.TryCreate(narrow.Schema, wide.Schema)!;
        var plan = new Relation(wide.Schema, Read);
        using var reader = QueryResources.Execute(plan, options, default, completed.Add).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var first = reader.Current;
        Assert.True(reader.MoveNext());
        using var nativeSlice = reader.Current;
        Assert.True(reader.MoveNext());
        using var cachedSlice = reader.Current;
        Assert.Equal((5, 4, 1), (first.Length, nativeSlice.Length, cachedSlice.Length));
        var remaining = Drain(reader);
        // Read both sliced views after normal completion released the decoded
        // prefix, the two input enumerators, and their native parent batches.
        Assert.Equal(Expected(false, 0).Skip(Rows),
            Values(first).Concat(Values(nativeSlice)).Concat(Values(cachedSlice)).Concat(remaining));
        var metrics = Assert.Single(completed);
        Assert.Equal(16, metrics.ParquetColumnChunksRead);
        Assert.Equal(32, metrics.ParquetPageReuseRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            var slot = new ParquetReusePlan.Slot(Source, narrow.Schema, false);
            var entry = Capture(slot, narrow.Schema, options, token);
            var prefix = Assert.IsType<ParquetPagePrefix>(entry.Prefix);
            Assert.Equal(32, prefix.RawRows);

            if (!OperatingSystem.IsWindows())
            {
                string replacement = Path.Combine(root.FullName, "replacement.parquet");
                Write(replacement, 1_000);
                File.Move(replacement, Source, overwrite: true);
            }
            foreach (var part in ParquetScan.ReplayProjection(Source, entry.Handle, wide.Schema, prefix, projection,
                options with { BatchSize = 9, ParquetParallelism = 3 }, false, token))
                foreach (var batch in part.Read(token)) yield return batch;
        }
    }

    [Fact]
    public void MandatoryReservationEvictsIdleProjectionBeforeNextRead()
    {
        Write(Source, 0);
        var options = new EngineOptions(BatchSize: 5, MaxMemoryBytes: 128 * 1024);
        var narrow = ParquetScan.Bind(Source, new HashSet<string> { "k", "q" }, null, options.BatchSize);
        var wide = ParquetScan.Bind(Source, null, null, options.BatchSize);
        var plan = new Relation(wide.Schema, Read);
        Assert.Equal(Expected(false, 0).Skip(Rows), Drain(QueryResources.Execute(plan, options, default, completed.Add).GetEnumerator()));
        var metrics = Assert.Single(completed);
        Assert.Equal(20, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.ParquetPageReuseRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            var reuse = new ParquetReusePlan();
            var slot = reuse.Register(Source, null, narrow.Schema);
            Assert.Same(slot, reuse.Register(Source, null, wide.Schema));
            Assert.NotNull(slot.Projection);
            var entry = Capture(slot, narrow.Schema, options, token);
            Assert.True(entry.Ready);
            Assert.NotNull(entry.Prefix);
            using (var state = QueryResources.Current.MemoryAccount("Required operator state"))
            {
                state.Reserve(options.MaxMemoryBytes);
                Assert.Null(entry.Prefix);
            }
            Assert.Same(entry, QueryResources.Current.ParquetScans.Acquire(slot, token));
            foreach (var part in ParquetScan.PinnedRanges(Source, entry.Handle, wide.Schema, null,
                options, false, -1, token, 0))
                foreach (var batch in part.Read(token)) yield return batch;
        }
    }

    [Fact]
    public void CancellationDuringMergeReleasesCacheAndPreservesReturnedBatch()
    {
        Write(Source, 0);
        var plan = Bind(false, new EngineOptions(BatchSize: 5) { ParquetParallelism = 3 });
        using var cancel = new CancellationTokenSource();
        using var reader = plan.Read(cancel.Token).GetEnumerator();
        int read = 0;
        while (read < Rows)
        {
            Assert.True(reader.MoveNext());
            using var batch = reader.Current;
            read += batch.Length;
        }
        Assert.True(reader.MoveNext());
        using var retained = reader.Current;
        cancel.Cancel();
        Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        var metrics = Assert.Single(completed);
        Assert.Equal(retained.Length, metrics.ParquetPageReuseRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(Price(1, 0), DecimalMath.Read((Decimal128Array)retained.Column(0), 1));
        Assert.Equal(Quantity(1, 0), DecimalMath.Read((Decimal128Array)retained.Column(2), 1));
        Assert.Equal(Expected(false, 0), Drain(plan.Read(default).GetEnumerator()));
    }

    private Relation Bind(bool wideFirst, EngineOptions options)
    {
        object Side(bool wide) => new { op = "project", input = new { op = "parquet", name = "lines" }, columns = new[]
        {
            new { name = "amount", expr = new { col = wide ? "p" : "q" } },
            new { name = "key", expr = new { col = "k" } },
            new { name = "quantity", expr = new { col = "q" } }
        } };
        var plan = JsonSerializer.SerializeToElement(new { op = "union", left = Side(wideFirst), right = Side(!wideFirst) });
        return QueryEngine.Bind(plan, new Dictionary<string, string> { ["lines"] = Source }, options, completed.Add);
    }

    private static ParquetScanCache.Entry Capture(ParquetReusePlan.Slot slot, Schema schema, EngineOptions options,
        CancellationToken token)
    {
        var entry = QueryResources.Current.ParquetScans.Acquire(slot, token)!;
        entry.StartPages(schema, options, 1);
        var prefix = Assert.IsType<ParquetPagePrefix>(entry.Prefix);
        foreach (var part in ParquetScan.PinnedRanges(slot.Path, entry.Handle, schema, null,
            options, false, -1, token, 0, verifyRows: true))
            foreach (var batch in prefix.Capture(part).Read(token)) batch.Dispose();
        entry.Seal(token);
        return entry;
    }

    private static IEnumerable<(Int128? Amount, int? Key, Int128? Quantity)> Expected(bool wideFirst, int start) =>
        Enumerable.Range(0, 2 * Rows).Select(i =>
        {
            int row = i % Rows;
            return ((i < Rows) == wideFirst ? Price(row, start) : Quantity(row, start), Key(row, start), Quantity(row, start));
        });

    private static List<(Int128?, int?, Int128?)> Drain(IEnumerator<RecordBatch> reader)
    {
        using (reader)
        {
            var result = new List<(Int128?, int?, Int128?)>();
            while (reader.MoveNext())
            {
                using var batch = reader.Current;
                result.AddRange(Values(batch));
            }
            return result;
        }
    }

    private static IEnumerable<(Int128?, int?, Int128?)> Values(RecordBatch batch)
    {
        var prices = (Decimal128Array)batch.Column(0);
        var keys = (Int32Array)batch.Column(1);
        var quantities = (Decimal128Array)batch.Column(2);
        for (int row = 0; row < batch.Length; row++)
            yield return (DecimalMath.Read(prices, row), keys.GetValue(row), DecimalMath.Read(quantities, row));
    }

    private static Int128? Price(int row, int start) => row % 5 == 0 ? null : (row + start) * 130L;
    private static int? Key(int row, int start) => row % 7 == 0 ? null : ((row + start) % 11);
    private static Int128? Quantity(int row, int start) => row % 3 == 0 ? null : (row + start) * 70L;

    private static void Write(string path, int start)
    {
        var schema = new Schema([new Field("p", Amount, true), new Field("k", Int32Type.Default, true),
            new Field("q", Amount, true)], null);
        var prices = new Decimal128Array.Builder(Amount);
        var keys = new Int32Array.Builder();
        var quantities = new Decimal128Array.Builder(Amount);
        for (int row = 0; row < Rows; row++)
        {
            if (Price(row, start) is { } price) DecimalMath.Append(prices, price);
            else prices.AppendNull();
            if (Key(row, start) is { } key) keys.Append(key);
            else keys.AppendNull();
            if (Quantity(row, start) is { } quantity) DecimalMath.Append(quantities, quantity);
            else quantities.AppendNull();
        }
        using var writer = new FileWriter(path, schema);
        using var batch = new RecordBatch(schema, [prices.Build(), keys.Build(), quantities.Build()], Rows);
        writer.WriteRecordBatch(batch, GroupRows);
    }

    public void Dispose() => root.Delete(recursive: true);
}
