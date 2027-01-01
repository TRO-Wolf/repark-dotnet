using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Xunit.Abstractions;

namespace RePark.Tests;

public sealed partial class ArrowJoinSpillTests(ITestOutputHelper output) : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-arrow-join-spill-");
    private string Spill => Path.Combine(root.FullName, "spill");
    private static readonly TimestampType Time = new(TimeUnit.Nanosecond, "UTC");
    private static readonly Decimal128Type Amount = new(38, 7);
    private EngineOptions Options => new(BatchSize: 13, MaxStateRows: 8, MaxMemoryBytes: 128 * 1024,
        SpillDirectory: Spill) { JoinStrategy = JoinStrategy.BuildRight, ReorderJoins = false };

    private void Write(string name, Schema schema, params IArrowArray[] arrays)
    {
        using var file = File.Create(Path.Combine(root.FullName, name + ".arrows"));
        using var writer = new ArrowStreamWriter(file, schema);
        using var batch = new RecordBatch(schema, arrays, arrays[0].Length);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private void WriteValues(string side, long?[] keys)
    {
        var key = new Int64Array.Builder();
        var text = new StringArray.Builder();
        var nanos = new Int64Array.Builder();
        var amounts = new Decimal128Array.Builder(Amount);
        var values = new DoubleArray.Builder();
        var flags = new BooleanArray.Builder();
        for (int i = 0; i < keys.Length; i++)
        {
            if (keys[i] is { } k) key.Append(k); else key.AppendNull();
            if (i % 5 == 0)
            {
                text.AppendNull(); nanos.AppendNull(); amounts.AppendNull(); values.AppendNull(); flags.AppendNull();
                continue;
            }
            text.Append(i % 3 == 0 ? "" : $"界𝄞{side}{i}");
            nanos.Append(i * 987_654_321L - 500_000_000_123L);
            byte[] coefficient = new byte[16];
            BinaryPrimitives.WriteInt128LittleEndian(coefficient, (Int128.One << 100) + i);
            amounts.Append(coefficient);
            values.Append(i % 3 == 0 ? -0d : BitConverter.Int64BitsToDouble(0x7ff8_0000_0000_0000L + i));
            flags.Append(i % 2 == 0);
        }
        using var rawTime = nanos.Build();
        var schema = new Schema([
            new Field(side + "_id", Int32Type.Default, false), new Field("k", Int64Type.Default, true),
            new Field(side + "_text", StringType.Default, true, new Dictionary<string, string> { ["tag"] = side }),
            new Field(side + "_time", Time, true), new Field(side + "_amount", Amount, true),
            new Field(side + "_value", DoubleType.Default, true), new Field(side + "_flag", BooleanType.Default, true)
        ], null);
        Write(side, schema, new Int32Array.Builder().AppendRange(Enumerable.Range(0, keys.Length)).Build(),
            key.Build(), text.Build(), new TimestampArray(Time, rawTime.ValueBuffer, rawTime.NullBitmapBuffer,
                rawTime.Length, rawTime.NullCount, 0), amounts.Build(), values.Build(), flags.Build());
    }

    private Relation Bind(string mode, EngineOptions options, Action<QueryMetrics> complete, string[]? keys = null)
    {
        var plan = new
        {
            op = "join", how = mode, keys = keys ?? ["k"],
            left = new { op = "scan", name = "left" }, right = new { op = "scan", name = "right" }
        };
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string>
        {
            ["left"] = Path.Combine(root.FullName, "left.arrows"),
            ["right"] = Path.Combine(root.FullName, "right.arrows")
        }, options, complete);
    }

    private static List<string> Snapshot(Relation relation)
    {
        // Keep all outputs until execution has disposed its readers and files.
        var batches = relation.Read(default).ToList();
        try
        {
            return batches.SelectMany(batch => Enumerable.Range(0, batch.Length).Select(row =>
                string.Join("|", batch.Arrays.Select(array => Value(array, row))))).ToList();
        }
        finally { foreach (var batch in batches) batch.Dispose(); }

        static string Value(IArrowArray array, int row) => array.IsNull(row) ? "null" : array switch
        {
            Int32Array a => a.GetValue(row)!.Value.ToString(),
            Int64Array a => a.GetValue(row)!.Value.ToString(),
            TimestampArray a => a.GetValue(row)!.Value.ToString(),
            Decimal128Array a => Convert.ToHexString(a.GetBytes(row)),
            DoubleArray a => BitConverter.DoubleToInt64Bits(a.GetValue(row)!.Value).ToString("X16"),
            BooleanArray a => a.GetValue(row)!.Value.ToString(),
            StringArray a => a.GetString(row)!,
            _ => throw new InvalidOperationException(array.GetType().Name)
        };
    }

    private void AssertClean(QueryMetrics? metrics, EngineOptions options)
    {
        Assert.NotNull(metrics);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    [Fact]
    public void ReusableChargeRequiresUniformPayloadsInTheSlice()
    {
        using var ids = new Int32Array.Builder().AppendNull().Append(-1).Append(int.MinValue).Build();
        var schema = new Schema([new Field("k", Int32Type.Default, true)], null);
        using var fixedRows = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(ids, 1, 2)], 2);
        long? bytes = RetainedSize.FixedRowBytes(fixedRows);
        Assert.Equal(RetainedSize.Row(fixedRows, 0), bytes);
        Assert.Equal(RetainedSize.Row(fixedRows, 1), bytes);
        using var nullable = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(ids, 0, 2)], 2);
        Assert.Null(RetainedSize.FixedRowBytes(nullable));
        using var text = new RecordBatch(new Schema([new Field("s", StringType.Default, false)], null),
            [new StringArray.Builder().Append("x").Append("mixed length").Build()], 2);
        Assert.Null(RetainedSize.FixedRowBytes(text));
    }

    [Theory]
    [InlineData("inner", false)]
    [InlineData("left", false)]
    [InlineData("left_semi", false)]
    [InlineData("left_anti", false)]
    [InlineData("inner", true)]
    [InlineData("left", true)]
    [InlineData("left_semi", true)]
    [InlineData("left_anti", true)]
    public void DiskIndexAndSkewReplayMatchScalarOrderAndExactLogicalValues(string mode, bool skew)
    {
        long?[] left = skew
            ? [.. Enumerable.Repeat<long?>(7, 20), null, -1, 7, null, 15, 23, 7]
            : [0, null, 7, 9, 0, 3, 15, 23, null, 101, 7, 16, 1, 2];
        WriteValues("left", left);
        // An existence join can retain a single repeated key indefinitely.
        // Force overflow before the hot key so the disk path still sees all 24 copies.
        long?[] right = skew
            ? [.. Enumerable.Range(1000, Options.MaxStateRows + 1).Select(i => (long?)i), .. Enumerable.Repeat<long?>(7, 24)]
            : Enumerable.Range(0, 40).Select(i => (long?)(i % 16)).ToArray();
        WriteValues("right", right);
        QueryMetrics? scalar = null, arrow = null;
        var options = Options;
        var expected = Snapshot(Bind(mode, options with { ArrowJoinSpill = false }, m => scalar = m));
        var relation = Bind(mode, options, m => arrow = m);
        var actual = Snapshot(relation);
        Assert.Equal(expected, actual);
        Assert.NotEmpty(actual);
        Assert.Equal("left", relation.Schema[relation.Schema.GetFieldIndex("left_text")].Metadata["tag"]);
        var time = Assert.IsType<TimestampType>(relation.Schema[relation.Schema.GetFieldIndex("left_time")].DataType);
        Assert.Equal(Time.Unit, time.Unit);
        Assert.Equal(Time.Timezone, time.Timezone);
        var amount = Assert.IsType<Decimal128Type>(relation.Schema[relation.Schema.GetFieldIndex("left_amount")].DataType);
        Assert.Equal(Amount.Precision, amount.Precision);
        Assert.Equal(Amount.Scale, amount.Scale);
        Assert.True(arrow!.SpillRuns >= 2);
        Assert.True(arrow.ArrowJoinPartitionRows >= left.Length - 2);
        Assert.Equal(arrow.ArrowJoinPartitionRows, arrow.IntegerJoinPartitionRows);
        Assert.True(arrow.ArrowJoinProbeRows > 0);
        Assert.Equal(0, scalar!.ArrowJoinPartitionRows);
        Assert.Equal(0, scalar.IntegerJoinPartitionRows);
        Assert.Equal(0, scalar.ArrowJoinProbeRows);
        AssertClean(arrow, options);
        AssertClean(scalar, options);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void EarlyTerminationKeepsOutputIndependentOfChargedDiskFrames(bool skew, bool cancel)
    {
        WriteValues("left", Enumerable.Repeat<long?>(7, 24).ToArray());
        WriteValues("right", skew ? Enumerable.Repeat<long?>(7, 24).ToArray()
            : Enumerable.Range(0, 40).Select(i => (long?)i).ToArray());
        QueryMetrics? metrics = null;
        using var cts = new CancellationTokenSource();
        using var iterator = Bind("left", Options, m => metrics = m).Read(cts.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        int id = output.Schema.GetFieldIndex("left_id");
        int text = output.Schema.GetFieldIndex("right_text");
        int? expectedId = ((Int32Array)output.Column(id)).GetValue(0);
        var expectedText = Enumerable.Range(0, output.Length)
            .Select(row => ((StringArray)output.Column(text)).GetString(row)).ToArray();
        Assert.Contains(expectedText, value => value is not null);
        if (cancel)
        {
            cts.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        else iterator.Dispose();
        AssertClean(metrics, Options);
        Assert.True(metrics!.ArrowJoinProbeRows > 0);
        Assert.Equal(expectedId, ((Int32Array)output.Column(id)).GetValue(0));
        Assert.Equal(expectedText, Enumerable.Range(0, output.Length)
            .Select(row => ((StringArray)output.Column(text)).GetString(row)));
    }

    private void WriteReplayInputs(bool timestamps, int probeFrames = 37)
    {
        const int buildRows = 8192;
        var build = Enumerable.Range(0, buildRows).Select(i => i % 1024).ToArray();
        var schema = new Schema([new Field("k", Int32Type.Default, false),
            new Field("value", timestamps ? Time : DoubleType.Default, true)], null);
        var nanos = new Int64Array.Builder();
        var values = new DoubleArray.Builder();
        for (int i = 0; i < buildRows; i++)
        {
            if (i % 11 == 0) { nanos.AppendNull(); values.AppendNull(); }
            else
            {
                nanos.Append(i * 999_999_999L - 6_000_000_000_013L);
                values.Append(i % 2 == 0 ? -0d : BitConverter.Int64BitsToDouble(0x7ff8_0000_0000_0000L + i));
            }
        }
        using var raw = nanos.Build();
        Write("right", schema, new Int32Array.Builder().AppendRange(build).Build(),
            timestamps ? new TimestampArray(Time, raw.ValueBuffer, raw.NullBitmapBuffer, raw.Length, raw.NullCount, 0)
                : values.Build());

        var left = new Schema([new Field("k", Int32Type.Default, false),
            new Field("tag", StringType.Default, true)], null);
        using var file = File.Create(Path.Combine(root.FullName, "left.arrows"));
        using var writer = new ArrowStreamWriter(file, left);
        writer.WriteStart();
        for (int frame = 0; frame < probeFrames; frame++)
        {
            var rows = Enumerable.Range(31 * frame, 31).ToArray();
            using var batch = new RecordBatch(left, [
                new Int32Array.Builder().AppendRange(rows.Select(i => i % 1031)).Build(),
                new StringArray.Builder().AppendRange(rows.Select(i => i % 7 == 0 ? null! : $"測試{i}")).Build()
            ], rows.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    [Theory]
    [InlineData("complete")]
    [InlineData("miss")]
    [InlineData("duplicate")]
    [InlineData("null")]
    [InlineData("text")]
    public void IndexedBlocksOwnCompleteFramesAndFallBackOnLateChanges(string tail)
    {
        const int size = 8192;
        var key = new Field("k", Int32Type.Default, false);
        var build = Enumerable.Range(0, size).ToArray();
        if (tail == "duplicate") build[^1] = 7;
        var values = new Int64Array.Builder();
        foreach (int i in Enumerable.Range(0, size))
            if (tail == "null" && i == size - 1) values.AppendNull();
            else values.Append(long.MinValue + i);
        Write("right", new Schema([key, new Field("v", Int64Type.Default, true)], null),
            new Int32Array.Builder().AppendRange(build).Build(), values.Build());

        var probe = Enumerable.Range(0, 1536).ToArray();
        probe[^1] = tail == "miss" ? size + 7 : size - 1;
        // Exercise an empty string, a null and exactly 32 UTF-8 bytes
        // alongside a fixed-width column with distinct bit patterns.
        string? Tag(int i) => i % 17 == 0 ? null : tail != "text" ? $"行{i}"
            : i % 2 == 0 ? "" : "𝄞𝄞𝄞𝄞𝄞𝄞𝄞𝄞";
        Write("left", new Schema([key, new Field("tag", StringType.Default, true),
                new Field("bits", DoubleType.Default, false)], null),
            new Int32Array.Builder().AppendRange(probe).Build(),
            new StringArray.Builder().AppendRange(probe.Select(Tag)).Build(),
            new DoubleArray.Builder().AppendRange(probe.Select(i => BitConverter.Int64BitsToDouble(long.MinValue + i))).Build());

        // Eight partitions give each full input page 64 probes per block.
        var options = ReplayOptions with { BatchSize = 512 };
        QueryMetrics? indexed = null, scalar = null;
        var expected = Snapshot(Bind("inner", options with { ArrowJoinSpill = false }, m => scalar = m));
        var actual = Snapshot(Bind("inner", options, m => indexed = m));
        Assert.Equal(expected, actual);
        Assert.Equal(size, indexed!.IndexedJoinBuildRows);
        Assert.Equal(probe.Length, indexed.BatchJoinProbeRows);
        AssertClean(indexed, options);
        AssertClean(scalar, options);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(255)]
    [InlineData(256)]
    [InlineData(511)]
    [InlineData(768)]
    public void IndexedReplayAppendsConsecutiveBlocksAndPreservesGaps(int miss)
    {
        const int size = 8192, length = 831;
        var key = new Field("k", Int32Type.Default, false);
        Write("right", new Schema([key, new Field("v", Int64Type.Default, false)], null),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, size)).Build(),
            new Int64Array.Builder().AppendRange(Enumerable.Range(0, size).Select(i => long.MaxValue - i)).Build());

        // Keep every probe in one partition. Three full blocks and a tail
        // share a frame, including the first complete block after a gap.
        var rows = Enumerable.Range(0, length).ToArray();
        Write("left", new Schema([key, new Field("position", Int32Type.Default, false)], null),
            new Int32Array.Builder().AppendRange(rows.Select(i => i == miss ? size : 8 * i)).Build(),
            new Int32Array.Builder().AppendRange(rows).Build());

        QueryMetrics? metrics = null;
        var actual = Snapshot(Bind("inner", ReplayOptions, m => metrics = m));
        Assert.Equal(rows.Where(i => i != miss).Select(i => $"{8 * i}|{i}|{long.MaxValue - 8 * i}"), actual);
        Assert.Equal(size / 8, metrics!.IndexedJoinBuildRows);
        Assert.Equal(length, metrics.BatchJoinProbeRows);
        AssertClean(metrics, ReplayOptions);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void IntegerStagingKeepsValidityWhenLaterBatchesContainNoNulls(bool wide)
    {
        const int length = 8192, block = 1024;
        var key = new Field("k", wide ? Int64Type.Default : Int32Type.Default, false);
        var schema = new Schema([key, new Field("v", Int64Type.Default, true)], null);
        IArrowArray Keys(int start, int count) => wide
            ? new Int64Array.Builder().AppendRange(Enumerable.Range(start, count).Select(i => (long)i)).Build()
            : new Int32Array.Builder().AppendRange(Enumerable.Range(start, count)).Build();

        // Each page adds 128 values per partition. A null starts a validity
        // bitmap before the following null-free pages take the typed path.
        using (var stream = File.Create(Path.Combine(root.FullName, "right.arrows")))
        using (var writer = new ArrowStreamWriter(stream, schema))
        {
            writer.WriteStart();
            for (int start = 0; start < length; start += block)
            {
                var payload = new Int64Array.Builder();
                for (int i = start; i < start + block; i++)
                    if (i == 5 * block + 7) payload.AppendNull();
                    else payload.Append(long.MinValue + i);
                using var batch = new RecordBatch(schema, [Keys(start, block), payload.Build()], block);
                writer.WriteRecordBatch(batch);
            }
            writer.WriteEnd();
        }
        Write("left", new Schema([key], null), Keys(0, length));
        QueryMetrics? actual = null, reference = null;
        var expected = Snapshot(Bind("inner", ReplayOptions with { ArrowJoinSpill = false }, m => reference = m));
        var result = Snapshot(Bind("inner", ReplayOptions, m => actual = m));
        Assert.Equal(expected, result);
        Assert.Equal(length, result.Count);
        Assert.Single(result, row => row.EndsWith("|null", StringComparison.Ordinal));
        Assert.Equal(length, actual!.IndexedJoinBuildRows);
        Assert.Equal(actual.ArrowJoinPartitionRows, actual.IntegerJoinPartitionRows);
        AssertClean(actual, ReplayOptions);
        AssertClean(reference, ReplayOptions);
    }

    private EngineOptions ReplayOptions => Options with
    {
        BatchSize = 1024, MaxStateRows = 4096, MaxMemoryBytes = 32 << 20, RuntimeJoinFilters = false
    };

    [Theory]
    [InlineData(true, 1, 1)]
    [InlineData(false, 1, 1)]
    [InlineData(false, 4, 1)]
    [InlineData(true, 1, 4)]
    [InlineData(true, 4, 4)]
    public void IndexedReplayKeepsExactPayloadBitsAndBuildOrder(bool timestamps, int execution, int parquet)
    {
        WriteReplayInputs(timestamps);
        QueryMetrics? scalar = null, indexed = null;
        var options = ReplayOptions with { ExecutionParallelism = execution, ParquetParallelism = parquet };
        var expected = Snapshot(Bind("inner", options with { ArrowJoinSpill = false }, m => scalar = m));
        var actual = Snapshot(Bind("inner", options, m => indexed = m));
        Assert.NotEmpty(actual);
        Assert.Equal(expected, actual);
        Assert.Equal(8192, indexed!.IndexedJoinBuildRows);
        Assert.Equal(execution == 1 && parquet == 1 ? 7 * 1024 : 0, indexed.ReusedJoinIndexRows);
        Assert.True(indexed.PackedJoinProbeRows > 0 && indexed.JoinProbeBatchesSaved > 0);
        Assert.Equal(0, scalar!.PackedJoinProbeRows);
        Assert.Equal(0, scalar.IndexedJoinBuildRows);
        AssertClean(indexed, options);
        AssertClean(scalar, options);
    }

    [Fact]
    public void IndexedReplayRebuildsLinksAfterUniquePartitionsAndLateDuplicates()
    {
        // Each low three-bit partition has 1,024 rows. Alternate a late
        // duplicate chain with entirely unique keys on the same buffers.
        const int rows = 8192;
        var key = new Field("k", Int32Type.Default, false);
        var build = new Int32Array.Builder();
        var values = new Int64Array.Builder();
        for (int i = 0; i < rows; i++)
        {
            int part = i % 8;
            bool duplicate = part % 2 == 0 && i / 8 >= 1022;
            build.Append(duplicate ? part : i);
            if (duplicate && i / 8 == 1022) values.AppendNull();
            else values.Append(i);
        }
        Write("right", new Schema([key, new Field("value", Int64Type.Default, true)], null),
            build.Build(), values.Build());
        Write("left", new Schema([key], null), new Int32Array.Builder().AppendRange(Enumerable.Range(0, rows)).Build());
        var options = ReplayOptions with { BatchSize = 256, ExecutionParallelism = 1, ParquetParallelism = 1 };
        QueryMetrics? reference = null, indexed = null;
        var expected = Snapshot(Bind("inner", options with { BatchJoinProbe = false }, m => reference = m));
        var actual = Snapshot(Bind("inner", options, m => indexed = m));
        Assert.Equal(rows, actual.Count);
        Assert.Equal(expected, actual);
        Assert.Equal(rows, indexed!.IndexedJoinBuildRows);
        Assert.Equal(rows / 2, indexed.StridedJoinBuildRows);
        Assert.Equal(7 * 1024, indexed.ReusedJoinIndexRows);
        AssertClean(indexed, options);
        AssertClean(reference, options);
    }

    [Fact]
    public void ReusedBuffersRespectCapacityAndReleaseBeforeFallback()
    {
        // The second partition fits the first allocation by one row. The
        // third requires a smaller buffer. Oversized and tiny partitions
        // must both release the old index before ordinary replay.
        int[] sizes = [1024, 820, 819, 1025, 512, 512, 511, 512];
        var key = new Field("k", Int32Type.Default, false);
        var keys = new Int32Array.Builder();
        var payload = new DoubleArray.Builder();
        for (int part = 0; part < sizes.Length; part++)
        {
            for (int row = 0; row < sizes[part]; row++)
            {
                keys.Append(part);
                if ((row + part) % 3 == 0) payload.AppendNull();
                else payload.Append(10_000 * part + row);
            }
        }
        Write("right", new Schema([key, new Field("value", DoubleType.Default, true)], null),
            keys.Build(), payload.Build());
        Write("left", new Schema([key], null), new Int32Array.Builder().AppendRange(Enumerable.Range(0, 8)).Build());
        var options = ReplayOptions with { MaxStateRows = 1024 };
        QueryMetrics? reference = null, indexed = null;
        var expected = Snapshot(Bind("inner", options with { BatchJoinProbe = false }, m => reference = m));
        var actual = Snapshot(Bind("inner", options, m => indexed = m));
        Assert.Equal(sizes.Sum(), actual.Count);
        Assert.Equal(expected, actual);
        Assert.Equal(0, reference!.ReusedJoinIndexRows);
        Assert.Equal(sizes.Sum() - 1025 - 511, indexed!.IndexedJoinBuildRows);
        Assert.Equal(820 + 512, indexed.ReusedJoinIndexRows);
        Assert.Equal(reference.SpillBytesWritten, indexed.SpillBytesWritten);
        AssertClean(indexed, options);
        AssertClean(reference, options);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void StoppingIndexedReplayReleasesBothRunsWithoutInvalidatingOutput(bool cancel, bool afterReuse)
    {
        WriteReplayInputs(timestamps: true);
        QueryMetrics? metrics = null;
        using var cts = new CancellationTokenSource();
        using var reader = Bind("inner", ReplayOptions, m => metrics = m).Read(cts.Token).GetEnumerator();
        // The first partition emits fewer than 2,048 rows. Move into a
        // later partition to interrupt replay on reused storage as well.
        if (afterReuse)
        {
            int rows = 0;
            while (rows < 2048)
            {
                Assert.True(reader.MoveNext());
                using var consumed = reader.Current;
                rows += consumed.Length;
            }
        }
        Assert.True(reader.MoveNext());
        using var batch = reader.Current;
        var values = (TimestampArray)batch.Column(2);
        var expected = values.Values.ToArray();
        Assert.NotEmpty(expected);
        if (cancel)
        {
            cts.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Assert.True(metrics!.IndexedJoinBuildRows > 0);
        Assert.Equal(afterReuse, metrics.ReusedJoinIndexRows > 0);
        Assert.True(metrics.JoinProbeBatchesSaved > 0);
        AssertClean(metrics, ReplayOptions);
        Assert.Equal(expected, values.Values.ToArray());
    }

    [Theory]
    [InlineData(4, 4, 65_537, false)]
    [InlineData(1, 4, 65_536, false)]
    [InlineData(4, 1, 65_537, true)]
    public void ParallelReplayReusesOnlyWhenEveryPartitionIsLarge(
        int execution, int parquet, int lastSize, bool cancel)
    {
        const int size = 65_537;
        var key = new Field("k", Int32Type.Default, false);
        Write("left", new Schema([key], null),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 8)).Append(-1).Build());
        var build = new Int32Array.Builder();
        var days = new Date32Array.Builder();
        for (int part = 0; part < 8; part++)
        {
            int count = part == 7 ? lastSize : size;
            for (int row = 0; row < count; row++)
            {
                // Only the first and last entries match. Alternate nulls at
                // those positions so stale validity and links are observable.
                bool first = row == 0, last = row == count - 1;
                build.Append(first || last ? part : 8 * row + part);
                if (first && part % 2 == 0 || last && part % 2 != 0) days.AppendNull();
                else days.Append(DateTime.UnixEpoch.AddDays(row + part));
            }
        }
        Write("right", new Schema([key, new Field("day", Date32Type.Default, true)], null),
            build.Build(), days.Build());
        var options = ReplayOptions with
        {
            MaxStateRows = size, MaxMemoryBytes = 256 << 20, BatchSize = 8192,
            ExecutionParallelism = execution, ParquetParallelism = parquet
        };
        QueryMetrics? metrics = null;
        using var stop = new CancellationTokenSource();
        var held = new List<RecordBatch>();
        try
        {
            using (var reader = Bind("inner", options, m => metrics = m).Read(stop.Token).GetEnumerator())
            {
                while (reader.MoveNext())
                {
                    held.Add(reader.Current);
                    if (cancel && held.Count == 2)
                    {
                        stop.Cancel();
                        Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
                        break;
                    }
                }
            }
            AssertClean(metrics, options);
            Assert.Equal(cancel ? 2 : 8, held.Count);
            Assert.Equal(cancel ? 2 * size : 7 * size + lastSize, metrics!.IndexedJoinBuildRows);
            Assert.Equal(lastSize == size ? (held.Count - 1) * size : 0, metrics.ReusedJoinIndexRows);
            for (int part = 0; part < held.Count; part++)
            {
                Assert.Equal(2, held[part].Length);
                var keys = (Int32Array)held[part].Column(0);
                var values = (Date32Array)held[part].Column(1);
                Assert.Equal(part, keys.GetValue(0));
                Assert.Equal(part, keys.GetValue(1));
                Assert.True(values.IsNull(part % 2));
                Assert.False(values.IsNull(1 - part % 2));
                Assert.Equal(part % 2 == 0 ? size - 1 + part : part, values.Values[1 - part % 2]);
            }
        }
        finally { foreach (var batch in held) batch.Dispose(); }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void StoppingLargeDateReplayReleasesRunsAndPreservesTheOutput(bool cancel)
    {
        const int count = 131_073;
        var key = new Field("k", Int32Type.Default, false);
        Write("left", new Schema([key], null), new Int32Array.Builder().Append(0).Build());
        // The final key forces partitioning. Every zero goes to one run.
        var days = new Date32Array.Builder();
        for (int i = 0; i <= count; i++)
        {
            if (i % 11 == 0) days.AppendNull();
            else days.Append(DateTime.UnixEpoch.AddDays(i));
        }
        Write("right", new Schema([key, new Field("day", Date32Type.Default, true)], null),
            new Int32Array.Builder().AppendRange(Enumerable.Repeat(0, count)).Append(1).Build(), days.Build());
        var options = ReplayOptions with { MaxStateRows = count, MaxMemoryBytes = 256 << 20 };
        QueryMetrics? metrics = null;
        using var stop = new CancellationTokenSource();
        using var reader = Bind("inner", options, m => metrics = m).Read(stop.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var output = reader.Current;
        if (cancel)
        {
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Assert.Equal(count, metrics!.IndexedJoinBuildRows);
        Assert.True(metrics.SpillRuns > 0);
        AssertClean(metrics, options);
        var values = (Date32Array)output.Column(1);
        Assert.True(values.IsNull(0));
        Assert.Equal(1, values.Values[1]);
    }

    [Theory]
    [InlineData(65_537, 256, true)]
    [InlineData(65_536, 256, false)]
    [InlineData(65_537, 64, false)]
    public void LargeIntegerPairReplayStillChecksPartitionAdmission(int rowLimit, int memoryMiB, bool fits)
    {
        const int count = 65_537;
        var first = new Field("k", Int32Type.Default, false);
        var second = new Field("other", Int64Type.Default, false);
        Write("left", new Schema([first, second], null),
            new Int32Array.Builder().Append(0).Build(), new Int64Array.Builder().Append(0).Build());
        // The final pair forces a spill, but belongs to a different partition.
        int sentinel = 1;
        while ((HashCode.Combine(0, sentinel) & 7) == (HashCode.Combine(0, 0) & 7)) sentinel++;
        var amounts = new Decimal128Array.Builder(Amount);
        amounts.AppendNull();
        for (int i = 1; i <= count; i++) amounts.Append((decimal)i);
        Write("right", new Schema([first, second, new Field("value", Amount, true)], null),
            new Int32Array.Builder().AppendRange(Enumerable.Repeat(0, count + 1)).Build(),
            new Int64Array.Builder().AppendRange(Enumerable.Repeat(0L, count)).Append(sentinel).Build(),
            amounts.Build());

        var options = ReplayOptions with
        {
            MaxStateRows = rowLimit, MaxMemoryBytes = memoryMiB << 20, ExecutionParallelism = 4
        };
        QueryMetrics? metrics = null;
        using var reader = Bind("inner", options, m => metrics = m, ["k", "other"]).Read(default).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var batch = reader.Current;
        reader.Dispose();
        Assert.True(metrics!.SpillRuns > 0);
        Assert.Equal(fits ? count : 0, metrics.IndexedJoinBuildRows);
        Assert.Equal(0, metrics.ReusedJoinIndexRows);
        var values = (Decimal128Array)batch.Column(2);
        Assert.True(values.IsNull(0));
        Assert.Equal((Int128)10_000_000, DecimalMath.Read(values, 1));
        AssertClean(metrics, options);
    }

    [Fact]
    public void DiskRefusalWhileDrainingPackedProbeReleasesPendingInputs()
    {
        WriteReplayInputs(timestamps: false, probeFrames: 0);
        QueryMetrics? build = null, failure = null;
        Assert.Empty(Snapshot(Bind("inner", ReplayOptions, m => build = m)));
        Assert.True(build!.SpillBytesWritten > 0);
        AssertClean(build, ReplayOptions);

        WriteReplayInputs(timestamps: false);
        var options = ReplayOptions with { MaxSpillBytes = build.SpillBytesWritten + 1 };
        Assert.Throws<StateLimitException>(() => Snapshot(Bind("inner", options, m => failure = m)));
        Assert.True(failure!.ArrowJoinPartitionRows > build.ArrowJoinPartitionRows);
        Assert.Equal(failure.ArrowJoinPartitionRows, failure.IntegerJoinPartitionRows);
        AssertClean(failure, options);
    }

    [Fact]
    public void WideForcedProbePartitionsAvoidRepeatedScalarPayloadCapture()
    {
        const int count = 512;
        var leftSchema = new Schema([new Field("k", Int64Type.Default, false),
            new Field("text", StringType.Default, false)], null);
        Write("left", leftSchema, new Int64Array.Builder().AppendRange(Enumerable.Range(0, count).Select(i => (long)i)).Build(),
            new StringArray.Builder().AppendRange(Enumerable.Repeat(new string('x', 1024), count)).Build());
        var rightSchema = new Schema([new Field("k", Int64Type.Default, false)], null);
        Write("right", rightSchema, new Int64Array.Builder().AppendRange(Enumerable.Range(-40, 40).Select(i => (long)i)).Build());
        var options = Options with { RuntimeJoinFilters = false, BatchSize = 31 };
        var arrow = Bind("inner", options, _ => { });
        var scalar = Bind("inner", options with { ArrowJoinSpill = false }, _ => { });
        long Measure(Relation query)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            foreach (var batch in query.Read(default)) batch.Dispose();
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
        Measure(arrow);
        Measure(scalar);
        long scalarBytes = Measure(scalar), arrowBytes = Measure(arrow);
        output.WriteLine($"Arrow spill allocated {arrowBytes} bytes; scalar spill allocated {scalarBytes} bytes.");
        Assert.True(arrowBytes + count * 512 < scalarBytes,
            $"Arrow spill allocated {arrowBytes} bytes; scalar spill allocated {scalarBytes} bytes.");
    }

    [Theory]
    [InlineData(1, 900)]
    [InlineData(4, 900)]
    [InlineData(4, 24_000)]
    public void FixedPartitionBuffersAndLazyValiditySurviveAlternatingNullPatterns(int lanes, int rowsPerPart)
    {
        // Cover reused and fresh storage across non-null, mixed-null,
        // all-null and non-null payloads, including larger parallel builds.
        var buildKeys = new Int32Array.Builder();
        var buildVals = new Int64Array.Builder();
        for (int pass = 0; pass < 3; pass++)
        {
            for (int part = 0; part < 8; part++)
            {
                for (int i = 0; i < rowsPerPart / 3; i++)
                {
                    int key = part + 8 * (pass * 1000 + i);
                    buildKeys.Append(key);
                    bool isNull = (part == 1 && pass == 1 && i % 2 == 0) ||
                        (part == 2) ||
                        (part == 3 && pass == 0 && i == 0) ||
                        (part == 4 && pass == 2 && i == rowsPerPart / 3 - 1);
                    if (isNull) buildVals.AppendNull();
                    else buildVals.Append((1L << 40) + key * 7L + pass);
                }
            }
        }
        var rightSchema = new Schema([new Field("k", Int32Type.Default, false), new Field("v", Int64Type.Default, true)], null);
        Write("right", rightSchema, buildKeys.Build(), buildVals.Build());

        var probeKeys = new Int32Array.Builder();
        for (int pass = 0; pass < 3; pass++)
            for (int part = 0; part < 8; part++)
                for (int i = 0; i < 15; i++)
                    probeKeys.Append(part + 8 * (pass * 1000 + i * 19));
        Write("left", new Schema([new Field("k", Int32Type.Default, false)], null), probeKeys.Build());

        var options = ReplayOptions with
        {
            BatchSize = 256, MaxStateRows = Math.Max(2048, rowsPerPart), MaxMemoryBytes = 64 << 20,
            ExecutionParallelism = lanes, ParquetParallelism = lanes
        };
        QueryMetrics? scalar = null, arrow = null;
        var expected = Snapshot(Bind("inner", options with { ArrowJoinSpill = false }, m => scalar = m));
        var actual = Snapshot(Bind("inner", options, m => arrow = m));
        Assert.Equal(expected, actual);
        Assert.Equal(8 * rowsPerPart, arrow!.IndexedJoinBuildRows);
        Assert.Equal(lanes == 1 ? 7 * rowsPerPart : 0, arrow.ReusedJoinIndexRows);
        AssertClean(arrow, options);
        AssertClean(scalar, options);
    }

    public void Dispose() => root.Delete(recursive: true);
}
