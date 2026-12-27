using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class ParquetAndIcebergPruningTests : IDisposable
{
    private readonly string directory = Directory.CreateTempSubdirectory("repark-pruning-").FullName;

    [Fact]
    public void ParquetRowGroupPruningHandlesNullPrefixAndFixedBinary()
    {
        string path = Path.Combine(directory, "multi_rg.parquet");
        var fixedType = new FixedSizeBinaryType(4);
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("tag", StringType.Default, true),
            new Field("code", fixedType, true),
            new Field("score", FloatType.Default, true)], null);

        using (var writer = new FileWriter(path, schema))
        {
            // Row group 0: non-null tags ("alpha-*"), fixed codes 0x01.., scores [1.0, 2.0]
            WriteGroup(writer, schema, fixedType,
                [1, 2],
                ["alpha-1", "alpha-2"],
                [[0x01, 0x00, 0x00, 0x01], [0x01, 0x00, 0x00, 0x02]],
                [1.0f, 2.0f]);
            // Row group 1: all-null tag/code/score
            WriteGroup(writer, schema, fixedType,
                [3, 4],
                [null, null],
                [null, null],
                [null, null]);
            // Row group 2: mixed null + "gamma-*", fixed codes 0x08.., scores [8.0, NaN]
            WriteGroup(writer, schema, fixedType,
                [5, 6],
                [null, "gamma-é"],
                [null, [0x08, 0x00, 0x00, 0x09]],
                [8.0f, float.NaN]);
        }

        // IS NULL prunes required (non-nullable) column across all 3 row groups.
        var (reqNullIds, reqNullMetrics) = RunIds(path, """{"op":"isnull","arg":{"col":"id"}}""");
        Assert.Empty(reqNullIds);
        Assert.Equal(3, reqNullMetrics.ParquetRowGroupsSkipped);

        // IS NULL on nullable column stays conservative when Thrift has_null_count is unverified,
        // returning exact matching rows without risking false-negative pruning.
        var (nullIds, _) = RunIds(path, """{"op":"isnull","arg":{"col":"tag"}}""");
        Assert.Equal([3, 4, 5], nullIds);

        // IS NOT NULL prunes RG 1 (all nulls), reads RG 0 & 2.
        var (notNullIds, notNullMetrics) = RunIds(path, """{"op":"isnotnull","arg":{"col":"tag"}}""");
        Assert.Equal([1, 2, 6], notNullIds);
        Assert.Equal(1, notNullMetrics.ParquetRowGroupsSkipped);

        // startsWith("alpha") prunes RG 1 (all-null) and RG 2 (gamma >= alphb).
        var (startsIds, startsMetrics) = RunIds(path, """{"op":"startsWith","left":{"col":"tag"},"right":{"lit":"alpha"}}""");
        Assert.Equal([1, 2], startsIds);
        Assert.Equal(2, startsMetrics.ParquetRowGroupsSkipped);

        // LIKE 'gamma-%' with multibyte UTF-8 prunes RG 0 and RG 1.
        var (likeIds, likeMetrics) = RunIds(path, """{"op":"like","left":{"col":"tag"},"right":{"lit":"gamma-%"}}""");
        Assert.Equal([6], likeIds);
        Assert.Equal(2, likeMetrics.ParquetRowGroupsSkipped);

        // LIKE with escape stays conservative and produces exact results.
        var (escIds, _) = RunIds(path, """{"op":"like","left":{"col":"tag"},"right":{"lit":"alpha-1"},"escape":"\\"}""");
        Assert.Equal([1], escIds);

        // FixedSizeBinary equality prunes RG 0 (max 0x01000002) and keeps RG 2 (and all-null RG 1 has no min/max so stays conservative or skipped).
        string b64 = Convert.ToBase64String([0x08, 0x00, 0x00, 0x09]);
        var (fixedIds, fixedMetrics) = RunIds(path, $$"""{"op":"eq","left":{"col":"code"},"right":{"lit":{"type":"binary","base64":"{{b64}}"} } }""");
        Assert.Equal([6], fixedIds);
        Assert.True(fixedMetrics.ParquetRowGroupsSkipped >= 1);

        // Float32 > 5.0 must retain RG 2 including NaN (total Spark ordering: NaN > 5.0).
        var (floatGtIds, _) = RunIds(path, """{"op":"gt","left":{"col":"score"},"right":{"lit":{"type":"float32","value":5.0}}}""");
        Assert.Equal([5, 6], floatGtIds);

        // Float32 < 3.0 can safely prune RG 2 (finite min=8.0 >= 3.0 and NaN > 3.0).
        var (floatLtIds, floatLtMetrics) = RunIds(path, """{"op":"lt","left":{"col":"score"},"right":{"lit":{"type":"float32","value":3.0}}}""");
        Assert.Equal([1, 2], floatLtIds);
        Assert.True(floatLtMetrics.ParquetRowGroupsSkipped >= 1);
    }

    [Fact]
    public void NextBytePrefixUpperHandlesAllFfAndMultibytePrefixes()
    {
        Assert.Equal([0x61, 0x62, 0x64], ParquetPruning.NextBytePrefixUpper("abc"u8));
        Assert.Equal([0x62], ParquetPruning.NextBytePrefixUpper([0x61, 0xFF, 0xFF]));
        Assert.Null(ParquetPruning.NextBytePrefixUpper([0xFF, 0xFF]));
    }

    [Fact]
    public void Float32CastPruningAvoidsInt64DoubleRoundingAndRejectsUnpairedSurrogatePrefix()
    {
        // Int64 -> Float32 direct single-rounding vs double-rounding boundary above 2^53.
        const long x1 = 1152921710765277183L; // (float)x1 == 1152921642045800448f, (float)(double)x1 == 1152921779484753920f
        const long x2 = 1152921573326323713L; // (float)x2 == 1152921642045800448f, (float)(double)x2 == 1152921504606846976f
        using var expr1 = JsonDocument.Parse($"{{\"op\":\"cast\",\"type\":\"float\",\"arg\":{{\"lit\":{x1}}}}}");
        using var expr2 = JsonDocument.Parse($"{{\"op\":\"cast\",\"type\":\"float\",\"arg\":{{\"lit\":{x2}}}}}");
        Assert.True(ParquetPruning.TryParseFloatingExpr(expr1.RootElement, out double v1));
        Assert.True(ParquetPruning.TryParseFloatingExpr(expr2.RootElement, out double v2));
        Assert.Equal((double)(float)x1, v1);
        Assert.Equal((double)(float)x2, v2);

        // End-to-end Parquet check: matching row must NOT be pruned.
        string path = Path.Combine(directory, "float_round.parquet");
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("tag", StringType.Default, true),
            new Field("score", FloatType.Default, true)], null);
        using (var writer = new FileWriter(path, schema))
        {
            using var batch = new RecordBatch(schema, [
                new Int32Array.Builder().Append(1).Append(2).Build(),
                new StringArray.Builder().Append("🚀-launch").Append("plain").Build(),
                new FloatArray.Builder().Append((float)x1).Append(1.0f).Build()
            ], 2);
            writer.WriteRecordBatch(batch, 2);
        }

        var (eqIds, _) = RunIds(path, $"{{\"op\":\"eq\",\"left\":{{\"col\":\"score\"}},\"right\":{{\"op\":\"cast\",\"type\":\"float\",\"arg\":{{\"lit\":{x1}}}}}}}");
        Assert.Equal([1], eqIds);

        // Unpaired UTF-16 high surrogate (\uD83D) must stay conservative (no throw, no pruning),
        // while valid supplementary UTF-8 scalar ('🚀') matches accurately.
        using var surDoc = JsonDocument.Parse("""{"op":"startsWith","left":{"col":"tag"},"right":{"lit":"\uD83D"}}""");
        Assert.False(ParquetPruning.TryExtractStringPrefix("startsWith", surDoc.RootElement,
            surDoc.RootElement.GetProperty("right"), out _, out _));
        var (rocketIds, _) = RunIds(path, """{"op":"startsWith","left":{"col":"tag"},"right":{"lit":"🚀"}}""");
        Assert.Equal([1], rocketIds);
    }

    private static void WriteGroup(FileWriter writer, Schema schema, FixedSizeBinaryType fixedType,
        int[] ids, string?[] tags, byte[]?[] codes, float?[] scores)
    {
        var idBuilder = new Int32Array.Builder();
        foreach (int id in ids) idBuilder.Append(id);

        var tagBuilder = new StringArray.Builder();
        foreach (string? tag in tags)
            if (tag is null) tagBuilder.AppendNull();
            else tagBuilder.Append(tag);

        var codeValue = new ArrowBuffer.Builder<byte>();
        var codeValid = new ArrowBuffer.BitmapBuilder();
        int codeNulls = 0;
        foreach (byte[]? code in codes)
        {
            if (code is null)
            {
                codeValid.Append(false);
                codeValue.Append(new byte[4]);
                codeNulls++;
            }
            else
            {
                codeValid.Append(true);
                codeValue.Append(code);
            }
        }
        var codeArray = new FixedSizeBinaryArray(
            new ArrayData(fixedType, codes.Length, codeNulls, 0,
                [codeNulls == 0 ? ArrowBuffer.Empty : codeValid.Build(), codeValue.Build()]));

        var scoreBuilder = new FloatArray.Builder();
        foreach (float? s in scores)
            if (s is null) scoreBuilder.AppendNull();
            else scoreBuilder.Append(s.Value);

        using var batch = new RecordBatch(schema, [idBuilder.Build(), tagBuilder.Build(), codeArray, scoreBuilder.Build()], ids.Length);
        writer.WriteRecordBatch(batch, ids.Length);
    }

    private static (List<int> Ids, QueryMetrics Metrics) RunIds(string path, string predicateJson)
    {
        string planJson = $$"""
            {"op":"project","columns":[{"name":"id","expr":{"col":"id"} }],
             "input":{"op":"filter","predicate":{{predicateJson}},
                      "input":{"op":"parquet","name":"t"} } }
            """;
        using var doc = JsonDocument.Parse(planJson);
        QueryMetrics? captured = null;
        var rel = QueryEngine.Bind(doc.RootElement, new Dictionary<string, string> { ["t"] = path },
            new EngineOptions(), metrics => captured = metrics);
        var ids = new List<int>();
        foreach (var batch in rel.Read(default))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                    ids.Add(((Int32Array)batch.Column(0)).GetValue(i)!.Value);
        Assert.NotNull(captured);
        return (ids, captured!);
    }

    public void Dispose()
    {
        if (Directory.Exists(directory))
            Directory.Delete(directory, recursive: true);
    }
}
