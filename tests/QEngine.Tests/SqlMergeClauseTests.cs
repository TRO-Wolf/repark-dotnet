using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class SqlMergeClauseTests
{
    private static readonly Schema Target = new([
        new Field("id", Int64Type.Default, false), new Field("v", Int64Type.Default, true),
        new Field("label", StringType.Default, true)], null);
    private static readonly Schema Source = new([
        new Field("id", Int64Type.Default, false), new Field("v", Int64Type.Default, true),
        new Field("label", StringType.Default, true), new Field("op", StringType.Default, true)], null);
    private static readonly string Insert = "WHEN NOT MATCHED THEN INSERT (id,v,label) VALUES (s.id,s.v,s.label)";

    [Fact]
    public void SingleKeyKeepsTheExactVersionOneReplayJson()
    {
        const string expected = """{"version":1,"targetAlias":"t","sourceAlias":"s","targetKey":"id","sourceKey":"id","clauses":[{"matched":true,"condition":{"op":"eq","left":{"col":"op","qualifier":"s"},"right":{"lit":"D"}},"action":"delete"},{"matched":true,"condition":null,"action":"update","assignments":[{"name":"v","expr":{"op":"add","left":{"col":"v","qualifier":"s"},"right":{"col":"v","qualifier":"t"}}}]}]}""";
        const string actions = "WHEN MATCHED AND S.op='D' THEN DELETE WHEN MATCHED THEN UPDATE SET T.v=S.v+T.v";
        Assert.Equal(expected, SqlPlanner.ParseMergeClause("t.id=s.id " + actions, "t", "s").ToJsonString());
        Assert.Equal(expected, SqlPlanner.ParseMergeClause("S.id=T.id " + actions, "t", "s").ToJsonString());
        using var replay = JsonDocument.Parse(expected);
        var bound = IcebergRowMutation.BindSqlMerge(replay.RootElement, Target, Source, 1024);
        Assert.Equal(new[] { 0 }, bound.TargetKeys);
        Assert.Equal(new[] { 0 }, bound.SourceKeys);
    }

    [Fact]
    public void CanonicalizesKeyOrderAndAliasSpellingWhileKeepingClauseOrder()
    {
        const string actions = "WHEN MATCHED AND S.op='D' THEN DELETE WHEN MATCHED THEN UPDATE SET T.v=S.v+T.v";
        var left = SqlPlanner.ParseMergeClause("t.id=s.id " + actions, "t", "s");
        var right = SqlPlanner.ParseMergeClause("s.id=t.id " + actions, "t", "s");
        Assert.Equal(left.ToJsonString(), right.ToJsonString());
        Assert.Equal("t", left["targetAlias"]!.GetValue<string>());
        Assert.Equal("id", left["targetKey"]!.GetValue<string>());
        Assert.Equal("s", left["clauses"]![0]!["condition"]!["left"]!["qualifier"]!.GetValue<string>());
        Assert.Equal("delete", left["clauses"]![0]!["action"]!.GetValue<string>());
        Assert.Equal("update", left["clauses"]![1]!["action"]!.GetValue<string>());
    }

    [Fact]
    public void CompositeKeysFlattenAndInOrderAndCanonicalizeEitherEqualityOrientation()
    {
        var target = new Schema([new Field("a32", Int32Type.Default, false),
            new Field("a64", Int64Type.Default, true), new Field("text", StringType.Default, true)], null);
        var source = new Schema([new Field("word", StringType.Default, false),
            new Field("b32", Int32Type.Default, true), new Field("b64", Int64Type.Default, true)], null);
        var clause = SqlPlanner.ParseMergeClause(
            "(s.b64=T.a64 AND (t.text=s.word AND S.b32=T.a32)) WHEN MATCHED THEN DELETE", "t", "s");
        var reversed = SqlPlanner.ParseMergeClause(
            "(T.a64=s.b64 AND (S.word=t.text AND t.a32=s.b32)) WHEN MATCHED THEN DELETE", "t", "s");
        const string expected = """{"version":2,"targetAlias":"t","sourceAlias":"s","targetKeys":["a64","text","a32"],"sourceKeys":["b64","word","b32"],"clauses":[{"matched":true,"condition":null,"action":"delete"}]}""";
        Assert.Equal(expected, clause.ToJsonString());
        Assert.Equal(expected, reversed.ToJsonString());
        var bound = IcebergRowMutation.BindSqlMerge(Element(clause), target, source, 1024);
        Assert.Equal(new[] { 1, 2, 0 }, bound.TargetKeys);
        Assert.Equal(new[] { 2, 0, 1 }, bound.SourceKeys);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(8)]
    public void SupportsOneThroughEightPairedKeysWithMixedSupportedTypes(int count)
    {
        var fields = Enumerable.Range(0, count).Select(index => new Field($"k{index}",
            index % 3 == 0 ? Int32Type.Default : index % 3 == 1 ? Int64Type.Default : StringType.Default, true)).ToArray();
        var target = new Schema(fields, null);
        var source = new Schema(fields.Reverse(), null);
        string on = string.Join(" AND ", Enumerable.Range(0, count).Select(index =>
            index % 2 == 0 ? $"t.k{index}=s.k{index}" : $"s.k{index}=t.k{index}"));
        var clause = SqlPlanner.ParseMergeClause(on + " WHEN MATCHED THEN DELETE", "t", "s");
        Assert.Equal(count == 1 ? 1 : 2, clause["version"]!.GetValue<int>());
        var bound = IcebergRowMutation.BindSqlMerge(Element(clause), target, source, 1024);
        Assert.Equal(Enumerable.Range(0, count), bound.TargetKeys);
        Assert.Equal(Enumerable.Range(0, count).Reverse(), bound.SourceKeys);
    }

    [Fact]
    public void ParsesNativeCaseFunctionsAndQuotedKeywordsWithoutSplittingExpressions()
    {
        var clause = SqlPlanner.ParseMergeClause("t.id=s.id WHEN MATCHED AND s.op='WHEN, THEN' THEN UPDATE SET " +
            "t.label=concat(coalesce(s.label,'WHEN, THEN'),CASE WHEN t.v=1 THEN 'a' ELSE 'b' END) " + Insert, "t", "s");
        Assert.Equal(2, clause["clauses"]!.AsArray().Count);
        Assert.Equal("concat", clause["clauses"]![0]!["assignments"]![0]!["expr"]!["op"]!.GetValue<string>());
        Assert.Equal(3, clause["clauses"]![1]!["assignments"]!.AsArray().Count);
        var quoted = SqlPlanner.ParseMergeClause("`target table`.`id`=`incoming`.`id` WHEN MATCHED THEN DELETE", "target table", "incoming");
        Assert.Equal("target table", quoted["targetAlias"]!.GetValue<string>());
    }

    [Theory]
    [InlineData("id=s.id WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=t.v WHEN MATCHED THEN DELETE")]
    [InlineData("t.id>s.id WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id OR t.v=s.v WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND t.id=s.v WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND t.v=s.id WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND s.id=t.id WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND t.v>s.v WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND v=s.v WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND t.v=t.label WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND t.v=s.v+1 WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND t.v=1 WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND TRUE WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id AND (t.v=s.v OR t.label=s.label) WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id")]
    [InlineData("t.id=s.id WHEN MATCHED THEN INSERT *")]
    [InlineData("t.id=s.id WHEN NOT MATCHED THEN DELETE")]
    [InlineData("t.id=s.id WHEN NOT MATCHED BY SOURCE THEN DELETE")]
    [InlineData("t.id=s.id WHEN MATCHED THEN UPDATE SET s.v=1")]
    [InlineData("t.id=s.id WHEN MATCHED THEN UPDATE SET v=1,t.v=2")]
    [InlineData("t.id=s.id WHEN NOT MATCHED THEN INSERT (id,id) VALUES (s.id,s.id)")]
    [InlineData("t.id=s.id WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id)")]
    [InlineData("t.id=s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id,s.v)")]
    [InlineData("t.id=s.id WHEN MATCHED THEN DELETE WHEN MATCHED AND s.v=1 THEN DELETE")]
    [InlineData("t.id=s.id WHEN MATCHED AND TRUE THEN DELETE WHEN MATCHED THEN DELETE")]
    [InlineData("t.id=s.id WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED THEN INSERT *")]
    [InlineData("t.id=s.id WHEN MATCHED THEN DELETE;")]
    [InlineData("t.id=s.id WHEN MATCHED THEN DELETE WHERE s.id=1")]
    [InlineData("t.id=s.id WHEN MATCHED AND other.v=1 THEN DELETE")]
    [InlineData("t.id=s.id WHEN MATCHED THEN UPDATE SET v=")]
    public void RejectsUnsupportedAmbiguousUnreachableOrTrailingSyntax(string clause) =>
        Assert.Throws<FormatException>(() => SqlPlanner.ParseMergeClause(clause, "t", "s"));

    [Fact]
    public void BoundsTextClauseAssignmentsAndNesting()
    {
        const string prefix = "t.id=s.id ";
        string actions = string.Concat(Enumerable.Repeat("WHEN MATCHED AND s.v=1 THEN DELETE ", 32));
        Assert.Equal(32, SqlPlanner.ParseMergeClause(prefix + actions, "t", "s")["clauses"]!.AsArray().Count);
        Assert.Throws<FormatException>(() => SqlPlanner.ParseMergeClause(prefix + actions + "WHEN MATCHED THEN DELETE", "t", "s"));
        string assignments = string.Join(",", Enumerable.Range(0, 128).Select(i => $"v{i}=0"));
        Assert.Equal(128, SqlPlanner.ParseMergeClause(prefix + "WHEN MATCHED THEN UPDATE SET " + assignments,
            "t", "s")["clauses"]![0]!["assignments"]!.AsArray().Count);
        Assert.Throws<FormatException>(() => SqlPlanner.ParseMergeClause(prefix + "WHEN MATCHED THEN UPDATE SET " + assignments + ",more=0", "t", "s"));
        Assert.Throws<FormatException>(() => SqlPlanner.ParseMergeClause(prefix + new string(' ', 65_536), "t", "s"));
        Assert.Throws<FormatException>(() => SqlPlanner.ParseMergeClause(prefix + "WHEN MATCHED AND " +
            new string('(', 64) + "s.v=1" + new string(')', 64) + " THEN DELETE", "t", "s"));
        Assert.Throws<FormatException>(() => SqlPlanner.ParseMergeClause(prefix + "WHEN MATCHED THEN DELETE", "same", "SAME"));
        string nineKeys = string.Join(" AND ", Enumerable.Range(0, 9).Select(index => $"t.k{index}=s.k{index}"));
        Assert.Throws<FormatException>(() => SqlPlanner.ParseMergeClause(nineKeys + " WHEN MATCHED THEN DELETE", "t", "s"));
    }

    [Fact]
    public void OrderedActionsUseOriginalValuesAndSkipUnselectedOverflowingRhs()
    {
        var bound = Bind("WHEN MATCHED AND s.op='D' THEN DELETE " +
            "WHEN MATCHED AND s.op='U' THEN UPDATE SET t.v=s.v+t.v,t.id=t.v " + Insert);
        using var batch = Batch(bound, [1L, 10L, "old", 1L, long.MaxValue, "delete", "D"],
            [2L, 20L, "old", 2L, 3L, "update", "U"], [3L, 30L, "keep", 3L, long.MaxValue, "unknown", null],
            [null, null, null, 4L, 40L, "insert", "I"]);
        using var memory = Memory();
        bound.Begin(memory, default);
        object?[] output = [1L, 10L, "old"];
        Assert.Equal("delete", bound.Apply(batch, 0, true, output));
        Assert.Equal(new object?[] { 1L, 10L, "old" }, output);
        output = [2L, 20L, "old"];
        Assert.Equal("update", bound.Apply(batch, 1, true, output));
        Assert.Equal(new object?[] { 20L, 23L, "old" }, output);
        output = [3L, 30L, "keep"];
        Assert.Equal("keep", bound.Apply(batch, 2, true, output));
        Assert.Equal(new object?[] { 3L, 30L, "keep" }, output);
        output = [null, null, null];
        Assert.Equal("insert", bound.Apply(batch, 3, false, output));
        Assert.Equal(new object?[] { 4L, 40L, "insert" }, output);
        Assert.Equal(new[] { 0 }, bound.TargetKeys);
        Assert.Equal(new[] { 0 }, bound.SourceKeys);
        Assert.All(bound.JoinedSchema.FieldsList, field => Assert.True(field.IsNullable));
        Assert.Equal(7, bound.JoinedSchema.FieldsList.Select(field => field.Name).Distinct().Count());
    }

    [Fact]
    public void NullableConditionsContinueAndFirstTrueClauseWins()
    {
        var bound = Bind("WHEN MATCHED AND s.op='U' THEN UPDATE SET v=1 " +
            "WHEN NOT MATCHED AND s.op='I' THEN INSERT * " +
            "WHEN MATCHED THEN UPDATE SET v=2 WHEN NOT MATCHED THEN INSERT (id,v,label) VALUES (id,3,label)");
        using var batch = Batch(bound, [1L, 10L, "old", 1L, 20L, "new", null],
            [1L, 10L, "old", 1L, 20L, "new", "U"], [null, null, null, 2L, 20L, "new", null]);
        using var memory = Memory();
        bound.Begin(memory, default);
        object?[] output = [1L, 10L, "old"];
        Assert.Equal("update", bound.Apply(batch, 0, true, output));
        Assert.Equal(2L, output[1]);
        Assert.Equal("update", bound.Apply(batch, 1, true, output));
        Assert.Equal(1L, output[1]);
        Assert.Equal("insert", bound.Apply(batch, 2, false, output));
        Assert.Equal(new object?[] { 2L, 3L, "new" }, output);
    }

    [Fact]
    public void InsertStarAndUpdateStarMapByNameRatherThanSourcePosition()
    {
        var source = new Schema([Source.GetFieldByIndex(3), Source.GetFieldByIndex(2),
            Source.GetFieldByIndex(1), Source.GetFieldByIndex(0)], null);
        var bound = Bind("WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *", source: source);
        using var batch = Batch(bound, [1L, 10L, "old", "U", "new", 20L, 2L],
            [null, null, null, "I", "insert", 30L, 3L]);
        using var memory = Memory();
        bound.Begin(memory, default);
        object?[] output = [1L, 10L, "old"];
        Assert.Equal("update", bound.Apply(batch, 0, true, output));
        Assert.Equal(new object?[] { 2L, 20L, "new" }, output);
        Assert.Equal("insert", bound.Apply(batch, 1, false, output));
        Assert.Equal(new object?[] { 3L, 30L, "insert" }, output);
    }

    [Theory]
    [InlineData("WHEN MATCHED THEN UPDATE SET missing=1")]
    [InlineData("WHEN MATCHED THEN UPDATE SET v=missing")]
    [InlineData("WHEN MATCHED THEN UPDATE SET v=v")]
    [InlineData("WHEN MATCHED THEN UPDATE SET v=1.5")]
    [InlineData("WHEN MATCHED THEN UPDATE SET v=CAST(s.v AS DOUBLE)")]
    [InlineData("WHEN MATCHED THEN UPDATE SET v=CAST(1.5 AS BIGINT)")]
    [InlineData("WHEN MATCHED THEN UPDATE SET v=TRY_CAST(1.5 AS BIGINT)")]
    [InlineData("WHEN MATCHED AND s.v=1.0 THEN DELETE")]
    [InlineData("WHEN MATCHED AND s.v THEN DELETE")]
    [InlineData("WHEN MATCHED THEN UPDATE SET id=NULL")]
    [InlineData("WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v)")]
    [InlineData("WHEN NOT MATCHED THEN INSERT (id,v,label) VALUES (t.id,s.v,s.label)")]
    [InlineData("WHEN NOT MATCHED AND t.id IS NULL THEN INSERT *")]
    [InlineData("WHEN MATCHED AND FALSE THEN UPDATE SET v=missing")]
    public void BindsEveryClauseBeforeInputsAndRejectsInvalidTypesReferencesAndNulls(string actions) =>
        Assert.Throws<ArgumentException>(() => Bind(actions));

    [Theory]
    [InlineData("WHEN MATCHED THEN UPDATE SET label=current_timestamp()")]
    [InlineData("WHEN MATCHED THEN UPDATE SET v=sum(s.v)")]
    public void RejectsNondeterministicAndAggregateExpressions(string actions) =>
        Assert.ThrowsAny<Exception>(() => Bind(actions));

    [Fact]
    public void UnqualifiedUniqueReferencesAreSafeAndInsertHasSourceScope()
    {
        var bound = Bind("WHEN MATCHED AND op='U' THEN UPDATE SET label=upper(s.label) " +
            "WHEN NOT MATCHED THEN INSERT (label,v,id) VALUES (label,v,id)");
        using var batch = Batch(bound, [1L, 10L, "old", 1L, 20L, "new", "U"],
            [null, null, null, 2L, 30L, "insert", "I"]);
        using var memory = Memory();
        bound.Begin(memory, default);
        object?[] output = [1L, 10L, "old"];
        Assert.Equal("update", bound.Apply(batch, 0, true, output));
        Assert.Equal("NEW", output[2]);
        Assert.Equal("insert", bound.Apply(batch, 1, false, output));
        Assert.Equal(new object?[] { 2L, 30L, "insert" }, output);
    }

    [Fact]
    public void SelectedNullAndIntegerOverflowFailAndCaseRemainsLazy()
    {
        var bound = Bind("WHEN MATCHED THEN UPDATE SET v=CASE WHEN s.op='A' THEN s.v+1 ELSE s.v END,id=s.v");
        using var batch = Batch(bound, [1L, 10L, "old", 1L, long.MaxValue, "new", "B"],
            [1L, 10L, "old", 1L, long.MaxValue, "new", "A"], [1L, 10L, "old", 1L, null, "new", "B"]);
        using var memory = Memory();
        bound.Begin(memory, default);
        object?[] output = [1L, 10L, "old"];
        Assert.Equal("update", bound.Apply(batch, 0, true, output));
        Assert.Equal(long.MaxValue, output[1]);
        Assert.Throws<OverflowException>(() => bound.Apply(batch, 1, true, output));
        Assert.Throws<ArgumentException>(() => bound.Apply(batch, 2, true, output));
    }

    [Fact]
    public void DoubleArithmeticRejectsNonfiniteResults()
    {
        var target = new Schema([Target.GetFieldByIndex(0), new Field("v", DoubleType.Default, true)], null);
        var source = new Schema([Source.GetFieldByIndex(0), new Field("v", DoubleType.Default, true)], null);
        var bound = Bind("WHEN MATCHED THEN UPDATE SET v=s.v*2.0", target, source);
        using var batch = Batch(bound, [1L, 1.0, 1L, double.MaxValue]);
        using var memory = Memory();
        bound.Begin(memory, default);
        Assert.Throws<OverflowException>(() => bound.Apply(batch, 0, true, [1L, 1.0]));
    }

    [Fact]
    public void SelectedStringValuesRespectUtf8LimitAndMemoryBudget()
    {
        var bound = Bind("WHEN MATCHED AND s.op='U' THEN UPDATE SET label=concat(s.label,'雪')", maxValueBytes: 5);
        using var batch = Batch(bound, [1L, 10L, "old", 1L, 20L, "雪", "U"],
            [2L, 20L, "old", 2L, 20L, "雪", null]);
        using var memory = Memory();
        bound.Begin(memory, default);
        Assert.Throws<InvalidDataException>(() => bound.Apply(batch, 0, true, [1L, 10L, "old"]));
        Assert.Equal("keep", bound.Apply(batch, 1, true, [2L, 20L, "old"]));
        Assert.Equal(0, memory.HeldBytes);

        var direct = Bind("WHEN MATCHED THEN UPDATE SET label=s.label");
        using var directBatch = Batch(direct, [1L, 10L, "old", 1L, 20L, "new", "U"]);
        using var tiny = Memory(1);
        direct.Begin(tiny, default);
        Assert.Throws<StateLimitException>(() => direct.Apply(directBatch, 0, true, [1L, 10L, "old"]));
    }

    [Fact]
    public void BinaryReadsUseNativeValueLimitAndCancellationIsObserved()
    {
        var target = new Schema([Target.GetFieldByIndex(0), new Field("bytes", BinaryType.Default, true)], null);
        var bound = Bind("WHEN MATCHED THEN UPDATE SET bytes=s.bytes", target, target, maxValueBytes: 2);
        using var batch = Batch(bound, [1L, new byte[] { 0 }, 1L, new byte[] { 1, 2, 3 }]);
        using var memory = Memory();
        bound.Begin(memory, default);
        Assert.Throws<InvalidDataException>(() => bound.Apply(batch, 0, true, [1L, null]));
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        bound.Begin(memory, cancellation.Token);
        Assert.Throws<OperationCanceledException>(() => bound.Apply(batch, 0, true, [1L, null]));
    }

    [Fact]
    public void RejectsUnknownAstMembersDuplicateNamesAndIncompleteStars()
    {
        var clause = SqlPlanner.ParseMergeClause("t.id=s.id WHEN MATCHED THEN DELETE", "t", "s");
        clause["extra"] = true;
        Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(Element(clause), Target, Source, 1024));
        clause.Remove("extra");
        clause["clauses"]![0]!["extra"] = true;
        Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(Element(clause), Target, Source, 1024));
        Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(JsonSerializer.SerializeToElement(new
        {
            version = 1, targetAlias = "t", sourceAlias = "s", targetKey = "id", sourceKey = "id",
            clauses = new[] { new { matched = true, condition = (object?)null, action = "update",
                assignments = new[] { new { name = "v", expr = new { lit = 1 } }, new { name = "v", expr = new { lit = 2 } } } } }
        }), Target, Source, 1024));
        var duplicateSource = new Schema(Source.FieldsList.Append(Source.GetFieldByIndex(0)), null);
        Assert.Throws<ArgumentException>(() => Bind("WHEN MATCHED THEN DELETE", source: duplicateSource));
        var incomplete = new Schema([Source.GetFieldByIndex(0)], null);
        Assert.Throws<ArgumentException>(() => Bind("WHEN NOT MATCHED THEN INSERT *", source: incomplete));
        using var duplicate = JsonDocument.Parse("""{"version":1,"version":1}""");
        Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(duplicate.RootElement, Target, Source, 1024));
    }

    [Theory]
    [InlineData("null", """["id","v"]""")]
    [InlineData("\"id\"", """["id","v"]""")]
    [InlineData("[]", "[]")]
    [InlineData("""["id"]""", """["id"]""")]
    [InlineData("""["id","v"]""", """["id","v","label"]""")]
    [InlineData("""["id","id"]""", """["id","v"]""")]
    [InlineData("""["id","v"]""", """["id","id"]""")]
    [InlineData("""["id",null]""", """["id","v"]""")]
    [InlineData("""["id","v"]""", """["id",1]""")]
    [InlineData("""["id",""]""", """["id","v"]""")]
    [InlineData("""["id","v"]""", """["id"," "]""")]
    [InlineData("""["id","missing"]""", """["id","v"]""")]
    [InlineData("""["id","v"]""", """["id","missing"]""")]
    [InlineData("""["id","v","label","a","b","c","d","e","f"]""", """["id","v"]""")]
    public void RejectsMalformedOrReusedCompositeKeyArrays(string targetKeys, string sourceKeys)
    {
        var clause = SqlPlanner.ParseMergeClause("t.id=s.id AND t.v=s.v WHEN MATCHED THEN DELETE", "t", "s");
        clause["targetKeys"] = JsonNode.Parse(targetKeys);
        clause["sourceKeys"] = JsonNode.Parse(sourceKeys);
        Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(Element(clause), Target, Source, 1024));
    }

    [Fact]
    public void RejectsMismatchedAndUnsupportedKeyTypesForEveryVersionAndPair()
    {
        (IArrowType Target, IArrowType Source)[] types = [
            (Int32Type.Default, Int64Type.Default), (Int64Type.Default, Int32Type.Default),
            (StringType.Default, Int64Type.Default), (DoubleType.Default, DoubleType.Default),
            (BinaryType.Default, BinaryType.Default), (BooleanType.Default, BooleanType.Default)];
        foreach (var pair in types)
        {
            var target = new Schema([new Field("id", Int64Type.Default, false), new Field("bad", pair.Target, true)], null);
            var source = new Schema([new Field("id", Int64Type.Default, false), new Field("bad", pair.Source, true)], null);
            foreach (string on in new[] { "t.bad=s.bad", "t.id=s.id AND t.bad=s.bad" })
            {
                var clause = SqlPlanner.ParseMergeClause(on + " WHEN MATCHED THEN DELETE", "t", "s");
                Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(Element(clause), target, source, 1024));
            }
        }
    }

    [Fact]
    public void RequiresTheExactKeyShapeForItsAstVersion()
    {
        var single = SqlPlanner.ParseMergeClause("t.id=s.id WHEN MATCHED THEN DELETE", "t", "s");
        single["version"] = 2;
        Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(Element(single), Target, Source, 1024));
        var composite = SqlPlanner.ParseMergeClause("t.id=s.id AND t.v=s.v WHEN MATCHED THEN DELETE", "t", "s");
        composite["version"] = 1;
        Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(Element(composite), Target, Source, 1024));
        composite["version"] = 2;
        composite["targetKey"] = "id";
        Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(Element(composite), Target, Source, 1024));
        composite.Remove("targetKey");
        composite["version"] = 3;
        Assert.Throws<ArgumentException>(() => IcebergRowMutation.BindSqlMerge(Element(composite), Target, Source, 1024));
    }

    private static IcebergRowMutation.BoundSqlMerge Bind(string actions, Schema? target = null, Schema? source = null,
        int maxValueBytes = 1024) => IcebergRowMutation.BindSqlMerge(
            Element(SqlPlanner.ParseMergeClause("t.id=s.id " + actions, "t", "s")), target ?? Target, source ?? Source, maxValueBytes);

    private static JsonElement Element(JsonNode node) => JsonSerializer.SerializeToElement(node);

    private static ResourceAccount Memory(long limit = 1 << 20) => new(new ResourceBudget(limit, "test memory"), "SQL MERGE test");

    private static RecordBatch Batch(IcebergRowMutation.BoundSqlMerge bound, params object?[][] rows) =>
        new(bound.JoinedSchema, Enumerable.Range(0, bound.JoinedSchema.FieldsList.Count).Select(column =>
            ArrowValues.Build(bound.JoinedSchema.GetFieldByIndex(column).DataType, rows.Select(row => row[column]))), rows.Length);
}
