using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class StructColumnTests
{
    private static readonly StructType Child = new([new Field("name", StringType.Default, true)]);
    private static readonly StructType Parent = new([new Field("nested", Child, true), new Field("id", Int32Type.Default, true)]);

    private static StructArray Input() => StructColumns.Build(Parent,
    [
        new object?[] { new object?[] { "skip" }, 0 },
        null,
        new object?[] { null, null },
        new object?[] { new object?[] { null }, 3 },
        new object?[] { new object?[] { "α" }, 4 },
        new object?[] { new object?[] { "end" }, 5 }
    ]);

    [Fact]
    public void GatherPreservesEachLevelOfValidityAcrossSlicesAndRepeatedRows()
    {
        using var input = Input();
        using var window = (StructArray)ArrowArrayFactory.SliceShared(input, 1, 4);
        using var gathered = StructColumns.Gather(window, [3, 0, 1, 2, 3], default);
        Assert.Equal(1, gathered.NullCount);
        Assert.True(gathered.IsNull(1));
        Assert.True(gathered.IsValid(2));
        var nested = Assert.IsType<StructArray>(gathered.Fields[0]);
        Assert.True(nested.IsNull(2));
        Assert.True(nested.IsValid(3));
        var names = Assert.IsType<StringArray>(nested.Fields[0]);
        Assert.Null(names.GetString(3));
        Assert.Equal("α", names.GetString(0));
        Assert.Equal("α", names.GetString(4));
        Assert.Equal(4, Assert.IsType<Int32Array>(gathered.Fields[1]).GetValue(0));
        Assert.Equal(3, Assert.IsType<Int32Array>(gathered.Fields[1]).GetValue(3));
        using var empty = StructColumns.Gather(window, [], default);
        Assert.Equal(0, empty.Length);
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Assert.Throws<OperationCanceledException>(() => StructColumns.Gather(window, [0], cancelled.Token));
    }

    [Fact]
    public void ExtractingSlicedChildMasksPhysicalValuesHiddenByParentAndRetainsBytes()
    {
        var schema = new Schema([new Field("parent", Child, true)], null);
        var expression = JsonSerializer.SerializeToElement(new { op = "getField", arg = new { col = "parent" }, field = "name" });
        var bound = ScalarExpression.Bind(expression, schema);
        Assert.True(bound.Nullable);
        var project = bound.CompileProjection();
        using var result = ProjectWindow();
        Assert.Null(result.GetString(0));
        Assert.Equal("visible", result.GetString(1));
        Assert.Null(result.GetString(2));

        StringArray ProjectWindow()
        {
            var strings = new StringArray.Builder().Append("skip").Append("hidden").Append("visible").AppendNull().Build();
            using var parent = new StructArray(Child, 4, [strings], new ArrowBuffer(new byte[] { 0b1101 }), 1);
            using var batch = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(parent, 1, 3)], 3);
            var projected = Assert.IsType<StringArray>(project(batch, default));
            Assert.Equal(strings.ValueBuffer.Memory, projected.ValueBuffer.Memory);
            Assert.Equal("hidden", strings.GetString(1));
            return projected;
        }
    }

    [Fact]
    public void SchemaAndBudgetIncludeChildrenAndNestedStringBytes()
    {
        Assert.True(ArrowValues.SameType(Child, new StructType([new Field("name", StringType.Default, true)])));
        Assert.False(ArrowValues.SameType(Child, new StructType([new Field("name", StringType.Default, false)])));
        Assert.False(ArrowValues.SameType(Child, new StructType([new Field("other", StringType.Default, true)])));
        Assert.False(ArrowValues.SameType(Child, new StructType([new Field("name", Int64Type.Default, true)])));
        using var batch = new RecordBatch(new Schema([new Field("value", Parent, true)], null), [Input()], 6);
        for (int row = 0; row < batch.Length; row++)
        {
            object?[] materialized = [StructColumns.ReadPayload(batch.Column(0), row)];
            Assert.Equal(RetainedSize.Row(materialized), RetainedSize.Row(batch, row));
        }
        var state = new RetainedSize.BatchTracker();
        Assert.True(state.Add(batch) > 192L + 4 * 160L);
        Assert.Equal(0, state.Add(batch));
    }
}
