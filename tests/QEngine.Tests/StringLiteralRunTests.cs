using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class StringLiteralRunTests
{
    [Theory]
    [InlineData("")]
    [InlineData("SYNTH")]
    [InlineData("R")]
    [InlineData("é😀\0")]
    public void ConstantRunsMatchScalarThroughSlicesTailsNullsAndChangedBoundaries(string literal)
    {
        var schema = new Schema([new Field("s", StringType.Default, true)], null);
        var strings = new StringArray.Builder();
        strings.Append("outside-prefix");
        for (int row = 0; row < 257; row++) strings.Append(literal);
        strings.Append("outside-suffix");
        using var owner = new BatchOwner(new RecordBatch(schema, [strings.Build()], 259));
        foreach (int length in new[] { 1, 31, 63, 64, 65, 128, 257 })
        {
            using var batch = owner.Slice(1, length);
            Compare(batch, literal);
        }
        // The concatenated bytes remain identical, but the adjacent values do
        // not match the literal. A byte-only run check would select both rows.
        if (literal.Length > 0)
        {
            var moved = new StringArray.Builder();
            for (int row = 0; row < 257; row++)
                moved.Append(row == 32 ? "" : row == 33 ? literal + literal : literal);
            using var batch = new RecordBatch(schema, [moved.Build()], 257);
            Compare(batch, literal);
        }
        var changed = new StringArray.Builder();
        for (int row = 0; row < 257; row++)
            if (row == 64) changed.AppendNull();
            else if (row == 128) changed.Append(Encoding.UTF8.GetBytes(literal).Concat(new byte[] { 0xff }).ToArray());
            else changed.Append(literal);
        using var nullable = new RecordBatch(schema, [changed.Build()], 257);
        Compare(nullable, literal);
    }

    [Fact]
    public void MixedByteFlagsMatchScalarAcrossMasksAndNonzeroOffsets()
    {
        var schema = new Schema([new Field("s", StringType.Default, false)], null);
        var strings = new StringArray.Builder().Append("prefix");
        for (int i = 0; i < 193; i++)
            strings.Append(new byte[] { i % 7 == 2 ? (byte)0xff : i % 3 == 0 ? (byte)'R' : (byte)'A' });
        using var owner = new BatchOwner(new RecordBatch(schema, [strings.Build()], 194));
        using var batch = owner.Slice(1, 193);
        Compare(batch, "R");
        Compare(batch, "A");
        Compare(batch, "N");
    }

    [Fact]
    public void LongLiteralAndMalformedUtf8RetainExactByteSemantics()
    {
        var schema = new Schema([new Field("s", StringType.Default, false)], null);
        string literal = new('x', 129);
        var strings = new StringArray.Builder();
        for (int i = 0; i < 129; i++) strings.Append(i == 64 ? new byte[] { 0xff } : Encoding.UTF8.GetBytes(literal));
        using var batch = new RecordBatch(schema, [strings.Build()], 129);
        Compare(batch, literal);
        Compare(batch, "�");
    }

    private static void Compare(RecordBatch batch, string literal)
    {
        foreach (string op in new[] { "eq", "ne" })
        {
            var predicate = JsonSerializer.SerializeToElement(new { op, left = new { col = "s" }, right = new { lit = literal } });
            var fast = FilterKernel.Bind(predicate, batch.Schema, true);
            var scalar = FilterKernel.Bind(predicate, batch.Schema, false);
            var relation = new Relation(batch.Schema, Read);
            foreach (var output in QueryResources.Execute(relation, new(), default, null)) output.Dispose();

            IEnumerable<RecordBatch> Read(CancellationToken token)
            {
                var expected = new int[batch.Length];
                var actual = new int[batch.Length];
                int expectedCount = scalar(batch, expected, token);
                int actualCount = fast(batch, actual, token);
                Assert.Equal(expected[..expectedCount], actual[..actualCount]);
                yield break;
            }
        }
    }
}
