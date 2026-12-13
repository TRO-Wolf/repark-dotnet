using System.Text;
using Xunit;

namespace QEngine.Tests;

public sealed class Utf8ComparisonTests
{
    [Theory]
    [InlineData("")]
    [InlineData("Brand#")]
    [InlineData("A\0é𐀀\uE000")]
    [InlineData("A prefix crossing several vector boundaries before the first difference")]
    public void ScalarOrderingMatchesEncodedBytesAcrossPrefixBoundaries(string prefix)
    {
        // Include isolated surrogates. They encode as U+FFFD and can also
        // complete a pair when two neighboring fragments are combined.
        string[] fragments =
        [
            "", "\0", "a", "é", "\uD7FF", "\uD800", "\uDBFF", "\uDC00", "\uDFFF",
            "\uE000", "\uFFFD", "\uFFFF", "𐀀", "𐀁", "😀", "\U0010FFFF"
        ];
        var samples = (from a in fragments
                       from b in fragments
                       select prefix + a + b).Distinct(StringComparer.Ordinal)
            .Select(text => (Text: text, Bytes: Encoding.UTF8.GetBytes(text))).ToArray();

        foreach (var left in samples)
        foreach (var right in samples)
        {
            int expected = left.Bytes.AsSpan().SequenceCompareTo(right.Bytes);
            Assert.Equal(Math.Sign(expected), Math.Sign(ArrowValues.CompareUtf8(left.Text, right.Text)));
        }
    }
}
