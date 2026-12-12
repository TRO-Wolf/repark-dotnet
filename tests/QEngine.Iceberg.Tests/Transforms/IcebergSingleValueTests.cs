using System.Numerics;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Transforms;

public sealed class IcebergSingleValueTests
{
    [Fact]
    public void PreservesSignedZeroAndCanonicalizesNan()
    {
        Assert.Equal("00000080", Convert.ToHexStringLower(IcebergSingleValue.Encode("float", -0.0f)));
        Assert.Equal("0000000000000080", Convert.ToHexStringLower(IcebergSingleValue.Encode("double", -0.0)));
        Assert.Equal("0000c07f", Convert.ToHexStringLower(IcebergSingleValue.Encode("float", float.NaN)));
        Assert.Equal("000000000000f87f", Convert.ToHexStringLower(IcebergSingleValue.Encode("double", double.NaN)));
        Assert.True(float.IsNaN(Assert.IsType<float>(IcebergSingleValue.Decode("float", Convert.FromHexString("0000c07f")))));
        Assert.True(double.IsNaN(Assert.IsType<double>(IcebergSingleValue.Decode("double", Convert.FromHexString("000000000000f87f")))));
    }

    [Fact]
    public void SupportsAll38DecimalDigitsAndRequiresExactScale()
    {
        var exact = IcebergDecimal.Parse("12345678901234567890123456789.123456789");
        Assert.Equal(38, BigInteger.Abs(exact.UnscaledValue).ToString().Length);
        Assert.Equal(9, exact.Scale);
        Assert.Equal(exact, IcebergSingleValue.Decode("decimal(38,9)", IcebergSingleValue.Encode("decimal(38,9)", exact)));
        Assert.Equal("-0.01", new IcebergDecimal(-1, 2).ToString());
        Assert.Equal("0.00", new IcebergDecimal(0, 2).ToString());
        Assert.Throws<ArgumentException>(() => IcebergSingleValue.Encode("decimal(9,2)", IcebergDecimal.Parse("14.2")));
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergSingleValue.Encode("decimal(3,2)", IcebergDecimal.Parse("14.20")));
        Assert.Equal(new IcebergDecimal(1420, 2), IcebergSingleValue.Decode("decimal(9,2)", IcebergSingleValue.Encode("decimal(9,2)", 14.20m)));
        Assert.Throws<FormatException>(() => IcebergDecimal.Parse("12.2.3"));
        Assert.Throws<ArgumentOutOfRangeException>(() => new IcebergDecimal(1, -1));
    }

    [Fact]
    public void RejectsInvalidEncodingsAndWrongValueRepresentations()
    {
        foreach (var type in new[] { "int", "long", "float", "double", "date", "timestamp", "time", "uuid", "boolean", "fixed[3]", "decimal(9,2)" })
            Assert.Throws<InvalidDataException>(() => IcebergSingleValue.Decode(type, ReadOnlySpan<byte>.Empty));
        Assert.Throws<InvalidDataException>(() => IcebergSingleValue.Decode("string", new byte[] { 0xff }));
        Assert.Throws<ArgumentException>(() => IcebergSingleValue.Encode("fixed[3]", new byte[2]));
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergSingleValue.Encode("time", -1L));
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergSingleValue.Encode("time", 86_400_000_000L));
        Assert.Throws<ArgumentException>(() => IcebergSingleValue.Encode("timestamp", DateTime.UtcNow));
        Assert.Throws<ArgumentException>(() => IcebergSingleValue.Encode("uuid", "12345678-1234-4321-8765-123456789abc"));
        Assert.Throws<ArgumentException>(() => IcebergSingleValue.Encode("float", 1.0));
        Assert.Throws<ArgumentNullException>(() => IcebergSingleValue.Encode("int", null!));
    }

    [Fact]
    public void CopiesBinaryBuffersAndDistinguishesLocalAndUtcTimestampTypes()
    {
        var input = new byte[] { 1, 2, 3 };
        var encoded = IcebergSingleValue.Encode("binary", input);
        input[0] = 255;
        Assert.Equal(new byte[] { 1, 2, 3 }, encoded);
        var decoded = Assert.IsType<byte[]>(IcebergSingleValue.Decode("binary", encoded));
        encoded[0] = 255;
        Assert.Equal(new byte[] { 1, 2, 3 }, decoded);
        Assert.Equal(IcebergSingleValue.Encode("timestamp", -1L), IcebergSingleValue.Encode("timestamptz", -1L));
        Assert.Equal("", IcebergSingleValue.Decode("string", ReadOnlySpan<byte>.Empty));
        Assert.Empty(Assert.IsType<byte[]>(IcebergSingleValue.Decode("binary", ReadOnlySpan<byte>.Empty)));
        Assert.True(Assert.IsType<bool>(IcebergSingleValue.Decode("boolean", new byte[] { 2 })));
    }
}
