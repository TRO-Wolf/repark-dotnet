using System.Globalization;
using System.Text.Json;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Transforms;

public sealed class IcebergTransformTests
{
    public static IEnumerable<object[]> JavaVectors()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "transforms", "expected.json");
        using var document = JsonDocument.Parse(File.ReadAllBytes(path));
        foreach (var vector in document.RootElement.GetProperty("vectors").EnumerateArray())
            yield return new object[] { vector.GetRawText() };
    }

    [Theory]
    [MemberData(nameof(JavaVectors))]
    public void MatchesIndependentJavaVectors(string vectorJson)
    {
        using var document = JsonDocument.Parse(vectorJson);
        var vector = document.RootElement;
        var type = vector.GetProperty("type").GetString()!;
        var value = ReadValue(type, vector.GetProperty("input"));
        var operation = vector.GetProperty("operation").GetString()!;
        var expected = vector.GetProperty("result");
        var parameterJson = vector.GetProperty("parameter");
        var parameter = parameterJson.ValueKind == JsonValueKind.Null ? (int?)null : parameterJson.GetInt32();

        object? actual = operation switch
        {
            "encode" => IcebergSingleValue.Encode(type, value!),
            "hash" => IcebergTransforms.BucketHash(type, value!),
            "bucket" => IcebergTransforms.Bucket(type, value, parameter!.Value),
            "truncate" => IcebergTransforms.Truncate(type, value, parameter!.Value),
            _ => IcebergTransforms.Apply(operation, type, value)
        };
        if (expected.ValueKind == JsonValueKind.Null) Assert.Null(actual);
        else if (expected.ValueKind == JsonValueKind.Number) Assert.Equal(expected.GetInt32(), Assert.IsType<int>(actual));
        else
        {
            var text = actual switch
            {
                byte[] bytes => Convert.ToHexStringLower(bytes),
                IFormattable number => number.ToString(null, CultureInfo.InvariantCulture),
                _ => actual?.ToString()
            };
            Assert.Equal(expected.GetString(), text);
        }
        if (operation == "encode")
        {
            var bytes = Assert.IsType<byte[]>(actual);
            var decoded = IcebergSingleValue.Decode(type, bytes);
            Assert.Equal(bytes, IcebergSingleValue.Encode(type, decoded));
        }
    }

    [Fact]
    public void MatchesPublishedHashVectorsAndPromotion()
    {
        Assert.Equal(2017239379, IcebergTransforms.BucketHash("int", 34));
        Assert.Equal(2017239379, IcebergTransforms.BucketHash("long", 34L));
        Assert.Equal(-500754589, IcebergTransforms.BucketHash("decimal(9,2)", IcebergDecimal.Parse("14.20")));
        Assert.Equal(1210000089, IcebergTransforms.BucketHash("string", "iceberg"));
        Assert.Equal(1488055340, IcebergTransforms.BucketHash("uuid", Guid.Parse("f79c3e09-677c-4bbd-a479-3f349cb785e7")));
        Assert.Equal(-188683207, IcebergTransforms.BucketHash("fixed[4]", new byte[] { 0, 1, 2, 3 }));
        Assert.Equal(-188683207, IcebergTransforms.BucketHash("binary", new byte[] { 0, 1, 2, 3 }));
    }

    [Fact]
    public void PropagatesNullWhileRejectingInvalidTransformContracts()
    {
        Assert.Null(IcebergTransforms.Bucket("long", null, 8));
        Assert.Null(IcebergTransforms.Truncate("string", null, 3));
        Assert.Null(IcebergTransforms.Year("timestamp", null));
        Assert.Null(IcebergTransforms.Apply("identity", "long", null));
        Assert.Null(IcebergTransforms.Apply("void", "long", 34L));
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergTransforms.Bucket("long", null, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => IcebergTransforms.Truncate("string", null, -1));
        Assert.Throws<NotSupportedException>(() => IcebergTransforms.Bucket("boolean", null, 4));
        Assert.Throws<NotSupportedException>(() => IcebergTransforms.Bucket("float", 1.0f, 4));
        Assert.Throws<NotSupportedException>(() => IcebergTransforms.Bucket("double", 1.0, 4));
        Assert.Throws<NotSupportedException>(() => IcebergTransforms.Truncate("date", null, 10));
        Assert.Throws<NotSupportedException>(() => IcebergTransforms.Truncate("fixed[3]", new byte[3], 2));
        Assert.Throws<NotSupportedException>(() => IcebergTransforms.Hour("date", 0));
        Assert.Throws<NotSupportedException>(() => IcebergTransforms.Day("long", 0L));
        Assert.Throws<NotSupportedException>(() => IcebergTransforms.Apply("future[4]", "long", null));
        Assert.Throws<NotSupportedException>(() => IcebergTransforms.Apply("identity", "timestamp_ns", null));
        Assert.Throws<ArgumentException>(() => IcebergTransforms.Bucket("int", 34L, 8));
    }

    [Fact]
    public void UsesCodePointsAndPositiveModulusForNegativeTruncation()
    {
        Assert.Equal("a😀", IcebergTransforms.Truncate("string", "a😀文z", 2));
        Assert.Equal("", IcebergTransforms.Truncate("string", "", 2));
        Assert.Equal(-10, IcebergTransforms.Truncate("int", -1, 10));
        Assert.Equal(-20L, IcebergTransforms.Truncate("long", -11L, 10));
        Assert.Equal(IcebergDecimal.Parse("-12.40"), IcebergTransforms.Truncate("decimal(9,2)", IcebergDecimal.Parse("-12.34"), 10));
        var bytes = new byte[] { 0, 1, 2, 3 };
        var truncated = Assert.IsType<byte[]>(IcebergTransforms.Truncate("binary", bytes, 2));
        Assert.Equal(new byte[] { 0, 1 }, truncated);
        truncated[0] = 255;
        Assert.Equal(0, bytes[0]);
    }

    [Fact]
    public void HandlesPreEpochTemporalValuesWithoutTimezoneConversion()
    {
        foreach (var type in new[] { "timestamp", "timestamptz" })
        {
            Assert.Equal(-1, IcebergTransforms.Year(type, -1L));
            Assert.Equal(-1, IcebergTransforms.Month(type, -1L));
            Assert.Equal(-1, IcebergTransforms.Day(type, -1L));
            Assert.Equal(-1, IcebergTransforms.Hour(type, -1L));
            Assert.Equal(-2, IcebergTransforms.Day(type, -86_400_000_001L));
            Assert.Equal(0, IcebergTransforms.Year(type, 0L));
        }
        Assert.Equal(-1, IcebergTransforms.Year("date", -1));
        Assert.Equal(-1, IcebergTransforms.Month("date", -1));
        Assert.Equal(-1, IcebergTransforms.Day("date", -1));
        // Leap day 2000-02-29 and dates outside the CLR DateTime year range remain valid Iceberg dates.
        Assert.Equal(30, IcebergTransforms.Year("date", 11016));
        Assert.Equal(361, IcebergTransforms.Month("date", 11016));
        Assert.True(IcebergTransforms.Year("date", int.MaxValue) > 5_000_000);
        Assert.True(IcebergTransforms.Year("date", int.MinValue) < -5_000_000);
    }

    [Fact]
    public void DispatchesParameterizedTransforms()
    {
        Assert.Equal(IcebergTransforms.Bucket("int", 34, 16), IcebergTransforms.Apply("bucket[16]", "int", 34));
        Assert.Equal(30, IcebergTransforms.Apply("truncate[10]", "int", 34));
        Assert.Equal("abc", IcebergTransforms.Apply("identity", "string", "abc"));
    }

    private static object? ReadValue(string typeName, JsonElement value)
    {
        if (value.ValueKind == JsonValueKind.Null) return null;
        var text = value.GetString()!;
        var type = IcebergPrimitiveType.Parse(typeName);
        if (type.Precision.HasValue) return IcebergDecimal.Parse(text);
        if (type.Length.HasValue) return Convert.FromHexString(text);
        return type.Name switch
        {
            "int" or "date" => int.Parse(text, CultureInfo.InvariantCulture),
            "long" or "time" or "timestamp" or "timestamptz" => long.Parse(text, CultureInfo.InvariantCulture),
            "float" => float.Parse(text, CultureInfo.InvariantCulture),
            "double" => double.Parse(text, CultureInfo.InvariantCulture),
            "boolean" => bool.Parse(text),
            "uuid" => Guid.Parse(text),
            "binary" => Convert.FromHexString(text),
            _ => text
        };
    }
}
