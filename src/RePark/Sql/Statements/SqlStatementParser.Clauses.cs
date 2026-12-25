using System.Globalization;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

public static partial class SqlStatementParser
{
    [GeneratedRegex(@"^(bucket|truncate)\[([1-9][0-9]{0,9})\]$", RegexOptions.CultureInvariant)]
    private static partial Regex ParameterizedTransform();

    private static readonly Dictionary<string, string> IcebergPrimitives = new(StringComparer.Ordinal)
    {
        ["INT"] = "int", ["INTEGER"] = "int", ["BIGINT"] = "long", ["LONG"] = "long",
        ["FLOAT"] = "float", ["REAL"] = "float", ["DOUBLE"] = "double",
        ["BOOLEAN"] = "boolean", ["BOOL"] = "boolean", ["STRING"] = "string", ["BINARY"] = "binary",
        ["DATE"] = "date",
        // TIMESTAMP follows the facade's UTC TimestampType; TIMESTAMP_NTZ follows
        // TimestampNTZType. Iceberg spells those timestamptz and timestamp.
        ["TIMESTAMP"] = "timestamptz", ["TIMESTAMP_LTZ"] = "timestamptz", ["TIMESTAMP_NTZ"] = "timestamp",
    };

    /// <summary>A primitive type for ALTER TABLE, spelled as an Iceberg type string.</summary>
    private static string PrimitiveType(SqlStatementCursor c)
    {
        var token = c.Current;
        if (token.Kind != "word")
            throw SqlStatementException.Invalid($"Expected a primitive Spark type at SQL offset {token.Offset}");
        c.Index++;
        string name = token.Text.ToUpperInvariant();
        if (name is "DECIMAL" or "DEC" or "NUMERIC")
        {
            var (precision, scale) = DecimalArguments(c);
            return $"decimal({precision},{scale})";
        }
        return IcebergPrimitives.TryGetValue(name, out var type)
            ? type
            : throw SqlStatementException.Unsupported($"Unsupported primitive Spark type {SqlStatementLexer.Repr(token.Text)}");
    }

    private static (long Precision, long Scale) DecimalArguments(SqlStatementCursor c)
    {
        long precision = 10, scale = 0;
        if (c.Take("("))
        {
            precision = c.UnsignedInteger();
            if (c.Take(",")) scale = c.UnsignedInteger();
            c.Expect(")");
        }
        if (precision is < 1 or > 38 || scale < 0 || scale > precision)
            throw SqlStatementException.Invalid("DECIMAL requires 1 <= precision <= 38 and 0 <= scale <= precision");
        return (precision, scale);
    }

    /// <summary>CREATE TABLE (name type [NOT NULL] [COMMENT '...'], ...) as an Arrow schema with Iceberg metadata.</summary>
    private static Schema ColumnDefinitions(SqlStatementCursor c)
    {
        c.Expect("(");
        var fields = new List<Field>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        while (true)
        {
            string name = c.Identifier();
            if (!seen.Add(name))
                throw SqlStatementException.Invalid($"Duplicate column {SqlStatementLexer.Repr(name)} in CREATE TABLE");
            fields.Add(FieldDefinition(c, name));
            if (!c.Take(",")) break;
        }
        c.Expect(")");
        return new Schema(fields, null);
    }

    private static Field FieldDefinition(SqlStatementCursor c, string name)
    {
        var (type, metadata) = SparkType(c);
        bool nullable = true;
        if (c.Take("NOT"))
        {
            c.Expect("NULL");
            nullable = false;
        }
        else c.Take("NULL");
        var meta = new Dictionary<string, string>(metadata, StringComparer.Ordinal);
        if (c.Take("COMMENT")) meta["comment"] = c.StringLiteral();
        return new Field(name, type, nullable, meta.Count == 0 ? null : meta);
    }

    /// <summary>A Spark DDL type, including ARRAY, MAP, STRUCT, UUID, FIXED, VARIANT and nanosecond timestamps.</summary>
    private static (IArrowType Type, IReadOnlyDictionary<string, string> Metadata) SparkType(SqlStatementCursor c)
    {
        var none = new Dictionary<string, string>(StringComparer.Ordinal);
        var token = c.Current;
        if (token.Kind != "word")
            throw SqlStatementException.Invalid($"Expected a Spark SQL type at SQL offset {token.Offset}");
        c.Index++;
        string name = token.Text.ToUpperInvariant();
        switch (name)
        {
            case "ARRAY":
            {
                c.Expect("<");
                var (element, elementMeta) = SparkType(c);
                c.Expect(">");
                return (new ListType(new Field("element", element, true, elementMeta.Count == 0 ? null : elementMeta)), none);
            }
            case "MAP":
            {
                c.Expect("<");
                var (key, _) = SparkType(c);
                c.Expect(",");
                var (value, valueMeta) = SparkType(c);
                c.Expect(">");
                return (new MapType(new Field("key", key, false),
                    new Field("value", value, true, valueMeta.Count == 0 ? null : valueMeta)), none);
            }
            case "STRUCT":
            {
                c.Expect("<");
                var fields = new List<Field>();
                var seen = new HashSet<string>(StringComparer.Ordinal);
                if (!c.AtSymbol(">"))
                {
                    while (true)
                    {
                        string fieldName = c.Identifier();
                        if (!seen.Add(fieldName))
                            throw SqlStatementException.Invalid($"Duplicate STRUCT field {SqlStatementLexer.Repr(fieldName)}");
                        c.Take(":");
                        fields.Add(FieldDefinition(c, fieldName));
                        if (!c.Take(",")) break;
                    }
                }
                c.Expect(">");
                return (new StructType(fields), none);
            }
            case "DECIMAL" or "DEC" or "NUMERIC":
            {
                var (precision, scale) = DecimalArguments(c);
                return (new Decimal128Type((int)precision, (int)scale), none);
            }
            case "VARCHAR" or "CHAR":
                if (c.Take("("))
                {
                    if (c.UnsignedInteger() <= 0)
                        throw SqlStatementException.Invalid($"{name} length must be positive");
                    c.Expect(")");
                }
                return (StringType.Default, none);
            case "UUID":
                return (new FixedSizeBinaryType(16), new Dictionary<string, string> { ["ICEBERG:type"] = "uuid" });
            case "FIXED":
            {
                long width;
                if (c.Take("("))
                {
                    width = c.UnsignedInteger();
                    c.Expect(")");
                }
                else if (c.Take("["))
                {
                    width = c.UnsignedInteger();
                    c.Expect("]");
                }
                else throw SqlStatementException.Invalid("FIXED requires a byte length, e.g. FIXED(16)");
                if (width is <= 0 or > int.MaxValue) throw SqlStatementException.Invalid("FIXED length must be positive");
                return (new FixedSizeBinaryType((int)width), none);
            }
            case "VARIANT":
                return (BinaryType.Default, new Dictionary<string, string> { ["ICEBERG:type"] = "variant" });
        }
        IArrowType? primitive = name switch
        {
            "TINYINT" or "BYTE" or "SMALLINT" or "SHORT" or "INT" or "INTEGER" => Int32Type.Default,
            "BIGINT" or "LONG" => Int64Type.Default,
            "FLOAT" or "REAL" => FloatType.Default,
            "DOUBLE" => DoubleType.Default,
            "BOOLEAN" or "BOOL" => BooleanType.Default,
            "STRING" => StringType.Default,
            "BINARY" => BinaryType.Default,
            "DATE" => Date32Type.Default,
            "TIMESTAMP" or "TIMESTAMP_LTZ" => new TimestampType(TimeUnit.Microsecond, "UTC"),
            "TIMESTAMP_NTZ" => new TimestampType(TimeUnit.Microsecond, (string?)null),
            "TIMESTAMP_NS" => new TimestampType(TimeUnit.Nanosecond, "UTC"),
            "TIMESTAMP_NTZ_NS" => new TimestampType(TimeUnit.Nanosecond, (string?)null),
            _ => null,
        };
        return primitive is null
            ? throw SqlStatementException.Unsupported($"Unsupported Spark SQL type {SqlStatementLexer.Repr(token.Text)}")
            : (primitive, none);
    }

    private static IReadOnlyList<SqlPartitionField> Partition(SqlStatementCursor c)
    {
        c.Expect("PARTITIONED");
        c.Expect("BY");
        c.Expect("(");
        var terms = new List<(string, string)>();
        while (true)
        {
            terms.Add(PartitionTerm(c));
            if (!c.Take(",")) break;
        }
        c.Expect(")");
        return PartitionFields(terms);
    }

    private static (string Source, string Transform) PartitionTerm(SqlStatementCursor c)
    {
        var token = c.Current;
        string source = c.Identifier();
        string transform = "identity";
        if (c.Take("("))
        {
            string function = token.Kind == "word" ? token.Text.ToLowerInvariant() : "";
            if (function is "bucket" or "truncate")
            {
                long width = c.UnsignedInteger();
                c.Expect(",");
                source = c.Identifier();
                transform = $"{function}[{width.ToString(CultureInfo.InvariantCulture)}]";
            }
            else if (function is "years" or "months" or "days" or "hours")
            {
                source = c.Identifier();
                transform = function[..^1];
            }
            else
                throw SqlStatementException.Unsupported($"Unsupported partition transform {SqlStatementLexer.Repr(token.Text)}");
            c.Expect(")");
        }
        if (source.Contains('.'))
            throw SqlStatementException.Invalid("SQL partition sources require a top-level column without literal dots");
        return (source, transform);
    }

    /// <summary>Validate a declaration and name its fields. The host resolves field IDs and checks source types.</summary>
    internal static IReadOnlyList<SqlPartitionField> PartitionFields(IEnumerable<(string Source, string Transform)> columns)
    {
        var fields = new List<SqlPartitionField>();
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (source, transform) in columns)
        {
            if (fields.Count >= 1024) throw SqlStatementException.Invalid("Provide between 1 and 1024 partition fields");
            if (source.Length == 0 || source.Trim() != source || source.Any(char.IsControl))
                throw SqlStatementException.Invalid(
                    "Expected a nonempty partition source without surrounding whitespace or controls");
            if (transform is not ("identity" or "year" or "month" or "day" or "hour"))
            {
                var match = ParameterizedTransform().Match(transform);
                if (!match.Success || long.Parse(match.Groups[2].Value, CultureInfo.InvariantCulture) >= 1L << 31)
                    throw SqlStatementException.Invalid("Expected a partition transform with a positive 32-bit width");
            }
            string suffix = transform.StartsWith("truncate[", StringComparison.Ordinal) ? "trunc" : transform.Split('[')[0];
            string name = transform == "identity" ? source : $"{source}_{suffix}";
            if (!names.Add(name))
                throw SqlStatementException.Invalid($"Duplicate partition field name {SqlStatementLexer.Repr(name)}");
            fields.Add(new(name, source, transform));
        }
        if (fields.Count == 0) throw SqlStatementException.Invalid("Provide between 1 and 1024 partition fields");
        return fields;
    }

    /// <summary>[LOCAL|GLOBAL] ORDERED BY col [ASC|DESC] [NULLS FIRST|LAST], ... or UNORDERED.</summary>
    private static IReadOnlyList<SqlSortField> WriteOrder(SqlStatementCursor c)
    {
        if (c.Take("UNORDERED")) return [];
        if (!c.Take("LOCAL")) c.Take("GLOBAL");
        c.Expect("ORDERED");
        c.Expect("BY");
        bool wrapped = c.Take("(");
        var fields = new List<SqlSortField>();
        while (true)
        {
            string column = c.Identifier();
            string direction = "asc";
            if (c.Take("ASC")) direction = "asc";
            else if (c.Take("DESC")) direction = "desc";
            string nullOrder = direction == "asc" ? "nulls-first" : "nulls-last";
            if (c.Take("NULLS"))
            {
                if (c.Take("FIRST")) nullOrder = "nulls-first";
                else
                {
                    c.Expect("LAST");
                    nullOrder = "nulls-last";
                }
            }
            fields.Add(new(column, direction, nullOrder));
            if (!c.Take(",")) break;
        }
        if (wrapped) c.Expect(")");
        return fields;
    }

    private static long DurationMs(long amount, string unit) => unit.ToUpperInvariant() switch
    {
        "DAY" or "DAYS" => checked(amount * 86_400_000),
        "HOUR" or "HOURS" => checked(amount * 3_600_000),
        "MINUTE" or "MINUTES" => checked(amount * 60_000),
        "SECOND" or "SECONDS" => checked(amount * 1_000),
        _ => throw SqlStatementException.Invalid($"Unsupported retention duration unit {SqlStatementLexer.Repr(unit)}"),
    };

    private static SqlRefRetention? RefRetention(SqlStatementCursor c, bool branch)
    {
        long? maxRefAge = null;
        int? minSnapshots = null;
        long? maxSnapshotAge = null;
        if (c.Take("RETAIN"))
        {
            long amount = c.UnsignedInteger();
            maxRefAge = DurationMs(amount, c.Identifier());
        }
        if (branch && c.Take("WITH"))
        {
            c.Expect("SNAPSHOT");
            c.Expect("RETENTION");
            long first = c.UnsignedInteger();
            string firstUnit = c.Identifier().ToUpperInvariant();
            if (firstUnit is "SNAPSHOT" or "SNAPSHOTS")
            {
                minSnapshots = checked((int)first);
                if (c.Current.Kind == "number")
                {
                    long second = c.UnsignedInteger();
                    maxSnapshotAge = DurationMs(second, c.Identifier());
                }
            }
            else maxSnapshotAge = DurationMs(first, firstUnit);
        }
        return maxRefAge is null && minSnapshots is null && maxSnapshotAge is null
            ? null
            : new SqlRefRetention(maxRefAge, minSnapshots, maxSnapshotAge);
    }

    private static SqlCallValue CallValue(SqlStatementCursor c)
    {
        var token = c.Current;
        if (token.Kind == "string") return new(SqlCallValueKind.String, Text: c.StringLiteral());
        if (token.Kind == "word")
        {
            switch (token.Text.ToUpperInvariant())
            {
                case "TIMESTAMP":
                    c.Index++;
                    return new(SqlCallValueKind.Timestamp, Integer: IsoToEpochMs(c.StringLiteral()));
                case "NULL":
                    c.Index++;
                    return new(SqlCallValueKind.Null);
                case "TRUE" or "FALSE":
                    c.Index++;
                    return new(SqlCallValueKind.Boolean, Boolean: token.Text.ToUpperInvariant() == "TRUE");
            }
        }
        if (token is { Kind: "symbol", Text: "+" or "-" })
        {
            c.Index++;
            long magnitude = c.UnsignedInteger();
            return new(SqlCallValueKind.Integer, Integer: token.Text == "-" ? -magnitude : magnitude);
        }
        if (token.Kind == "number")
        {
            c.Index++;
            return NumberValue(token);
        }
        throw SqlStatementException.Invalid($"Unsupported CALL argument literal at SQL offset {token.Offset}");
    }

    private static SqlCallValue NumberValue(SqlStatementToken token)
    {
        if (token.Text.All(char.IsAsciiDigit))
        {
            return long.TryParse(token.Text, NumberStyles.None, CultureInfo.InvariantCulture, out long integer)
                ? new(SqlCallValueKind.Integer, Integer: integer)
                : throw SqlStatementException.Invalid($"Integer literal {token.Text} exceeds 64 bits");
        }
        return double.TryParse(token.Text, NumberStyles.Float, CultureInfo.InvariantCulture, out double value)
            ? new(SqlCallValueKind.Float, Float: value)
            : throw SqlStatementException.Invalid($"could not convert string to float: {SqlStatementLexer.Repr(token.Text)}");
    }

    /// <summary>An ISO-8601 timestamp or integer epoch milliseconds. A missing offset means UTC.</summary>
    public static long IsoToEpochMs(string text)
    {
        string trimmed = text.Trim();
        string digits = trimmed.StartsWith('-') ? trimmed.TrimStart('-') : trimmed;
        if (digits.Length > 0 && digits.All(char.IsAsciiDigit))
        {
            return long.TryParse(trimmed, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long ms)
                ? ms
                : throw SqlStatementException.Invalid($"Invalid epoch milliseconds: {SqlStatementLexer.Repr(text)}");
        }
        string normalized = trimmed.Replace(' ', 'T');
        if (normalized.EndsWith('Z') || normalized.EndsWith('z')) normalized = normalized[..^1] + "+00:00";
        // ISO-8601 only, as datetime.fromisoformat accepted. A culture-aware parse would also read
        // "10:00" as today and "1/2/2024" in US order, and these values bound snapshot expiry.
        if (!DateTimeOffset.TryParseExact(normalized, IsoFormats, CultureInfo.InvariantCulture,
                DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var parsed))
            throw SqlStatementException.Invalid($"Invalid isoformat string: {SqlStatementLexer.Repr(text)}");
        return parsed.ToUnixTimeMilliseconds();
    }

    /// <summary>A date, optionally with hours, minutes, seconds and 1-7 fractional digits, and then an optional ±hh:mm offset.</summary>
    private static readonly string[] IsoFormats = BuildIsoFormats();

    private static string[] BuildIsoFormats()
    {
        var times = new List<string> { "", "'T'HH", "'T'HH:mm", "'T'HH:mm:ss" };
        for (int digits = 1; digits <= 7; digits++) times.Add("'T'HH:mm:ss." + new string('f', digits));
        var formats = new List<string> { "yyyy-MM-dd" };
        foreach (string time in times.Skip(1))
        {
            formats.Add("yyyy-MM-dd" + time);
            formats.Add("yyyy-MM-dd" + time + "zzz");
        }
        return [.. formats];
    }
}
