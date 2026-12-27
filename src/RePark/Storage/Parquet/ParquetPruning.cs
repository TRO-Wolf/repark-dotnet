using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;

namespace RePark;

internal static class ParquetPruning
{
    // Return a group-level "may match" predicate only for expressions that cannot
    // throw during residual evaluation. Min/max describe the non-null population.
    internal static Func<RowGroupMetaData, bool>? Bind(JsonElement expr, Schema schema,
        IReadOnlyDictionary<string, int> physical, Schema? totalitySchema = null)
    {
        if (BindTree(expr, schema, physical, false) is { } exact) return exact;
        // A supported necessary conjunct can prune even when another total
        // conjunct has no footer implementation (or references a column absent from
        // an older evolved Parquet file). Throwing expressions retain full residual evaluation.
        if (!expr.TryGetProperty("op", out var op) || op.GetString() != "and") return null;
        try
        {
            FilterKernel.BindChecked(expr, totalitySchema ?? schema, true, out bool total);
            return total ? BindTree(expr, schema, physical, true) : null;
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or InvalidDataException)
        {
            return null;
        }
    }

    private static Func<RowGroupMetaData, bool>? BindTree(JsonElement expr, Schema schema,
        IReadOnlyDictionary<string, int> physical, bool partial)
    {
        if (expr.TryGetProperty("col", out _) || expr.TryGetProperty("lit", out _) ||
            !expr.TryGetProperty("op", out var operation)) return null;
        string? op = operation.GetString();
        if (op is "isnull" or "isnotnull" or "isNull" or "isNotNull")
            return BindNullCheck(op, expr, physical);
        if (op is "in" or "between")
        {
            if (IntegralPredicate.Bind(expr, schema) is { } predicate &&
                physical.TryGetValue(schema[predicate.Column].Name, out int column))
                return group => Bounds(group, column) is not { } bounds || predicate.MayMatch(bounds.Min, bounds.Max);
            return BindGeneralInOrBetween(op, expr, schema, physical);
        }
        if (!expr.TryGetProperty("left", out var left) || !expr.TryGetProperty("right", out var right)) return null;
        if (op is "and" or "or")
        {
            var a = BindTree(left, schema, physical, partial);
            var b = BindTree(right, schema, physical, partial);
            if (a is null || b is null) return partial && op == "and" ? a ?? b : null;
            return op == "and" ? group => a(group) && b(group) : group => a(group) || b(group);
        }
        if (op is "startsWith" or "like")
            return BindStringPrefix(op, expr, left, right, schema, physical);

        if (Comparison(op, left, right, schema, physical) is { } term)
            return BindIntegralComparison(term);
        return BindTypedComparison(op, left, right, schema, physical);
    }

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private static Func<RowGroupMetaData, bool>? BindNullCheck(string op, JsonElement expr,
        IReadOnlyDictionary<string, int> physical)
    {
        if (!expr.TryGetProperty("arg", out var arg) || arg.ValueKind != JsonValueKind.Object ||
            arg.GetPropertyCount() != 1 || !arg.TryGetProperty("col", out var colEl) ||
            colEl.GetString() is not { } colName || !physical.TryGetValue(colName, out int index))
            return null;
        bool isNull = op is "isnull" or "isNull";
        return isNull
            ? group =>
            {
                // ParquetSharp does not expose Thrift Statistics.has_null_count; a
                // missing optional null_count reports NullCount == 0. Only prune
                // IS NULL when the Parquet column descriptor itself is required.
                if (group.Schema.Column(index).MaxDefinitionLevel == 0)
                    return false;
                return true;
            }
            : group =>
            {
                if (group.NumRows <= 0) return false;
                if (group.Schema.Column(index).MaxDefinitionLevel == 0) return true;
                using var chunk = group.GetColumnChunkMetaData(index);
                if (!chunk.IsStatsSet) return true;
                using var stats = chunk.Statistics;
                if (stats is null || stats.NullCount + stats.NumValues != group.NumRows) return true;
                return stats.NullCount < group.NumRows;
            };
    }

    internal static bool TryExtractStringPrefix(string op, JsonElement expr, JsonElement right, out byte[] prefixBytes,
        out byte[]? exclusiveUpper)
    {
        prefixBytes = [];
        exclusiveUpper = null;
        if (right.ValueKind != JsonValueKind.Object || right.GetPropertyCount() != 1 ||
            !right.TryGetProperty("lit", out var lit) || lit.ValueKind != JsonValueKind.String)
            return false;
        string? raw;
        try { raw = lit.GetString(); }
        catch (InvalidOperationException) { return false; }
        if (raw is null || raw.Contains('\uFFFD'))
            return false;
        string prefix;
        if (op == "startsWith")
        {
            prefix = raw;
        }
        else if (op == "like")
        {
            if (expr.TryGetProperty("escape", out _)) return false;
            int wildcard = raw.AsSpan().IndexOfAny('%', '_', '\\');
            prefix = wildcard < 0 ? raw : raw[..wildcard];
        }
        else
        {
            return false;
        }
        if (prefix.Length == 0 || prefix.Length > 1024) return false;
        try
        {
            // Reject unpaired UTF-16 surrogates (UTF-16 StartsWith matches leading surrogates
            // of supplementary scalars, whereas UTF-8 replacement U+FFFD would break ordering).
            prefixBytes = StrictUtf8.GetBytes(prefix);
        }
        catch (EncoderFallbackException)
        {
            return false;
        }
        exclusiveUpper = NextBytePrefixUpper(prefixBytes);
        return true;
    }

    internal static byte[]? NextBytePrefixUpper(ReadOnlySpan<byte> prefix)
    {
        for (int i = prefix.Length - 1; i >= 0; i--)
        {
            if (prefix[i] < 0xFF)
            {
                var upper = new byte[i + 1];
                prefix[..(i + 1)].CopyTo(upper);
                upper[i] = (byte)(upper[i] + 1);
                return upper;
            }
        }
        return null;
    }

    private static Func<RowGroupMetaData, bool>? BindStringPrefix(string op, JsonElement expr, JsonElement left,
        JsonElement right, Schema schema, IReadOnlyDictionary<string, int> physical)
    {
        if (left.ValueKind != JsonValueKind.Object || left.GetPropertyCount() != 1 ||
            !left.TryGetProperty("col", out var colEl) || colEl.GetString() is not { } colName ||
            !physical.TryGetValue(colName, out int index) ||
            schema.GetFieldIndex(colName, StringComparer.Ordinal) < 0 ||
            schema.GetFieldByName(colName).DataType is not StringType)
            return null;
        if (!TryExtractStringPrefix(op, expr, right, out var prefixBytes, out var exclusiveUpper))
            return null;
        return group => ByteArrayPrefixMayMatch(group, index, prefixBytes, exclusiveUpper);
    }

    private static Func<RowGroupMetaData, bool> BindIntegralComparison(Term term) => group =>
    {
        if (Bounds(group, term.Index) is not { } bounds) return true;
        var (min, max) = bounds;
        long bound = term.Bound;
        return term.Op switch
        {
            "eq" => min <= bound && bound <= max,
            "ne" => min != bound || max != bound,
            "lt" => min < bound,
            "le" => min <= bound,
            "gt" => max > bound,
            "ge" => max >= bound,
            _ => true
        };
    };

    private static Func<RowGroupMetaData, bool>? BindGeneralInOrBetween(string op, JsonElement expr, Schema schema,
        IReadOnlyDictionary<string, int> physical)
    {
        if (!expr.TryGetProperty("arg", out var col) || !col.TryGetProperty("col", out _)) return null;
        if (op == "between" && expr.TryGetProperty("left", out var lo) && expr.TryGetProperty("right", out var hi))
        {
            var a = BindTypedComparison("ge", col, lo, schema, physical);
            var b = BindTypedComparison("le", col, hi, schema, physical);
            return a is not null && b is not null ? group => a(group) && b(group) : null;
        }
        if (op == "in" && expr.TryGetProperty("args", out var args) && args.ValueKind == JsonValueKind.Array &&
            args.GetArrayLength() <= 256)
        {
            var checks = new List<Func<RowGroupMetaData, bool>>();
            foreach (var item in args.EnumerateArray())
            {
                if (item.TryGetProperty("lit", out var lv) && lv.ValueKind == JsonValueKind.Null) continue;
                var eq = BindTypedComparison("eq", col, item, schema, physical);
                if (eq is null) return null;
                checks.Add(eq);
            }
            if (checks.Count == 0) return _ => false;
            return group => checks.Any(c => c(group));
        }
        return null;
    }

    private static Func<RowGroupMetaData, bool>? BindTypedComparison(string? op, JsonElement left, JsonElement right,
        Schema schema, IReadOnlyDictionary<string, int> physical)
    {
        if (op is not ("eq" or "ne" or "lt" or "le" or "gt" or "ge")) return null;
        if (!left.TryGetProperty("col", out var column))
        {
            if (!right.TryGetProperty("col", out column)) return null;
            (left, right) = (right, left);
            op = op switch { "lt" => "gt", "le" => "ge", "gt" => "lt", "ge" => "le", _ => op };
        }
        string? name = column.GetString();
        if (left.GetPropertyCount() != 1 || name is null || !physical.TryGetValue(name, out int index))
            return null;
        if (schema.GetFieldIndex(name, StringComparer.Ordinal) < 0) return null;
        var type = schema.GetFieldByName(name).DataType;

        if (type is FloatType or DoubleType && TryParseFloatingExpr(right, out double dTarget))
        {
            // Parquet row-group min/max exclude NaN and do not store NaN counts. Under Spark total
            // float ordering (NaN > +Infinity > finite), NaN satisfies >, >=, and != against any
            // finite literal, so only =, <, and <= can safely prune row groups without NaN counts.
            if (op is not ("eq" or "lt" or "le")) return null;
            return group =>
            {
                using var chunk = group.GetColumnChunkMetaData(index);
                if (!chunk.IsStatsSet) return true;
                using var stats = chunk.Statistics;
                if (stats is null || !stats.HasMinMax) return true;
                double min, max;
                if (stats is Statistics<float> sf) { min = sf.Min; max = sf.Max; }
                else if (stats is Statistics<double> sd) { min = sd.Min; max = sd.Max; }
                else return true;
                if (double.IsNaN(min) || double.IsNaN(max) || min > max) return true;
                return EvalComparable(op, min.CompareTo(dTarget), max.CompareTo(dTarget));
            };
        }
        if (right.GetPropertyCount() != 1 || !right.TryGetProperty("lit", out var literal)) return null;

        if (type is BooleanType && literal.ValueKind is JsonValueKind.True or JsonValueKind.False)
        {
            bool target = literal.GetBoolean();
            return group =>
            {
                using var chunk = group.GetColumnChunkMetaData(index);
                if (!chunk.IsStatsSet) return true;
                using var stats = chunk.Statistics;
                if (stats is not Statistics<bool> s || !s.HasMinMax || s.Min.CompareTo(s.Max) > 0) return true;
                return EvalComparable(op, s.Min.CompareTo(target), s.Max.CompareTo(target));
            };
        }
        if (type is StringType && literal.ValueKind == JsonValueKind.String && literal.GetString() is { } sTarget)
        {
            byte[] targetBytes = System.Text.Encoding.UTF8.GetBytes(sTarget);
            return group => ByteArrayBoundsMayMatch(group, index, op, targetBytes);
        }
        if ((type is BinaryType || type is FixedSizeBinaryType and not Decimal128Type) && TryParseBinaryLiteral(literal, out byte[]? binTarget))
        {
            return group => ByteArrayBoundsMayMatch(group, index, op, binTarget!);
        }
        if (type is Decimal128Type decType && TryParseDecimalLiteral(literal, decType, out BigInteger decTarget))
        {
            return group =>
            {
                if (DecimalBounds(group, index) is not { } bounds) return true;
                return EvalComparable(op, bounds.Min.CompareTo(decTarget), bounds.Max.CompareTo(decTarget));
            };
        }
        return null;
    }

    private static unsafe bool ByteArrayBoundsMayMatch(RowGroupMetaData group, int index, string op, byte[] target)
    {
        var descriptor = group.Schema.Column(index);
        if (descriptor.SortOrder != SortOrder.Unsigned) return true;
        using var chunk = group.GetColumnChunkMetaData(index);
        if (!chunk.IsStatsSet) return true;
        using var stats = chunk.Statistics;
        if (stats is Statistics<ByteArray> s && s.HasMinMax)
        {
            var minVal = s.Min;
            var maxVal = s.Max;
            var minSpan = minVal.Pointer == IntPtr.Zero ? ReadOnlySpan<byte>.Empty : new ReadOnlySpan<byte>((void*)minVal.Pointer, minVal.Length);
            var maxSpan = maxVal.Pointer == IntPtr.Zero ? ReadOnlySpan<byte>.Empty : new ReadOnlySpan<byte>((void*)maxVal.Pointer, maxVal.Length);
            if (minSpan.SequenceCompareTo(maxSpan) > 0) return true;
            return EvalComparable(op, minSpan.SequenceCompareTo(target), maxSpan.SequenceCompareTo(target));
        }
        if (stats is Statistics<FixedLenByteArray> flba && flba.HasMinMax)
        {
            int width = descriptor.TypeLength;
            if (width <= 0 || flba.Min.Pointer == IntPtr.Zero || flba.Max.Pointer == IntPtr.Zero) return true;
            var minSpan = new ReadOnlySpan<byte>((void*)flba.Min.Pointer, width);
            var maxSpan = new ReadOnlySpan<byte>((void*)flba.Max.Pointer, width);
            if (minSpan.SequenceCompareTo(maxSpan) > 0) return true;
            return EvalComparable(op, minSpan.SequenceCompareTo(target), maxSpan.SequenceCompareTo(target));
        }
        return true;
    }

    private static unsafe bool ByteArrayPrefixMayMatch(RowGroupMetaData group, int index, byte[] prefix, byte[]? exclusiveUpper)
    {
        if (group.Schema.Column(index).SortOrder != SortOrder.Unsigned) return true;
        using var chunk = group.GetColumnChunkMetaData(index);
        if (!chunk.IsStatsSet) return true;
        using var stats = chunk.Statistics;
        if (stats is null) return true;
        if (stats.NullCount + stats.NumValues == group.NumRows && stats.NullCount == group.NumRows)
            return false;
        if (stats is not Statistics<ByteArray> s || !s.HasMinMax) return true;
        var minVal = s.Min;
        var maxVal = s.Max;
        var minSpan = minVal.Pointer == IntPtr.Zero ? ReadOnlySpan<byte>.Empty : new ReadOnlySpan<byte>((void*)minVal.Pointer, minVal.Length);
        var maxSpan = maxVal.Pointer == IntPtr.Zero ? ReadOnlySpan<byte>.Empty : new ReadOnlySpan<byte>((void*)maxVal.Pointer, maxVal.Length);
        if (minSpan.SequenceCompareTo(maxSpan) > 0) return true;
        if (maxSpan.SequenceCompareTo(prefix) < 0) return false;
        if (exclusiveUpper is not null && minSpan.SequenceCompareTo(exclusiveUpper) >= 0) return false;
        return true;
    }

    private static unsafe (BigInteger Min, BigInteger Max)? DecimalBounds(RowGroupMetaData group, int index)
    {
        using var chunk = group.GetColumnChunkMetaData(index);
        if (!chunk.IsStatsSet) return null;
        using var stats = chunk.Statistics;
        if (stats is null || !stats.HasMinMax) return null;
        BigInteger min, max;
        switch (stats)
        {
            case Statistics<FixedLenByteArray> flba:
                int width = group.Schema.Column(index).TypeLength;
                if (width <= 0 || flba.Min.Pointer == IntPtr.Zero || flba.Max.Pointer == IntPtr.Zero) return null;
                min = new BigInteger(new ReadOnlySpan<byte>((void*)flba.Min.Pointer, width), isUnsigned: false, isBigEndian: true);
                max = new BigInteger(new ReadOnlySpan<byte>((void*)flba.Max.Pointer, width), isUnsigned: false, isBigEndian: true);
                break;
            case Statistics<ByteArray> ba:
                if (ba.Min.Length <= 0 || ba.Max.Length <= 0 || ba.Min.Pointer == IntPtr.Zero || ba.Max.Pointer == IntPtr.Zero) return null;
                min = new BigInteger(new ReadOnlySpan<byte>((void*)ba.Min.Pointer, ba.Min.Length), isUnsigned: false, isBigEndian: true);
                max = new BigInteger(new ReadOnlySpan<byte>((void*)ba.Max.Pointer, ba.Max.Length), isUnsigned: false, isBigEndian: true);
                break;
            case Statistics<int> si:
                min = si.Min; max = si.Max;
                break;
            case Statistics<long> sl:
                min = sl.Min; max = sl.Max;
                break;
            default:
                return null;
        }
        return min <= max ? (min, max) : null;
    }

    private static bool EvalComparable(string op, int cmpMin, int cmpMax) => op switch
    {
        "eq" => cmpMin <= 0 && cmpMax >= 0,
        "ne" => cmpMin != 0 || cmpMax != 0,
        "lt" => cmpMin < 0,
        "le" => cmpMin <= 0,
        "gt" => cmpMax > 0,
        "ge" => cmpMax >= 0,
        _ => true
    };

    internal static bool TryParseFloatingExpr(JsonElement expr, out double value)
    {
        value = 0;
        if (expr.ValueKind != JsonValueKind.Object) return false;
        if (expr.GetPropertyCount() == 1 && expr.TryGetProperty("lit", out var lit))
            return TryParseFloatingLiteral(lit, out value);
        if (expr.TryGetProperty("op", out var opEl) && opEl.GetString() == "cast" &&
            expr.TryGetProperty("type", out var typeEl) && typeEl.GetString() is string targetType &&
            expr.TryGetProperty("arg", out var arg) && arg.ValueKind == JsonValueKind.Object &&
            arg.GetPropertyCount() == 1 && arg.TryGetProperty("lit", out var innerLit))
        {
            if (targetType == "float")
            {
                // Avoid double-rounding int64 -> double -> float32 near half-ULP boundaries above 2^53.
                if (innerLit.ValueKind == JsonValueKind.Number && innerLit.TryGetInt64(out long iv))
                {
                    float fInt = iv;
                    if (!float.IsFinite(fInt)) return false;
                    value = fInt;
                    return true;
                }
                if (TryParseFloatingLiteral(innerLit, out double rawFloat))
                {
                    float f = (float)rawFloat;
                    if (!float.IsFinite(f)) return false;
                    value = f;
                    return true;
                }
                return false;
            }
            if (targetType == "double" && TryParseFloatingLiteral(innerLit, out double rawDouble))
            {
                if (!double.IsFinite(rawDouble)) return false;
                value = rawDouble;
                return true;
            }
        }
        return false;
    }

    internal static bool TryParseFloatingLiteral(JsonElement literal, out double value)
    {
        value = 0;
        if (literal.ValueKind == JsonValueKind.Number)
        {
            return (literal.TryGetInt64(out _) || literal.GetRawText().AsSpan().IndexOfAny('.', 'e', 'E') >= 0) &&
                literal.TryGetDouble(out value) && double.IsFinite(value);
        }
        if (literal.ValueKind != JsonValueKind.Object ||
            !literal.TryGetProperty("type", out var kindEl) ||
            !literal.TryGetProperty("value", out var raw))
            return false;
        string? kind = kindEl.GetString();
        if (kind == "float32")
        {
            if (raw.ValueKind == JsonValueKind.Number && raw.TryGetSingle(out float fNum) && float.IsFinite(fNum))
            {
                value = fNum;
                return true;
            }
            if (raw.ValueKind == JsonValueKind.String)
            {
                switch (raw.GetString())
                {
                    case "nan": return false;
                    case "inf": value = double.PositiveInfinity; return true;
                    case "-inf": value = double.NegativeInfinity; return true;
                    case string s when float.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out float parsed) && !float.IsNaN(parsed):
                        value = parsed;
                        return true;
                }
            }
            return false;
        }
        if (kind == "float64" && raw.ValueKind == JsonValueKind.String)
        {
            switch (raw.GetString())
            {
                case "inf": value = double.PositiveInfinity; return true;
                case "-inf": value = double.NegativeInfinity; return true;
            }
        }
        return false;
    }

    internal static bool TryParseBinaryLiteral(JsonElement literal, out byte[]? bytes)
    {
        bytes = null;
        if (literal.ValueKind != JsonValueKind.Object ||
            !literal.TryGetProperty("type", out var kind) || kind.GetString() != "binary" ||
            !literal.TryGetProperty("base64", out var b64) || b64.ValueKind != JsonValueKind.String)
            return false;
        try { bytes = Convert.FromBase64String(b64.GetString()!); return true; }
        catch (FormatException) { return false; }
    }

    internal static bool TryParseDecimalLiteral(JsonElement literal, Decimal128Type target, out BigInteger unscaled)
    {
        unscaled = default;
        if (literal.ValueKind == JsonValueKind.Object &&
            literal.TryGetProperty("type", out var kind) && kind.GetString() == "decimal" &&
            literal.TryGetProperty("value", out var valEl) && valEl.ValueKind == JsonValueKind.String &&
            literal.TryGetProperty("scale", out var scaleEl) && scaleEl.TryGetInt32(out int litScale) &&
            BigInteger.TryParse(valEl.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var raw))
        {
            int delta = target.Scale - litScale;
            if (delta >= 0) { unscaled = raw * BigInteger.Pow(10, delta); return true; }
            var q = BigInteger.DivRem(raw, BigInteger.Pow(10, -delta), out var rem);
            if (rem != 0) return false;
            unscaled = q;
            return true;
        }
        if (literal.ValueKind == JsonValueKind.Number && literal.TryGetInt64(out long iv))
        {
            unscaled = new BigInteger(iv) * BigInteger.Pow(10, target.Scale);
            return true;
        }
        return false;
    }

    internal readonly record struct Term(int Index, string Op, long Bound);

    internal static Term? Comparison(string? op, JsonElement left, JsonElement right, Schema schema,
        IReadOnlyDictionary<string, int> physical)
    {
        if (op is not ("eq" or "ne" or "lt" or "le" or "gt" or "ge")) return null;
        if (!left.TryGetProperty("col", out var column))
        {
            if (!right.TryGetProperty("col", out column)) return null;
            (left, right) = (right, left);
            op = op switch { "lt" => "gt", "le" => "ge", "gt" => "lt", "ge" => "le", _ => op };
        }
        var name = column.GetString();
        if (left.GetPropertyCount() != 1 || right.GetPropertyCount() != 1 ||
            name is null || !physical.TryGetValue(name, out var index) ||
            !right.TryGetProperty("lit", out var literal)) return null;
        if (schema.GetFieldIndex(name, StringComparer.Ordinal) < 0) return null;
        var type = schema.GetFieldByName(name).DataType;
        long bound;
        if (type is Date32Type && literal.ValueKind == JsonValueKind.Object &&
            literal.TryGetProperty("type", out var kind) && kind.GetString() == "date32" &&
            literal.TryGetProperty("days", out var days) && days.TryGetInt32(out int date))
            bound = date;
        else if (type is TimestampType tsType && TryParseTimestampLiteral(literal, tsType, out long tsVal))
            bound = tsVal;
        else if (type is Time64Type && literal.ValueKind == JsonValueKind.Object &&
            literal.TryGetProperty("type", out var tk) && tk.GetString() == "time64" &&
            literal.TryGetProperty("value", out var tv) && tv.TryGetInt64(out long timeVal))
            bound = timeVal;
        else if (type is Int32Type or Int64Type && literal.ValueKind == JsonValueKind.Number &&
                 literal.TryGetInt64(out bound))
        { }
        else return null;

        return new(index, op, bound);
    }

    internal static bool TryParseTimestampLiteral(JsonElement literal, TimestampType target, out long value)
    {
        value = 0;
        if (literal.ValueKind != JsonValueKind.Object || !literal.TryGetProperty("type", out var kindEl))
            return false;
        string? kind = kindEl.GetString();
        if (kind is not ("timestamp" or "timestamptz")) return false;
        bool hasZone = !string.IsNullOrEmpty(target.Timezone);
        if ((kind == "timestamptz") != hasZone) return false;
        if (literal.TryGetProperty("nanos", out var nsEl) && nsEl.TryGetInt64(out long ns))
        {
            if (target.Unit == Apache.Arrow.Types.TimeUnit.Nanosecond) { value = ns; return true; }
            if (target.Unit == Apache.Arrow.Types.TimeUnit.Microsecond && ns % 1000 == 0) { value = ns / 1000; return true; }
            return false;
        }
        if (literal.TryGetProperty("micros", out var usEl) && usEl.TryGetInt64(out long us))
        {
            if (target.Unit == Apache.Arrow.Types.TimeUnit.Microsecond) { value = us; return true; }
            if (target.Unit == Apache.Arrow.Types.TimeUnit.Nanosecond)
            {
                try { value = checked(us * 1000); return true; }
                catch (OverflowException) { return false; }
            }
            return false;
        }
        if (literal.TryGetProperty("value", out var vEl) && vEl.TryGetInt64(out long raw))
        {
            value = raw;
            return true;
        }
        return false;
    }

    internal static (long Min, long Max)? Bounds(RowGroupMetaData group, int index)
    {
        using var chunk = group.GetColumnChunkMetaData(index);
        if (!chunk.IsStatsSet) return null;
        using var stats = chunk.Statistics;
        if (stats is null || !stats.HasMinMax) return null;
        return stats switch
        {
            Statistics<int> s when s.Min <= s.Max => (s.Min, s.Max),
            Statistics<long> s when s.Min <= s.Max => (s.Min, s.Max),
            _ => null
        };
    }
}
