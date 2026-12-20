using System.Text.Json;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergRowMutation
{
    // Keep a bounded disjunction of whole tuples. Above the limit, independent
    // component ranges are conservative even when the source is no longer in RAM.
    private sealed class MergeBounds(IArrowType[] keyTypes)
    {
        private readonly int width = keyTypes.Length;
        private readonly object?[] minimum = new object?[keyTypes.Length], maximum = new object?[keyTypes.Length];
        private byte[]? minUtf8, maxUtf8;
        private HashSet<object>? exact = new(StructuralKeyComparer.Instance);
        private long characters;
        internal long RetainedBytes { get; private set; }

        private bool IsPrunableExact(int i) =>
            keyTypes[i] is Int8Type or Int16Type or Int32Type or Int64Type or StringType or Date32Type or TimestampType or Decimal128Type;

        private bool IsPrunableRange(int i) =>
            keyTypes[i] is Int8Type or Int16Type or Int32Type or Int64Type or StringType or Date32Type or TimestampType or Decimal128Type;

        private static int CompareRangeValue(IArrowType type, object a, object b) =>
            type is StringType ? CompareUtf8Ordinal((string)a, (string)b) : ((IComparable)a).CompareTo(b);

        private static int CompareUtf8Ordinal(string a, string b)
        {
            if (ReferenceEquals(a, b)) return 0;
            byte[] ba = System.Text.Encoding.UTF8.GetBytes(a);
            byte[] bb = System.Text.Encoding.UTF8.GetBytes(b);
            return ba.AsSpan().SequenceCompareTo(bb);
        }

        internal void AddUtf8(ReadOnlySpan<byte> utf8)
        {
            if (minUtf8 is null || utf8.SequenceCompareTo(minUtf8) < 0) minUtf8 = utf8.ToArray();
            if (maxUtf8 is null || utf8.SequenceCompareTo(maxUtf8) > 0) maxUtf8 = utf8.ToArray();
            if (exact is null) return;
            string key = (string)IcebergSingleValue.Decode("string", utf8);
            if (!exact.Add(key)) return;
            characters += key.Length;
            RetainedBytes += 96 + RetainedSize.Scalar(key);
            if (exact.Count <= 64 && characters <= 8192) return;
            exact = null;
            RetainedBytes = 128L * width;
        }

        internal void Add(object key)
        {
            for (int i = 0; i < width; i++)
            {
                if (!IsPrunableRange(i)) continue;
                var value = Component(key, i);
                if (minimum[i] is null || CompareRangeValue(keyTypes[i], value, minimum[i]!) < 0) minimum[i] = value;
                if (maximum[i] is null || CompareRangeValue(keyTypes[i], value, maximum[i]!) > 0) maximum[i] = value;
            }
            if (exact is null || !exact.Add(key)) return;
            for (int i = 0; i < width; i++)
            {
                if (!IsPrunableExact(i)) { exact = null; RetainedBytes = 128L * width; return; }
                if (Component(key, i) is string text) characters += text.Length;
            }
            RetainedBytes += 96 + (key is MergeTuple tuple ? RetainedSize.Row(tuple.Values) : RetainedSize.Scalar(key));
            if (exact.Count <= 64 && characters <= 8192) return;
            exact = null;
            RetainedBytes = 128L * width;
        }

        private static object Component(object key, int i) => key is MergeTuple tuple ? tuple.Values[i]! : key;

        internal JsonElement Predicate(string[] columns)
        {
            if (exact is null) return JsonSerializer.SerializeToElement(Combine("and", 0, width, Range));
            if (exact.Count == 0) return JsonSerializer.SerializeToElement(new { lit = false });
            var keys = exact.ToArray();
            return JsonSerializer.SerializeToElement(Combine("or", 0, keys.Length, n =>
                Combine("and", 0, width, i => Compare(i, "eq", Component(keys[n], i)))));

            object Compare(int i, string op, object value) =>
                new { op, left = new { col = columns[i] }, right = new { lit = EncodeLiteral(keyTypes[i], value) } };
            object Range(int i)
            {
                if (width == 1 && i == 0 && minUtf8 is not null && maxUtf8 is not null)
                    return new { op = "and", left = Compare(i, "ge", IcebergSingleValue.Decode("string", minUtf8)), right = Compare(i, "le", IcebergSingleValue.Decode("string", maxUtf8)) };
                return minimum[i] is { } low
                    ? new { op = "and", left = Compare(i, "ge", low), right = Compare(i, "le", maximum[i]!) }
                    : new { op = "isnotnull", arg = new { col = columns[i] } };
            }
        }

        private static object EncodeLiteral(IArrowType type, object value) => type switch
        {
            Date32Type => new { type = "date32", days = (int)value },
            TimestampType ts => new
            {
                type = "timestamp",
                unit = ts.Unit == TimeUnit.Nanosecond ? "ns" : ts.Unit == TimeUnit.Millisecond ? "ms" : ts.Unit == TimeUnit.Second ? "s" : "us",
                timezone = string.IsNullOrEmpty(ts.Timezone) ? null : ts.Timezone,
                value = (long)value
            },
            Decimal128Type dec => new { type = "decimal128", precision = dec.Precision, scale = dec.Scale, unscaled = ((Int128)value).ToString(System.Globalization.CultureInfo.InvariantCulture) },
            Int8Type => (int)(sbyte)value,
            Int16Type => (int)(short)value,
            _ => value
        };

        private static object Combine(string op, int start, int count, Func<int, object> leaf)
        {
            if (count == 1) return leaf(start);
            int half = count / 2;
            return new { op, left = Combine(op, start, half, leaf), right = Combine(op, start + half, count - half, leaf) };
        }
    }
}
