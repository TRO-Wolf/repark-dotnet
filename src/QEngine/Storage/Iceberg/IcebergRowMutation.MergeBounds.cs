using System.Text.Json;

namespace QEngine;

public static partial class IcebergRowMutation
{
    // Keep a bounded disjunction of whole tuples. Above the limit, independent
    // component ranges are conservative even when the source is no longer in RAM.
    private sealed class MergeBounds(int width)
    {
        private readonly object?[] minimum = new object?[width], maximum = new object?[width];
        private HashSet<object>? exact = [];
        private long characters;
        internal long RetainedBytes { get; private set; }

        internal void Add(object key)
        {
            for (int i = 0; i < width; i++)
            {
                var value = Component(key, i);
                if (value is string) continue;
                if (minimum[i] is null || ((IComparable)value).CompareTo(minimum[i]) < 0) minimum[i] = value;
                if (maximum[i] is null || ((IComparable)value).CompareTo(maximum[i]) > 0) maximum[i] = value;
            }
            if (exact is null || !exact.Add(key)) return;
            for (int i = 0; i < width; i++)
                if (Component(key, i) is string text) characters += text.Length;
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
                new { op, left = new { col = columns[i] }, right = new { lit = value } };
            object Range(int i) => minimum[i] is { } low
                ? new { op = "and", left = Compare(i, "ge", low), right = Compare(i, "le", maximum[i]!) }
                : new { op = "isnotnull", arg = new { col = columns[i] } };
        }

        private static object Combine(string op, int start, int count, Func<int, object> leaf)
        {
            if (count == 1) return leaf(start);
            int half = count / 2;
            return new { op, left = Combine(op, start, half, leaf), right = Combine(op, start + half, count - half, leaf) };
        }
    }
}
