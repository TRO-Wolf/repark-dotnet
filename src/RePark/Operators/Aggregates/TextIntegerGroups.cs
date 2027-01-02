using System.Buffers;
using System.Text.Unicode;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // Probe the existing resident table with a stack-backed label. Only a
    // new group needs an owned string, a boxed integer and the second key array.
    private sealed class TextIntegerGroups : IEqualityComparer<GroupKey>,
        IAlternateEqualityComparer<TextIntegerGroups.Probe, GroupKey>
    {
        internal readonly ref struct Probe(ReadOnlySpan<char> label, long value, bool wide)
        {
            internal readonly ReadOnlySpan<char> Label = label;
            internal readonly long Value = value;
            internal readonly bool Wide = wide;
        }

        internal long Hits { get; private set; }
        internal long Misses { get; private set; }

        public bool Equals(GroupKey x, GroupKey y) => x.Equals(y);
        public int GetHashCode(GroupKey key) => key.GetHashCode();

        public bool Equals(Probe key, GroupKey stored) =>
            stored[0] is string label && key.Label.SequenceEqual(label) &&
            (key.Wide ? stored[1] is long l && l == key.Value : stored[1] is int i && i == key.Value);

        public int GetHashCode(Probe key)
        {
            // Match GroupKey.GetHashCode, including the signed key's width.
            var hash = new HashCode();
            hash.Add(string.GetHashCode(key.Label));
            hash.Add(key.Wide ? key.Value.GetHashCode() : ((int)key.Value).GetHashCode());
            return hash.ToHashCode();
        }

        public GroupKey Create(Probe key) =>
            GroupKey.TextInteger(key.Label.ToString(), key.Wide ? (object)key.Value : (int)key.Value);

        internal bool TryResolve(Dictionary<GroupKey, Accumulator[]>.AlternateLookup<Probe> lookup,
            StringArray labels, IArrowArray numbers, int row, bool frozen, out Accumulator[]? state)
        {
            state = null;
            if (labels.IsNull(row) || numbers.IsNull(row)) return false;
            var bytes = labels.GetBytes(row);
            if (bytes.Length > 64) return false;
            Span<char> chars = stackalloc char[64];
            if (Utf8.ToUtf16(bytes, chars, out _, out int written, replaceInvalidSequences: false)
                != OperationStatus.Done) return false;
            long value = numbers is Int32Array small ? small.Values[row] : ((Int64Array)numbers).Values[row];
            if (lookup.TryGetValue(new Probe(chars[..written], value, numbers is Int64Array), out state))
            {
                Hits++;
                return true;
            }
            Misses++;
            // No group can be admitted after the first overflow. A miss then
            // belongs to the ordered remainder without constructing a key.
            return frozen;
        }
    }
}
