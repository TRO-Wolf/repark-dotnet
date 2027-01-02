using System.Numerics;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class DecimalGroupRuns
    {
        // Generation and merge already charge their exact row capacity. Do not
        // round a quota-limited buffer up or retain a large one per worker thread.
        private sealed class RowBuffer(int capacity = 0) : IDisposable
        {
            // One idle array per size class, at most 64,512 rows per process.
            // Round only the slot index. Adaptive admission can leave an
            // irregular row allowance, which must still match exactly.
            private const int Minimum = 1024, Maximum = 32768;
            private static readonly GroupSum[]?[] Idle = new GroupSum[1 + BitOperations.Log2(Maximum / Minimum)][];

            internal GroupSum[] Rows { get; private set; } = Take(capacity);

            private static int Slot(int length) =>
                length is >= Minimum and <= Maximum
                    ? BitOperations.Log2(BitOperations.RoundUpToPowerOf2((uint)length) / Minimum) : -1;

            // Both consumers assign the whole GroupSum before reading a slot.
            // The single-key refill map is also initialized before use.
            private static GroupSum[] Take(int length)
            {
                if (length == 0) return [];
                int slot = Slot(length);
                if (slot >= 0 && Interlocked.Exchange(ref Idle[slot], null) is { } rows &&
                    rows.Length == length) return rows;
                return new GroupSum[length];
            }

            // Called only for a full generation buffer, with both arrays charged.
            internal GroupSum[] Grow(int length)
            {
                var next = Take(length);
                Rows.AsSpan().CopyTo(next);
                Return(Rows);
                Rows = next;
                return next;
            }

            private static void Return(GroupSum[] rows)
            {
                int slot = Slot(rows.Length);
                if (slot >= 0) Interlocked.CompareExchange(ref Idle[slot], rows, null);
            }

            public void Dispose()
            {
                Return(Rows);
                Rows = [];
            }
        }
    }
}
