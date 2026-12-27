using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    [StructLayout(LayoutKind.Sequential, Pack = 8)]
    private readonly record struct IntegerDecimalJoinPair(long Integer, Int128 Coefficient);

    private static bool IsIntegerDecimalPair(Schema schema, int[] keys) =>
        (schema[keys[0]].DataType is Int32Type or Int64Type && schema[keys[1]].DataType is Decimal128Type) ||
        (schema[keys[1]].DataType is Int32Type or Int64Type && schema[keys[0]].DataType is Decimal128Type);

    // PhysicalJoin has already proved matching precision and scale on each
    // side. Raw coefficients therefore have exactly the generic key equality.
    // Cache column dispatch once per batch; Arrow readers honor slice offsets.
    private readonly struct IntegerDecimalJoinPairColumns
    {
        private readonly Int32Array? integer32;
        private readonly Int64Array? integer64;
        private readonly Decimal128Array coefficient;

        internal IntegerDecimalJoinPairColumns(RecordBatch batch, int[] keys)
        {
            bool firstDecimal = batch.Column(keys[0]) is Decimal128Array;
            var integer = batch.Column(keys[firstDecimal ? 1 : 0]);
            integer32 = integer as Int32Array;
            integer64 = integer as Int64Array;
            coefficient = (Decimal128Array)batch.Column(keys[firstDecimal ? 0 : 1]);
        }

        internal bool TryRead(int row, out IntegerDecimalJoinPair key)
        {
            long? integer = integer32 is { } narrow ? narrow.GetValue(row) : integer64!.GetValue(row);
            if (integer is { } value && DecimalMath.Read(coefficient, row) is { } raw)
            {
                key = new(value, raw);
                return true;
            }
            key = default;
            return false;
        }
    }
}
