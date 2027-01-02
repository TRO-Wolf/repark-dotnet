using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class IntegerPairSort
    {
        // Each immutable Arrow stream carries its own physical schema. Inspect all
        // values before narrowing either column. Runs need not agree on width.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private Schema RunSchema(Pair[] buffer, int count)
        {
            var source = input.Schema;
            if (!options.NarrowPairSpill) return source;
            bool key = source[first].DataType is Int64Type;
            bool value = source[1 - first].DataType is Int64Type;
            // Bias the signed Int32 range to [0, uint.MaxValue]. Any
            // outlier sets a high bit, including values below int.MinValue.
            ulong keyBits = 0, valueBits = 0;
            for (int start = 0; start < count && (key || value);)
            {
                token.ThrowIfCancellationRequested();
                int end = start + Math.Min(1024, count - start);
                for (; start < end; start++)
                {
                    keyBits |= buffer[start].KeyOffset;
                    valueBits |= buffer[start].ValueOffset;
                }
                key &= keyBits <= uint.MaxValue;
                value &= valueBits <= uint.MaxValue;
            }
            if (!key && !value) return source;
            var fields = source.FieldsList.ToArray();
            if (key) fields[first] = Narrow(fields[first]);
            if (value) fields[1 - first] = Narrow(fields[1 - first]);
            return new Schema(fields, source.Metadata);

            static Field Narrow(Field field) => new(field.Name, Int32Type.Default, field.IsNullable, field.Metadata);
        }
    }
}
