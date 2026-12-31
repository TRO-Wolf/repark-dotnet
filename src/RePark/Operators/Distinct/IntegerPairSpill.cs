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
            for (int i = 0; i < count && (key || value); i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (key && !buffer[i].KeyFitsInt32) key = false;
                if (value && !buffer[i].ValueFitsInt32) value = false;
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
