using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal readonly record struct SelectedDecimal(DecimalReduction.Total Total, int Count);
internal delegate SelectedDecimal ReduceSelectedDecimal(RecordBatch batch, int[] positions, int length,
    DecimalReduction.Total basis, CancellationToken token);

internal sealed partial record ScalarExpression
{
    // The same expression and typed arithmetic used by projection, with only
    // selected positions visited and no intermediate Arrow value array.
    internal ReduceSelectedDecimal CompileSelectedDecimal(bool sum)
    {
        // Bind and validate eagerly. Compile a scalar fallback only when
        // the executing query actually selects it.
        var fallback = new Lazy<Func<RecordBatch, int, Int128?>>(() =>
            Expression.Lambda<Func<RecordBatch, int, Int128?>>(Body, Batch, Row).Compile());
        var typed = DecimalBatchProjection.TryCreate(Body, (Decimal128Type)Type);
        return (batch, positions, length, basis, token) =>
        {
            if (typed is not null && QueryResources.UseBatchDecimalExpressions)
                return typed.ReduceSelected(batch, positions, length, basis, sum, token);
            var scalar = fallback.Value;
            int count = 0;
            for (int i = 0; i < length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (scalar(batch, positions[i]) is not Int128 value) continue;
                count++;
                if (sum) basis.Add(value);
            }
            return new(basis, count);
        };
    }

    private sealed partial class DecimalBatchProjection
    {
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal SelectedDecimal ReduceSelected(RecordBatch batch, int[] positions, int length,
            DecimalReduction.Total basis, bool sum, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            var inputs = new DecimalBatchInput[columns.Length];
            bool allPresent = present is not null;
            for (int i = 0; i < columns.Length; i++)
            {
                var input = batch.Column(columns[i]);
                inputs[i] = new(input);
                allPresent &= input.NullCount == 0;
            }
            int count = 0;
            if (allPresent)
            {
                var read = present!;
                for (int i = 0; i < length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    Int128 value = read(inputs, positions[i]);
                    if (sum) basis.Add(value);
                }
                count = length;
            }
            else
            {
                for (int i = 0; i < length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (nullable(inputs, positions[i]) is not Int128 value) continue;
                    count++;
                    if (sum) basis.Add(value);
                }
            }
            QueryResources.Current.RecordBatchDecimal(length);
            return new(basis, count);
        }
    }
}
