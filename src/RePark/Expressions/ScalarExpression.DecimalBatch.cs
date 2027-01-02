using System.Buffers.Binary;
using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    // Resolve Arrow buffers once per projection batch. Both delegates evaluate
    // each complete row left to right, just like the scalar expression. In
    // particular, a null left operand must not suppress an overflowing right
    // subtree. No intermediate expression arrays or boxed coefficients exist.
    private sealed partial class DecimalBatchProjection
    {
        private readonly Decimal128Type type;
        private readonly int[] columns;
        private readonly Func<DecimalBatchInput[], int, Int128?> nullable;
        private readonly Func<DecimalBatchInput[], int, Int128>? present;

        private DecimalBatchProjection(Decimal128Type type, int[] columns,
            Func<DecimalBatchInput[], int, Int128?> nullable, Func<DecimalBatchInput[], int, Int128>? present)
            => (this.type, this.columns, this.nullable, this.present) = (type, columns, nullable, present);

        internal static DecimalBatchProjection? TryCreate(Expr body, Decimal128Type type)
        {
            var columns = new List<int>();
            var inputs = Expr.Parameter(typeof(DecimalBatchInput[]), "inputs");
            int operations = 0;
            bool hasNull = false;
            var nullable = Translate(body, true);
            if (nullable is null || operations == 0) return null;
            // A single operation over two direct decimal reads already has
            // typed kernels. Translation assigns slots left-to-right and
            // deduplicates the second operand if both read the same column.
            if (nullable is MethodCallExpression
                {
                    Object: ConstantExpression { Value: DecimalBatchArithmetic arithmetic },
                    Arguments: [MethodCallExpression left, MethodCallExpression right]
                } && IsDecimalRead(left) && IsDecimalRead(right))
            {
                int second = columns.Count - 1;
                return new(type, columns.ToArray(),
                    (values, row) => arithmetic.CalculateNullable(values[0].Decimal(row), values[second].Decimal(row)),
                    (values, row) => arithmetic.Calculate(values[0].DecimalValue(row), values[second].DecimalValue(row)));
            }
            // A column combined with a literal adjustment of another
            // column needs no generated delegates either. Evaluate the
            // inner operation even if the outer left operand is null.
            if (nullable is MethodCallExpression
                {
                    Object: ConstantExpression { Value: DecimalBatchArithmetic outer },
                    Arguments: [MethodCallExpression amount, MethodCallExpression
                    {
                        Object: ConstantExpression { Value: DecimalBatchArithmetic inner },
                        Arguments: [UnaryExpression { NodeType: ExpressionType.Convert,
                            Operand: ConstantExpression { Value: Int128 literal } }, MethodCallExpression rate]
                    }]
                } && IsDecimalRead(amount) && IsDecimalRead(rate))
            {
                int second = columns.Count - 1;
                return new(type, columns.ToArray(),
                    (values, row) => outer.CalculateNullable(values[0].Decimal(row),
                        inner.CalculateNullable(literal, values[second].Decimal(row))),
                    (values, row) => outer.Calculate(values[0].DecimalValue(row),
                        inner.Calculate(literal, values[second].DecimalValue(row))));
            }
            var present = hasNull ? null : Translate(body, false);
            return new(type, columns.ToArray(),
                Expr.Lambda<Func<DecimalBatchInput[], int, Int128?>>(nullable, inputs, Row).Compile(),
                present is null ? null : Expr.Lambda<Func<DecimalBatchInput[], int, Int128>>(present, inputs, Row).Compile());

            static bool IsDecimalRead(MethodCallExpression call) =>
                call.Method.DeclaringType == typeof(DecimalBatchInput) && call.Method.Name == nameof(DecimalBatchInput.Decimal);

            Expr? Translate(Expr expression, bool allowNull)
            {
                if (expression is ConstantExpression { Value: null })
                {
                    hasNull = true;
                    return allowNull ? Expr.Constant(null, typeof(Int128?)) : null;
                }
                if (expression is UnaryExpression { NodeType: ExpressionType.Convert } conversion)
                {
                    if (conversion.Operand is ConstantExpression constant && constant.Value is int or long or Int128)
                    {
                        Int128 value = constant.Value switch { int i => i, long l => l, Int128 n => n, _ => 0 };
                        return allowNull ? Expr.Convert(Expr.Constant(value), typeof(Int128?)) : Expr.Constant(value);
                    }
                    if (conversion.Type == typeof(Int128?) &&
                        (conversion.Operand.Type == typeof(int?) || conversion.Operand.Type == typeof(long?)))
                        return Translate(conversion.Operand, allowNull);
                    return null;
                }
                if (expression is not MethodCallExpression call) return null;
                if (call.Method.DeclaringType == typeof(DecimalMath) && call.Method.Name == nameof(DecimalMath.Calculate) &&
                    call.Arguments[0] is ConstantExpression { Value: string op } && op is "add" or "sub" or "mul" &&
                    call.Arguments[2] is ConstantExpression { Value: int leftScale } &&
                    call.Arguments[4] is ConstantExpression { Value: int rightScale } &&
                    call.Arguments[5] is ConstantExpression { Value: Decimal128Type output })
                {
                    var left = Translate(call.Arguments[1], allowNull);
                    var right = Translate(call.Arguments[3], allowNull);
                    if (left is null || right is null) return null;
                    operations++;
                    var arithmetic = new DecimalBatchArithmetic(op, leftScale, rightScale, output);
                    return Expr.Call(Expr.Constant(arithmetic), allowNull ? nameof(DecimalBatchArithmetic.CalculateNullable) :
                        nameof(DecimalBatchArithmetic.Calculate), null, left, right);
                }
                string? method = call.Method.DeclaringType == typeof(DecimalMath) && call.Method.Name == nameof(DecimalMath.Read)
                    ? nameof(DecimalBatchInput.Decimal) : call.Object?.Type == typeof(Int32Array) && call.Method.Name == nameof(Int32Array.GetValue)
                    ? nameof(DecimalBatchInput.Integer32) : call.Object?.Type == typeof(Int64Array) && call.Method.Name == nameof(Int64Array.GetValue)
                    ? nameof(DecimalBatchInput.Integer64) : null;
                if (method is null) return null;
                Expr array = call.Method.DeclaringType == typeof(DecimalMath) ? call.Arguments[0] : call.Object!;
                Expr row = call.Method.DeclaringType == typeof(DecimalMath) ? call.Arguments[1] : call.Arguments[0];
                if (row != Row || array is not UnaryExpression { NodeType: ExpressionType.Convert, Operand: MethodCallExpression column } ||
                    column.Method != ColumnAt || column.Object != Batch || column.Arguments[0] is not ConstantExpression { Value: int index })
                    return null;
                int slot = columns.IndexOf(index);
                if (slot < 0) { slot = columns.Count; columns.Add(index); }
                return Expr.Call(Expr.ArrayIndex(inputs, Expr.Constant(slot)), allowNull ? method : method + "Value", null, Row);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal Decimal128Array Evaluate(RecordBatch batch, CancellationToken token,
            ReadOnlySpan<int> positions = default)
        {
            // Match the scalar path's cancellation cadence, including its
            // absence of a cancellation check for an empty projection.
            if (batch.Length != 0) token.ThrowIfCancellationRequested();
            var inputs = new DecimalBatchInput[columns.Length];
            bool allPresent = present is not null;
            for (int i = 0; i < columns.Length; i++)
            {
                var input = batch.Column(columns[i]);
                inputs[i] = new(input);
                allPresent &= input.NullCount == 0;
            }
            var values = new byte[checked(batch.Length * 16)];
            byte[]? validity = allPresent ? null : new byte[(int)(((long)batch.Length + 7) / 8)];
            var bytes = values.AsSpan();
            int nulls = 0;
            // A dense filtered reduction accesses only these source positions.
            // Leave holes zeroed, and never evaluate rejected expressions.
            int count = positions.IsEmpty ? batch.Length : positions.Length;
            if (allPresent)
            {
                var read = present!;
                for (int i = 0; i < count; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    int row = positions.IsEmpty ? i : positions[i];
                    BinaryPrimitives.WriteInt128LittleEndian(bytes.Slice(row * 16, 16), read(inputs, row));
                }
            }
            else
            {
                for (int i = 0; i < count; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    int row = positions.IsEmpty ? i : positions[i];
                    if (nullable(inputs, row) is Int128 value)
                    {
                        BinaryPrimitives.WriteInt128LittleEndian(bytes.Slice(row * 16, 16), value);
                        validity![row >> 3] |= (byte)(1 << (row & 7));
                    }
                    else nulls++;
                }
            }
            QueryResources.Current.RecordBatchDecimal(count);
            // A validity bitmap, when present, also marks skipped rows null.
            if (nulls != 0) nulls += batch.Length - count;
            return new(new ArrayData(type, batch.Length, nulls, 0,
                [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(values)]));
        }
    }

    private sealed class DecimalBatchInput
    {
        private readonly ReadOnlyMemory<byte> values, validity;
        private readonly int offset;

        internal DecimalBatchInput(IArrowArray array)
        {
            values = array.Data.Buffers[1].Memory;
            validity = array.NullCount == 0 ? default : array.Data.Buffers[0].Memory;
            offset = array.Offset;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsPresent(int row) => validity.IsEmpty || BitUtility.GetBit(validity.Span, offset + row);
        internal Int128? Decimal(int row) => IsPresent(row) ? DecimalValue(row) : null;
        internal Int128? Integer32(int row) => IsPresent(row) ? Integer32Value(row) : null;
        internal Int128? Integer64(int row) => IsPresent(row) ? Integer64Value(row) : null;
        internal Int128 DecimalValue(int row) => BinaryPrimitives.ReadInt128LittleEndian(values.Span.Slice((offset + row) * 16, 16));
        internal Int128 Integer32Value(int row) => BinaryPrimitives.ReadInt32LittleEndian(values.Span.Slice((offset + row) * 4, 4));
        internal Int128 Integer64Value(int row) => BinaryPrimitives.ReadInt64LittleEndian(values.Span.Slice((offset + row) * 8, 8));
    }

    private sealed class DecimalBatchArithmetic
    {
        private readonly string operation;
        private readonly int leftScale, rightScale, rawScale;
        private readonly Decimal128Type result;
        private readonly Int128 leftFactor, rightFactor, limit, divisor;

        internal DecimalBatchArithmetic(string operation, int leftScale, int rightScale, Decimal128Type result)
        {
            (this.operation, this.leftScale, this.rightScale, this.result) = (operation, leftScale, rightScale, result);
            rawScale = operation == "mul" ? leftScale + rightScale : Math.Max(leftScale, rightScale);
            leftFactor = operation == "mul" ? 1 : DecimalMath.PowerOfTen(rawScale - leftScale);
            rightFactor = operation == "mul" ? 1 : DecimalMath.PowerOfTen(rawScale - rightScale);
            limit = DecimalMath.PowerOfTen(result.Precision);
            int adjustment = rawScale - result.Scale;
            divisor = adjustment is >= 0 and <= 38 ? DecimalMath.PowerOfTen(adjustment) : 0;
        }

        internal Int128? CalculateNullable(Int128? left, Int128? right) =>
            left.HasValue && right.HasValue ? Calculate(left.Value, right.Value) : null;

        // Products of two signed Int64 values fit in an Int128. Both scale
        // factors are positive, so even the sum or difference of two aligned
        // terms fits. Test the actual coefficients, not just declared types.
        // Compiled projection delegates share this implementation. Inlining
        // it into each arithmetic node makes small batches pay repeated JIT costs.
        [MethodImpl(MethodImplOptions.NoInlining)]
        internal Int128 Calculate(Int128 left, Int128 right)
        {
            long a = unchecked((long)left), b = unchecked((long)right);
            if (divisor == 1 && a == left && b == right && leftFactor <= long.MaxValue && rightFactor <= long.MaxValue)
            {
                Int128 value;
                if (operation == "mul") value = Math.BigMul(a, b);
                else
                {
                    Int128 x = Math.BigMul(a, (long)leftFactor);
                    Int128 y = Math.BigMul(b, (long)rightFactor);
                    value = operation == "add" ? x + y : x - y;
                }
                if (value > -limit && value < limit) return value;
            }
            return CalculateWide(left, right);
        }

        private Int128 CalculateWide(Int128 left, Int128 right)
        {
            Int128 raw;
            try
            {
                checked
                {
                    if (operation == "mul") raw = left * right;
                    else
                    {
                        Int128 a = leftFactor == 1 ? left : left * leftFactor;
                        Int128 b = rightFactor == 1 ? right : right * rightFactor;
                        raw = operation == "add" ? a + b : a - b;
                    }
                }
            }
            catch (OverflowException)
            {
                // Full-width intermediates can overflow even when rounding
                // brings the result back into the declared precision.
                return DecimalMath.Calculate(operation, left, leftScale, right, rightScale, result)!.Value;
            }
            if (divisor == 0) return DecimalMath.FinishInt128(raw, rawScale, result, 1);
            if (divisor != 1)
            {
                Int128 remainder = raw % divisor;
                raw /= divisor;
                Int128 magnitude = remainder < 0 ? -remainder : remainder;
                if (magnitude >= divisor / 2 + divisor % 2) raw += remainder < 0 ? -1 : 1;
            }
            if (raw <= -limit || raw >= limit)
                throw new OverflowException($"Value exceeds decimal({result.Precision},{result.Scale}).");
            return raw;
        }
    }
}
