using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal delegate Decimal128Array ProjectSelectedDecimal(RecordBatch batch, CancellationToken token,
    ReadOnlySpan<int> positions, ReadOnlySpan<Decimal128Array> previous);

internal sealed partial record ScalarExpression
{
    internal AdjustedProduct? TryBindAdjustedProduct(JsonElement expression, Schema input,
        Dictionary<string, int> computed) =>
        Type is Decimal128Type type ? AdjustedProduct.TryBind(expression, input, type, computed) : null;

    internal ProjectSelectedDecimal? TryCompileSelectedProjection(JsonElement expression, Schema input,
        Dictionary<string, int> computed)
    {
        if (Type is not Decimal128Type type) return null;
        if (AdjustedProduct.TryBind(expression, input, type, computed) is { } product) return product.Evaluate;
        if (DecimalBatchProjection.TryCreate(Body, type) is not { } projection) return null;
        return (batch, token, positions, _) => projection.Evaluate(batch, token, positions);
    }

    // The ordinary aggregate projection also runs when spilling is enabled.
    // Specialize only complete lists of adjusted products. Mixed expressions
    // retain the usual projection and its evaluation order.
    internal static ProjectSelectedDecimal[]? TryCompileAdjustedProducts(
        List<(JsonElement Node, ScalarExpression Value)> arguments, Schema input)
    {
        if (arguments.Any(arg => arg.Value.Type is not Decimal128Type || arg.Value.Column >= 0)) return null;
        var computed = new Dictionary<string, int>(StringComparer.Ordinal);
        var products = new ProjectSelectedDecimal[arguments.Count];
        for (int i = 0; i < arguments.Count; i++)
        {
            var (node, argument) = arguments[i];
            if (AdjustedProduct.TryBind(node, input, (Decimal128Type)argument.Type, computed) is not { } product)
                return null;
            products[i] = product.Evaluate;
            if (i + 1 < arguments.Count) computed.TryAdd(node.GetRawText(), i);
        }
        return products;
    }

    // A decimal multiplied by (integer +/- decimal) is common in amounts
    // adjusted for a rate. Bind this shape without compiling two expression
    // trees. A left operand computed by an earlier metric can be read directly
    // at the same positions, with its original precision and nulls.
    internal sealed class AdjustedProduct(int source, int prior, int rate, long constant, bool subtract,
        Decimal128Type amountType, Decimal128Type rateType, Decimal128Type factorType, Decimal128Type result)
    {
        private readonly Int128 factorLimit = DecimalMath.PowerOfTen(factorType.Precision);
        private readonly Int128 productLimit = DecimalMath.PowerOfTen(result.Precision);
        private readonly Int128 basis = constant * DecimalMath.PowerOfTen(rateType.Scale);

        private readonly long? narrowBasis = NarrowBasis(constant, rateType.Scale, factorType.Precision, result.Precision);

        // Two signed Int32 coefficients add or subtract to a magnitude of at
        // most 2^32. Multiplication by a signed Int64 stays within 2^95.
        private static long? NarrowBasis(long value, int scale, int factorPrecision, int precision)
        {
            if (factorPrecision < 10 || precision < 29) return null;
            Int128 scaled = value * DecimalMath.PowerOfTen(scale);
            return scaled >= int.MinValue && scaled <= int.MaxValue ? (long)scaled : null;
        }

        internal int Source => source;
        internal int Prior => prior;
        internal int Rate => rate;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal Int128 Compute(Int128 amount, Int128 rateValue)
        {
            if (narrowBasis is long start && unchecked((int)rateValue) == rateValue &&
                unchecked((long)amount) == amount)
            {
                long adjustment = (int)rateValue;
                return Math.BigMul((long)amount, subtract ? start - adjustment : start + adjustment);
            }
            return ComputeWide(amount, rateValue);
        }

        private Int128 ComputeWide(Int128 amount, Int128 rateValue)
        {
            Int128 factor = Factor(rateValue);
            long x = unchecked((long)amount), y = unchecked((long)factor);
            Int128 product = x == amount && y == factor ? Math.BigMul(x, y)
                : DecimalMath.Calculate("mul", amount, amountType.Scale, factor, factorType.Scale, result)!.Value;
            if (product <= -productLimit || product >= productLimit)
                throw new OverflowException($"Value exceeds decimal({result.Precision},{result.Scale}).");
            return product;
        }

        internal static AdjustedProduct? TryBind(JsonElement node, Schema schema, Decimal128Type output,
            Dictionary<string, int> computed)
        {
            if (!node.TryGetProperty("op", out var op) || !op.ValueEquals("mul")) return null;
            var left = node.GetProperty("left");
            var right = node.GetProperty("right");
            if (!right.TryGetProperty("op", out var operation) || operation.GetString() is not ("add" or "sub") ||
                !right.GetProperty("left").TryGetProperty("lit", out var literal) ||
                literal.ValueKind != JsonValueKind.Number || !literal.TryGetInt64(out long value)) return null;

            var amount = Bind(left, schema);
            var adjustment = Bind(right.GetProperty("right"), schema);
            if (amount.Type is not Decimal128Type a || adjustment.Type is not Decimal128Type b ||
                adjustment.Column < 0 || b.Scale > 18 || Bind(right, schema).Type is not Decimal128Type factor ||
                factor.Scale != b.Scale || output.Scale != a.Scale + factor.Scale) return null;
            int previous = -1;
            if (amount.Column < 0 && !computed.TryGetValue(left.GetRawText(), out previous)) return null;
            return new(amount.Column, previous, adjustment.Column, value, operation.ValueEquals("sub"), a, b, factor, output);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal Decimal128Array Evaluate(RecordBatch batch, CancellationToken token,
            ReadOnlySpan<int> positions, ReadOnlySpan<Decimal128Array> previous)
        {
            var amounts = prior < 0 ? (Decimal128Array)batch.Column(source) : previous[prior];
            var rates = (Decimal128Array)batch.Column(rate);
            var a = amounts.Data.Buffers[1].Span;
            var b = rates.Data.Buffers[1].Span;
            var data = new byte[checked(batch.Length * 16)];
            byte[]? validity = amounts.NullCount == 0 && rates.NullCount == 0 ? null : new byte[(batch.Length + 7) / 8];
            int count = positions.IsEmpty ? batch.Length : positions.Length;
            int nulls = 0;
            for (int i = 0; i < count; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                int row = positions.IsEmpty ? i : positions[i];
                if (validity is not null)
                {
                    if (rates.IsNull(row)) { nulls++; continue; }
                    if (amounts.IsNull(row))
                    {
                        // SQL still evaluates the right subtree for a null left operand.
                        Factor(DecimalMath.Read(rates, row)!.Value);
                        nulls++;
                        continue;
                    }
                    validity[row >> 3] |= (byte)(1 << (row & 7));
                }
                Int128 amount = BinaryPrimitives.ReadInt128LittleEndian(a.Slice((amounts.Offset + row) * 16, 16));
                Int128 product = Compute(amount,
                    BinaryPrimitives.ReadInt128LittleEndian(b.Slice((rates.Offset + row) * 16, 16)));
                BinaryPrimitives.WriteInt128LittleEndian(data.AsSpan(row * 16, 16), product);
            }
            QueryResources.Current.RecordAdjustedProduct(count, prior >= 0);
            if (nulls != 0) nulls += batch.Length - count;
            return new(new ArrayData(result, batch.Length, nulls, 0,
                [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(data)]));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Int128 Factor(Int128 value)
        {
            // A long times 10^18 plus a long fits in Int128. Outliers use
            // the same full-width precision checks as the scalar operation.
            if (unchecked((long)value) == value)
            {
                Int128 factor = subtract ? basis - value : basis + value;
                if (factor > -factorLimit && factor < factorLimit) return factor;
            }
            return DecimalMath.Calculate(subtract ? "sub" : "add", constant, 0, value, rateType.Scale, factorType)!.Value;
        }
    }
}
