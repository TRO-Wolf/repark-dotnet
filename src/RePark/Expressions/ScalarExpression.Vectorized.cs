using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal sealed partial record ScalarExpression
{
    internal NumericVectorNode? VectorNode { get; init; }

    internal abstract record NumericVectorNode(bool MayThrow);

    private sealed record DoubleColumnNode(int ColumnIndex, IArrowType SourceType) : NumericVectorNode(false);
    private sealed record DoubleLiteralNode(double Value) : NumericVectorNode(false);
    private sealed record DoubleNegateNode(NumericVectorNode Inner) : NumericVectorNode(Inner.MayThrow);
    private sealed record DoubleBinaryNode(string Op, NumericVectorNode Left, NumericVectorNode Right, bool Tolerant = false)
        : NumericVectorNode(Left.MayThrow || Right.MayThrow || (Op == "div" && !Tolerant && Right is not DoubleLiteralNode { Value: not 0.0 }));

    private sealed record FloatColumnNode(int ColumnIndex) : NumericVectorNode(false);
    private sealed record FloatLiteralNode(float Value) : NumericVectorNode(false);
    private sealed record FloatNegateNode(NumericVectorNode Inner) : NumericVectorNode(Inner.MayThrow);
    private sealed record FloatBinaryNode(string Op, NumericVectorNode Left, NumericVectorNode Right)
        : NumericVectorNode(Left.MayThrow || Right.MayThrow);

    private sealed record Int64ColumnNode(int ColumnIndex, bool NarrowInt32) : NumericVectorNode(false);
    private sealed record Int64LiteralNode(long Value) : NumericVectorNode(false);
    private sealed record Int64BinaryNode(string Op, NumericVectorNode Left, NumericVectorNode Right)
        : NumericVectorNode(true);

    private static NumericVectorNode? TryAsDoubleNode(ScalarExpression expr)
    {
        if (expr.Type is DoubleType && expr.VectorNode is not null)
            return expr.VectorNode;
        if (expr.Column >= 0 && expr.Type is DoubleType or FloatType or Int64Type or Int32Type)
            return new DoubleColumnNode(expr.Column, expr.Type);
        if (TryReadConstantDouble(expr, out double constant))
            return new DoubleLiteralNode(constant);
        return null;
    }

    private static NumericVectorNode? TryAsFloatNode(ScalarExpression expr)
    {
        if (expr.Type is FloatType && expr.VectorNode is not null)
            return expr.VectorNode;
        if (expr.Column >= 0 && expr.Type is FloatType)
            return new FloatColumnNode(expr.Column);
        if (TryReadConstantFloat(expr, out float constant))
            return new FloatLiteralNode(constant);
        return null;
    }

    private static NumericVectorNode? TryAsInt64Node(ScalarExpression expr)
    {
        if (expr.Type is Int64Type && expr.VectorNode is not null)
            return expr.VectorNode;
        if (expr.Column >= 0 && expr.Type is Int64Type or Int32Type)
            return new Int64ColumnNode(expr.Column, expr.Type is Int32Type);
        if (TryReadConstantInt64(expr, out long constant))
            return new Int64LiteralNode(constant);
        return null;
    }

    private static bool TryReadConstantDouble(ScalarExpression expr, out double value)
    {
        value = 0;
        if (expr.Body is System.Linq.Expressions.UnaryExpression { NodeType: System.Linq.Expressions.ExpressionType.Convert, Operand: System.Linq.Expressions.ConstantExpression c })
        {
            switch (c.Value)
            {
                case double d: value = d; return true;
                case float f: value = f; return true;
                case long l: value = l; return true;
                case int i: value = i; return true;
            }
        }
        return false;
    }

    private static bool TryReadConstantFloat(ScalarExpression expr, out float value)
    {
        value = 0;
        if (expr.Body is System.Linq.Expressions.UnaryExpression { NodeType: System.Linq.Expressions.ExpressionType.Convert, Operand: System.Linq.Expressions.ConstantExpression c })
        {
            if (c.Value is float f) { value = f; return true; }
        }
        return false;
    }

    private static bool TryReadConstantInt64(ScalarExpression expr, out long value)
    {
        value = 0;
        if (expr.Body is System.Linq.Expressions.UnaryExpression { NodeType: System.Linq.Expressions.ExpressionType.Convert, Operand: System.Linq.Expressions.ConstantExpression c })
        {
            if (c.Value is long l) { value = l; return true; }
            if (c.Value is int i) { value = i; return true; }
        }
        return false;
    }

    private static ScalarExpression AttachVectorArithmetic(ScalarExpression result, string op, ScalarExpression left, ScalarExpression right)
    {
        if (result.Type is DoubleType &&
            TryAsDoubleNode(left) is { } dl && TryAsDoubleNode(right) is { } dr)
        {
            var node = new DoubleBinaryNode(op, dl, dr);
            return result with { VectorNode = node, CustomProjection = CompileDoubleNode(node) };
        }
        if (result.Type is FloatType &&
            TryAsFloatNode(left) is { } fl && TryAsFloatNode(right) is { } fr)
        {
            var node = new FloatBinaryNode(op, fl, fr);
            return result with { VectorNode = node, CustomProjection = CompileFloatNode(node) };
        }
        if (result.Type is Int64Type &&
            TryAsInt64Node(left) is { } il && TryAsInt64Node(right) is { } ir)
        {
            var node = new Int64BinaryNode(op, il, ir);
            return result with { VectorNode = node, CustomProjection = CompileInt64Node(node) };
        }
        return result;
    }

    private static ScalarExpression AttachVectorDivision(ScalarExpression result, ScalarExpression left, ScalarExpression right, bool tolerant)
    {
        if (result.Type is not DoubleType) return result;
        if (TryAsDoubleNode(left) is not { } dl || TryAsDoubleNode(right) is not { } dr) return result;
        // Preserve Spark's denominator-first short-circuiting when numerator could throw.
        if (dl.MayThrow) return result;
        var node = new DoubleBinaryNode("div", dl, dr, tolerant);
        return result with { VectorNode = node, CustomProjection = CompileDoubleNode(node) };
    }

    private static ScalarExpression AttachVectorNegate(ScalarExpression result, ScalarExpression inner)
    {
        if (result.Type is DoubleType && TryAsDoubleNode(inner) is { } dn)
        {
            var node = new DoubleNegateNode(dn);
            return result with { VectorNode = node, CustomProjection = CompileDoubleNode(node) };
        }
        if (result.Type is FloatType && TryAsFloatNode(inner) is { } fn)
        {
            var node = new FloatNegateNode(fn);
            return result with { VectorNode = node, CustomProjection = CompileFloatNode(node) };
        }
        return result;
    }

    private static Func<RecordBatch, CancellationToken, IArrowArray> CompileDoubleNode(NumericVectorNode root) =>
        (batch, token) =>
        {
            token.ThrowIfCancellationRequested();
            int len = batch.Length;
            if (len == 0) return new DoubleArray.Builder().Build();
            byte[] dataBytes = new byte[checked(len * sizeof(double))];
            Span<double> output = MemoryMarshal.Cast<byte, double>(dataBytes.AsSpan());
            byte[]? validity = EvaluateDouble(root, batch, output, token, out int nullCount);
            var validityBuf = nullCount == 0 || validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity);
            return new DoubleArray(new ArrowBuffer(dataBytes), validityBuf, len, nullCount, 0);
        };

    private static Func<RecordBatch, CancellationToken, IArrowArray> CompileFloatNode(NumericVectorNode root) =>
        (batch, token) =>
        {
            token.ThrowIfCancellationRequested();
            int len = batch.Length;
            if (len == 0) return new FloatArray.Builder().Build();
            byte[] dataBytes = new byte[checked(len * sizeof(float))];
            Span<float> output = MemoryMarshal.Cast<byte, float>(dataBytes.AsSpan());
            byte[]? validity = EvaluateFloat(root, batch, output, token, out int nullCount);
            var validityBuf = nullCount == 0 || validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity);
            return new FloatArray(new ArrowBuffer(dataBytes), validityBuf, len, nullCount, 0);
        };

    private static Func<RecordBatch, CancellationToken, IArrowArray> CompileInt64Node(NumericVectorNode root) =>
        (batch, token) =>
        {
            token.ThrowIfCancellationRequested();
            int len = batch.Length;
            if (len == 0) return new Int64Array.Builder().Build();
            byte[] dataBytes = new byte[checked(len * sizeof(long))];
            Span<long> output = MemoryMarshal.Cast<byte, long>(dataBytes.AsSpan());
            byte[]? validity = EvaluateInt64(root, batch, output, token, out int nullCount);
            var validityBuf = nullCount == 0 || validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity);
            return new Int64Array(new ArrowBuffer(dataBytes), validityBuf, len, nullCount, 0);
        };

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static byte[]? EvaluateDouble(NumericVectorNode node, RecordBatch batch, Span<double> dest,
        CancellationToken token, out int nullCount)
    {
        int len = dest.Length;
        switch (node)
        {
            case DoubleLiteralNode lit:
                dest.Fill(lit.Value);
                nullCount = 0;
                return null;

            case DoubleColumnNode col:
                return ReadColumnAsDouble(batch.Column(col.ColumnIndex), dest, out nullCount);

            case DoubleNegateNode neg:
            {
                byte[]? val = EvaluateDouble(neg.Inner, batch, dest, token, out nullCount);
                int i = 0;
                if (Vector.IsHardwareAccelerated)
                {
                    int w = Vector<double>.Count;
                    ref double d0 = ref MemoryMarshal.GetReference(dest);
                    for (; i <= len - w; i += w)
                        (-Vector.LoadUnsafe(ref d0, (nuint)i)).StoreUnsafe(ref d0, (nuint)i);
                }
                for (; i < len; i++) dest[i] = -dest[i];
                return val;
            }

            case DoubleBinaryNode bin:
                return EvaluateDoubleBinary(bin, batch, dest, token, out nullCount);

            default:
                throw new InvalidOperationException("Unexpected numeric vector node.");
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static byte[]? EvaluateDoubleBinary(DoubleBinaryNode bin, RecordBatch batch, Span<double> dest,
        CancellationToken token, out int nullCount)
    {
        token.ThrowIfCancellationRequested();
        int len = dest.Length;

        // Fast path: Column op Constant (avoids renting a second buffer)
        if (bin.Right is DoubleLiteralNode rightLit)
        {
            byte[]? valid = EvaluateDouble(bin.Left, batch, dest, token, out nullCount);
            double c = rightLit.Value;
            if (bin.Op == "div")
                return ApplyDoubleDivConst(dest, c, valid, bin.Tolerant, ref nullCount);
            ApplyDoubleScalarOp(dest, c, bin.Op);
            return valid;
        }
        // Fast path: Constant op Column
        if (bin.Left is DoubleLiteralNode leftLit)
        {
            byte[]? valid = EvaluateDouble(bin.Right, batch, dest, token, out nullCount);
            double c = leftLit.Value;
            if (bin.Op == "div")
                return ApplyConstDivDouble(c, dest, valid, bin.Tolerant, ref nullCount);
            ApplyConstDoubleOp(c, dest, bin.Op);
            return valid;
        }

        // Fast path: Direct DoubleColumn op Direct DoubleColumn (zero temporary arrays!)
        if (bin.Left is DoubleColumnNode lc && bin.Right is DoubleColumnNode rc &&
            lc.SourceType is DoubleType && rc.SourceType is DoubleType)
        {
            var la = (DoubleArray)batch.Column(lc.ColumnIndex);
            var ra = (DoubleArray)batch.Column(rc.ColumnIndex);
            var lSpan = la.Values;
            var rSpan = ra.Values;
            byte[]? valid = MergeValidity(la, ra, len, out nullCount);
            if (bin.Op == "div")
                return ApplyDoubleDivSpan(lSpan, rSpan, dest, valid, bin.Tolerant, ref nullCount);
            ApplyDoubleBinarySpan(lSpan, rSpan, dest, bin.Op);
            return valid;
        }

        // General path: evaluate left into dest, right into rented double[]
        double[] rented = ArrayPool<double>.Shared.Rent(len);
        try
        {
            byte[]? leftValid = EvaluateDouble(bin.Left, batch, dest, token, out int leftNulls);
            Span<double> rightSpan = rented.AsSpan(0, len);
            byte[]? rightValid = EvaluateDouble(bin.Right, batch, rightSpan, token, out int rightNulls);
            byte[]? valid = MergeValidityBytes(leftValid, leftNulls, rightValid, rightNulls, len, out nullCount);
            if (bin.Op == "div")
                return ApplyDoubleDivSpan(dest, rightSpan, dest, valid, bin.Tolerant, ref nullCount);
            ApplyDoubleBinarySpan(dest, rightSpan, dest, bin.Op);
            return valid;
        }
        finally
        {
            ArrayPool<double>.Shared.Return(rented);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void ApplyDoubleBinarySpan(ReadOnlySpan<double> l, ReadOnlySpan<double> r, Span<double> dst, string op)
    {
        int len = dst.Length;
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            int w = Vector<double>.Count;
            ref double l0 = ref MemoryMarshal.GetReference(l);
            ref double r0 = ref MemoryMarshal.GetReference(r);
            ref double d0 = ref MemoryMarshal.GetReference(dst);
            if (op == "add")
                for (; i <= len - w; i += w)
                    (Vector.LoadUnsafe(ref l0, (nuint)i) + Vector.LoadUnsafe(ref r0, (nuint)i)).StoreUnsafe(ref d0, (nuint)i);
            else if (op == "sub")
                for (; i <= len - w; i += w)
                    (Vector.LoadUnsafe(ref l0, (nuint)i) - Vector.LoadUnsafe(ref r0, (nuint)i)).StoreUnsafe(ref d0, (nuint)i);
            else
                for (; i <= len - w; i += w)
                    (Vector.LoadUnsafe(ref l0, (nuint)i) * Vector.LoadUnsafe(ref r0, (nuint)i)).StoreUnsafe(ref d0, (nuint)i);
        }
        if (op == "add")
            for (; i < len; i++) dst[i] = l[i] + r[i];
        else if (op == "sub")
            for (; i < len; i++) dst[i] = l[i] - r[i];
        else
            for (; i < len; i++) dst[i] = l[i] * r[i];
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void ApplyDoubleScalarOp(Span<double> dst, double c, string op)
    {
        int len = dst.Length;
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            int w = Vector<double>.Count;
            var cv = new Vector<double>(c);
            ref double d0 = ref MemoryMarshal.GetReference(dst);
            if (op == "add")
                for (; i <= len - w; i += w) (Vector.LoadUnsafe(ref d0, (nuint)i) + cv).StoreUnsafe(ref d0, (nuint)i);
            else if (op == "sub")
                for (; i <= len - w; i += w) (Vector.LoadUnsafe(ref d0, (nuint)i) - cv).StoreUnsafe(ref d0, (nuint)i);
            else
                for (; i <= len - w; i += w) (Vector.LoadUnsafe(ref d0, (nuint)i) * cv).StoreUnsafe(ref d0, (nuint)i);
        }
        if (op == "add") for (; i < len; i++) dst[i] += c;
        else if (op == "sub") for (; i < len; i++) dst[i] -= c;
        else for (; i < len; i++) dst[i] *= c;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void ApplyConstDoubleOp(double c, Span<double> dst, string op)
    {
        int len = dst.Length;
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            int w = Vector<double>.Count;
            var cv = new Vector<double>(c);
            ref double d0 = ref MemoryMarshal.GetReference(dst);
            if (op == "add")
                for (; i <= len - w; i += w) (cv + Vector.LoadUnsafe(ref d0, (nuint)i)).StoreUnsafe(ref d0, (nuint)i);
            else if (op == "sub")
                for (; i <= len - w; i += w) (cv - Vector.LoadUnsafe(ref d0, (nuint)i)).StoreUnsafe(ref d0, (nuint)i);
            else
                for (; i <= len - w; i += w) (cv * Vector.LoadUnsafe(ref d0, (nuint)i)).StoreUnsafe(ref d0, (nuint)i);
        }
        if (op == "add") for (; i < len; i++) dst[i] = c + dst[i];
        else if (op == "sub") for (; i < len; i++) dst[i] = c - dst[i];
        else for (; i < len; i++) dst[i] = c * dst[i];
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static byte[]? ApplyDoubleDivConst(Span<double> dst, double c, byte[]? valid, bool tolerant, ref int nullCount)
    {
        int len = dst.Length;
        if (c == 0.0)
        {
            if (!tolerant && nullCount < len)
                throw new DivideByZeroException("Division by zero. Use try_divide to return null.");
            nullCount = len;
            return new byte[(len + 7) >> 3];
        }
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            int w = Vector<double>.Count;
            var cv = new Vector<double>(c);
            ref double d0 = ref MemoryMarshal.GetReference(dst);
            for (; i <= len - w; i += w)
                (Vector.LoadUnsafe(ref d0, (nuint)i) / cv).StoreUnsafe(ref d0, (nuint)i);
        }
        for (; i < len; i++) dst[i] /= c;
        return valid;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static byte[]? ApplyConstDivDouble(double c, Span<double> dst, byte[]? valid, bool tolerant, ref int nullCount)
    {
        int len = dst.Length;
        for (int i = 0; i < len; i++)
        {
            if (valid is not null && (valid[i >> 3] & (1 << (i & 7))) == 0) continue;
            double d = dst[i];
            if (d == 0.0)
            {
                if (!tolerant) throw new DivideByZeroException("Division by zero. Use try_divide to return null.");
                valid ??= CreateAllValidBitmap(len);
                valid[i >> 3] &= (byte)~(1 << (i & 7));
                nullCount++;
                dst[i] = 0.0;
            }
            else dst[i] = c / d;
        }
        return valid;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static byte[]? ApplyDoubleDivSpan(ReadOnlySpan<double> l, ReadOnlySpan<double> r, Span<double> dst,
        byte[]? valid, bool tolerant, ref int nullCount)
    {
        int len = dst.Length;
        if (valid is null && !r.Contains(0.0))
        {
            int i = 0;
            if (Vector.IsHardwareAccelerated)
            {
                int w = Vector<double>.Count;
                ref double l0 = ref MemoryMarshal.GetReference(l);
                ref double r0 = ref MemoryMarshal.GetReference(r);
                ref double d0 = ref MemoryMarshal.GetReference(dst);
                for (; i <= len - w; i += w)
                    (Vector.LoadUnsafe(ref l0, (nuint)i) / Vector.LoadUnsafe(ref r0, (nuint)i)).StoreUnsafe(ref d0, (nuint)i);
            }
            for (; i < len; i++) dst[i] = l[i] / r[i];
            return null;
        }
        for (int i = 0; i < len; i++)
        {
            if (valid is not null && (valid[i >> 3] & (1 << (i & 7))) == 0) continue;
            double d = r[i];
            if (d == 0.0)
            {
                if (!tolerant) throw new DivideByZeroException("Division by zero. Use try_divide to return null.");
                valid ??= CreateAllValidBitmap(len);
                valid[i >> 3] &= (byte)~(1 << (i & 7));
                nullCount++;
                dst[i] = 0.0;
            }
            else dst[i] = l[i] / d;
        }
        return valid;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static byte[]? EvaluateFloat(NumericVectorNode node, RecordBatch batch, Span<float> dest,
        CancellationToken token, out int nullCount)
    {
        int len = dest.Length;
        switch (node)
        {
            case FloatLiteralNode lit:
                dest.Fill(lit.Value);
                nullCount = 0;
                return null;
            case FloatColumnNode col:
            {
                var arr = (FloatArray)batch.Column(col.ColumnIndex);
                arr.Values.CopyTo(dest);
                return CopyValidity(arr, out nullCount);
            }
            case FloatNegateNode neg:
            {
                byte[]? val = EvaluateFloat(neg.Inner, batch, dest, token, out nullCount);
                int i = 0;
                if (Vector.IsHardwareAccelerated)
                {
                    int w = Vector<float>.Count;
                    ref float d0 = ref MemoryMarshal.GetReference(dest);
                    for (; i <= len - w; i += w)
                        (-Vector.LoadUnsafe(ref d0, (nuint)i)).StoreUnsafe(ref d0, (nuint)i);
                }
                for (; i < len; i++) dest[i] = -dest[i];
                return val;
            }
            case FloatBinaryNode bin:
            {
                token.ThrowIfCancellationRequested();
                float[] rented = ArrayPool<float>.Shared.Rent(len);
                try
                {
                    byte[]? lv = EvaluateFloat(bin.Left, batch, dest, token, out int ln);
                    Span<float> rs = rented.AsSpan(0, len);
                    byte[]? rv = EvaluateFloat(bin.Right, batch, rs, token, out int rn);
                    byte[]? valid = MergeValidityBytes(lv, ln, rv, rn, len, out nullCount);
                    int i = 0;
                    if (Vector.IsHardwareAccelerated)
                    {
                        int w = Vector<float>.Count;
                        ref float l0 = ref MemoryMarshal.GetReference(dest);
                        ref float r0 = ref MemoryMarshal.GetReference(rs);
                        if (bin.Op == "add")
                            for (; i <= len - w; i += w)
                                (Vector.LoadUnsafe(ref l0, (nuint)i) + Vector.LoadUnsafe(ref r0, (nuint)i)).StoreUnsafe(ref l0, (nuint)i);
                        else if (bin.Op == "sub")
                            for (; i <= len - w; i += w)
                                (Vector.LoadUnsafe(ref l0, (nuint)i) - Vector.LoadUnsafe(ref r0, (nuint)i)).StoreUnsafe(ref l0, (nuint)i);
                        else
                            for (; i <= len - w; i += w)
                                (Vector.LoadUnsafe(ref l0, (nuint)i) * Vector.LoadUnsafe(ref r0, (nuint)i)).StoreUnsafe(ref l0, (nuint)i);
                    }
                    if (bin.Op == "add") for (; i < len; i++) dest[i] += rs[i];
                    else if (bin.Op == "sub") for (; i < len; i++) dest[i] -= rs[i];
                    else for (; i < len; i++) dest[i] *= rs[i];
                    return valid;
                }
                finally { ArrayPool<float>.Shared.Return(rented); }
            }
            default:
                throw new InvalidOperationException("Unexpected float vector node.");
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static byte[]? EvaluateInt64(NumericVectorNode node, RecordBatch batch, Span<long> dest,
        CancellationToken token, out int nullCount)
    {
        int len = dest.Length;
        switch (node)
        {
            case Int64LiteralNode lit:
                dest.Fill(lit.Value);
                nullCount = 0;
                return null;
            case Int64ColumnNode col:
                if (!col.NarrowInt32)
                {
                    var arr = (Int64Array)batch.Column(col.ColumnIndex);
                    arr.Values.CopyTo(dest);
                    return CopyValidity(arr, out nullCount);
                }
                else
                {
                    var arr = (Int32Array)batch.Column(col.ColumnIndex);
                    var src = arr.Values;
                    for (int i = 0; i < len; i++) dest[i] = src[i];
                    return CopyValidity(arr, out nullCount);
                }
            case Int64BinaryNode bin:
            {
                token.ThrowIfCancellationRequested();
                long[] rented = ArrayPool<long>.Shared.Rent(len);
                try
                {
                    byte[]? lv = EvaluateInt64(bin.Left, batch, dest, token, out int ln);
                    Span<long> rs = rented.AsSpan(0, len);
                    byte[]? rv = EvaluateInt64(bin.Right, batch, rs, token, out int rn);
                    byte[]? valid = MergeValidityBytes(lv, ln, rv, rn, len, out nullCount);
                    if (valid is null)
                    {
                        if (bin.Op == "add") for (int i = 0; i < len; i++) dest[i] = checked(dest[i] + rs[i]);
                        else if (bin.Op == "sub") for (int i = 0; i < len; i++) dest[i] = checked(dest[i] - rs[i]);
                        else for (int i = 0; i < len; i++) dest[i] = checked(dest[i] * rs[i]);
                    }
                    else
                    {
                        for (int i = 0; i < len; i++)
                        {
                            if ((valid[i >> 3] & (1 << (i & 7))) == 0) { dest[i] = 0; continue; }
                            dest[i] = bin.Op == "add" ? checked(dest[i] + rs[i])
                                : bin.Op == "sub" ? checked(dest[i] - rs[i])
                                : checked(dest[i] * rs[i]);
                        }
                    }
                    return valid;
                }
                finally { ArrayPool<long>.Shared.Return(rented); }
            }
            default:
                throw new InvalidOperationException("Unexpected int64 vector node.");
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static byte[]? ReadColumnAsDouble(IArrowArray array, Span<double> dest, out int nullCount)
    {
        int len = dest.Length;
        switch (array)
        {
            case DoubleArray d:
                d.Values.CopyTo(dest);
                return CopyValidity(d, out nullCount);
            case Int64Array l:
            {
                var src = l.Values;
                for (int i = 0; i < len; i++) dest[i] = src[i];
                return CopyValidity(l, out nullCount);
            }
            case Int32Array i32:
            {
                var src = i32.Values;
                for (int i = 0; i < len; i++) dest[i] = src[i];
                return CopyValidity(i32, out nullCount);
            }
            case FloatArray f:
            {
                var src = f.Values;
                for (int i = 0; i < len; i++) dest[i] = src[i];
                return CopyValidity(f, out nullCount);
            }
            default:
                throw new InvalidOperationException($"Unsupported numeric vector column '{array.Data.DataType.Name}'.");
        }
    }

    private static byte[]? CopyValidity(IArrowArray array, out int nullCount)
    {
        nullCount = array.NullCount;
        if (nullCount == 0) return null;
        int len = array.Length;
        int byteLen = (len + 7) >> 3;
        byte[] result = new byte[byteLen];
        var src = array.Data.Buffers[0].Span;
        int offset = array.Offset;
        if ((offset & 7) == 0)
        {
            src.Slice(offset >> 3, byteLen).CopyTo(result);
            int rem = len & 7;
            if (rem != 0) result[byteLen - 1] &= (byte)((1 << rem) - 1);
            return result;
        }
        for (int i = 0; i < len; i++)
            if (BitUtility.GetBit(src, offset + i))
                result[i >> 3] |= (byte)(1 << (i & 7));
        return result;
    }

    private static byte[]? MergeValidity(IArrowArray a, IArrowArray b, int len, out int nullCount)
    {
        if (a.NullCount == 0 && b.NullCount == 0) { nullCount = 0; return null; }
        if (a.NullCount == 0) return CopyValidity(b, out nullCount);
        if (b.NullCount == 0) return CopyValidity(a, out nullCount);
        byte[] va = CopyValidity(a, out _)!;
        byte[] vb = CopyValidity(b, out _)!;
        return AndBitmaps(va, vb, len, out nullCount);
    }

    private static byte[]? MergeValidityBytes(byte[]? a, int nullsA, byte[]? b, int nullsB, int len, out int nullCount)
    {
        if (a is null && b is null) { nullCount = 0; return null; }
        if (a is null) { nullCount = nullsB; return b; }
        if (b is null) { nullCount = nullsA; return a; }
        return AndBitmaps(a, b, len, out nullCount);
    }

    private static byte[] AndBitmaps(byte[] a, byte[] b, int len, out int nullCount)
    {
        int setBits = 0;
        for (int i = 0; i < a.Length; i++)
        {
            byte v = (byte)(a[i] & b[i]);
            a[i] = v;
            setBits += BitOperations.PopCount(v);
        }
        int rem = len & 7;
        if (rem != 0 && a.Length > 0)
        {
            byte last = a[^1];
            byte masked = (byte)(last & ((1 << rem) - 1));
            if (masked != last)
            {
                setBits -= BitOperations.PopCount(last) - BitOperations.PopCount(masked);
                a[^1] = masked;
            }
        }
        nullCount = len - setBits;
        return a;
    }

    private static byte[] CreateAllValidBitmap(int len)
    {
        int byteLen = (len + 7) >> 3;
        byte[] map = new byte[byteLen];
        map.AsSpan().Fill(0xFF);
        int rem = len & 7;
        if (rem != 0) map[^1] = (byte)((1 << rem) - 1);
        return map;
    }
}
