using System.Buffers;
using System.Numerics;

namespace RePark.Ta;

public static class MathIndicators
{
    private const string GroupMathOperators = "Math Operators";
    private const string GroupMathTransform = "Math Transform";
    private const int StackThreshold = 256;

    private static readonly string[] RealInput = ["real"];
    private static readonly string[] TwoRealInputs = ["real0", "real1"];
    private static readonly TaParamDef[] NoParams = [];
    private static readonly TaParamDef[] Period30Param =
    [
        new TaParamDef("timeperiod", TaParamKind.Int32, 30, 2, 100_000),
    ];

    private static readonly TaOutputField[] RealOutput = [new TaOutputField("real", TaOutputKind.Double)];
    private static readonly TaOutputField[] IntOutput = [new TaOutputField("integer", TaOutputKind.Int32Nullable)];
    private static readonly TaOutputField[] MinMaxOutputs =
    [
        new TaOutputField("min", TaOutputKind.Double),
        new TaOutputField("max", TaOutputKind.Double),
    ];
    private static readonly TaOutputField[] MinMaxIndexOutputs =
    [
        new TaOutputField("minidx", TaOutputKind.Int32Nullable),
        new TaOutputField("maxidx", TaOutputKind.Int32Nullable),
    ];

    public static void Register(List<TaFunctionDef> list)
    {
        // Math Operators (11)
        list.Add(new TaFunctionDef("ADD", GroupMathOperators, TwoRealInputs, NoParams, RealOutput,
            (inps, _, dOut, _) => Add(inps[0].Span, inps[1].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("DIV", GroupMathOperators, TwoRealInputs, NoParams, RealOutput,
            (inps, _, dOut, _) => Div(inps[0].Span, inps[1].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("MAX", GroupMathOperators, RealInput, Period30Param, RealOutput,
            (inps, p, dOut, _) => Max(inps[0].Span, ReadPeriod(p), dOut[0].Span)));
        list.Add(new TaFunctionDef("MAXINDEX", GroupMathOperators, RealInput, Period30Param, IntOutput,
            (inps, p, _, iOut) => MaxIndex(inps[0].Span, ReadPeriod(p), iOut[0].Span)));
        list.Add(new TaFunctionDef("MIN", GroupMathOperators, RealInput, Period30Param, RealOutput,
            (inps, p, dOut, _) => Min(inps[0].Span, ReadPeriod(p), dOut[0].Span)));
        list.Add(new TaFunctionDef("MININDEX", GroupMathOperators, RealInput, Period30Param, IntOutput,
            (inps, p, _, iOut) => MinIndex(inps[0].Span, ReadPeriod(p), iOut[0].Span)));
        list.Add(new TaFunctionDef("MINMAX", GroupMathOperators, RealInput, Period30Param, MinMaxOutputs,
            (inps, p, dOut, _) => MinMax(inps[0].Span, ReadPeriod(p), dOut[0].Span, dOut[1].Span)));
        list.Add(new TaFunctionDef("MINMAXINDEX", GroupMathOperators, RealInput, Period30Param, MinMaxIndexOutputs,
            (inps, p, _, iOut) => MinMaxIndex(inps[0].Span, ReadPeriod(p), iOut[0].Span, iOut[1].Span)));
        list.Add(new TaFunctionDef("MULT", GroupMathOperators, TwoRealInputs, NoParams, RealOutput,
            (inps, _, dOut, _) => Mult(inps[0].Span, inps[1].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("SUB", GroupMathOperators, TwoRealInputs, NoParams, RealOutput,
            (inps, _, dOut, _) => Sub(inps[0].Span, inps[1].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("SUM", GroupMathOperators, RealInput, Period30Param, RealOutput,
            (inps, p, dOut, _) => Sum(inps[0].Span, ReadPeriod(p), dOut[0].Span)));

        // Math Transform (15)
        list.Add(new TaFunctionDef("ACOS", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Acos(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("ASIN", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Asin(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("ATAN", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Atan(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("CEIL", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Ceil(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("COS", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Cos(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("COSH", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Cosh(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("EXP", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Exp(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("FLOOR", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Floor(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("LN", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Ln(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("LOG10", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Log10(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("SIN", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Sin(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("SINH", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Sinh(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("SQRT", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Sqrt(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("TAN", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Tan(inps[0].Span, dOut[0].Span)));
        list.Add(new TaFunctionDef("TANH", GroupMathTransform, RealInput, NoParams, RealOutput,
            (inps, _, dOut, _) => Tanh(inps[0].Span, dOut[0].Span)));
    }

    private static int ReadPeriod(ReadOnlySpan<double> parameters)
    {
        double raw = parameters.Length > 0 ? parameters[0] : 30.0;
        TaHelpers.ValidateRange(raw, 2.0, 100_000.0, "timeperiod");
        return (int)raw;
    }

    // --- Math Operators ---

    public static int Add(ReadOnlySpan<double> real0, ReadOnlySpan<double> real1, Span<double> output)
    {
        int n = Math.Min(real0.Length, real1.Length);
        int i = 0;
        if (Vector.IsHardwareAccelerated && n >= Vector<double>.Count)
        {
            int step = Vector<double>.Count;
            int limit = n - step;
            for (; i <= limit; i += step)
                (new Vector<double>(real0[i..]) + new Vector<double>(real1[i..])).CopyTo(output[i..]);
        }
        for (; i < n; i++)
            output[i] = real0[i] + real1[i];
        return 0;
    }

    public static int Sub(ReadOnlySpan<double> real0, ReadOnlySpan<double> real1, Span<double> output)
    {
        int n = Math.Min(real0.Length, real1.Length);
        int i = 0;
        if (Vector.IsHardwareAccelerated && n >= Vector<double>.Count)
        {
            int step = Vector<double>.Count;
            int limit = n - step;
            for (; i <= limit; i += step)
                (new Vector<double>(real0[i..]) - new Vector<double>(real1[i..])).CopyTo(output[i..]);
        }
        for (; i < n; i++)
            output[i] = real0[i] - real1[i];
        return 0;
    }

    public static int Mult(ReadOnlySpan<double> real0, ReadOnlySpan<double> real1, Span<double> output)
    {
        int n = Math.Min(real0.Length, real1.Length);
        int i = 0;
        if (Vector.IsHardwareAccelerated && n >= Vector<double>.Count)
        {
            int step = Vector<double>.Count;
            int limit = n - step;
            for (; i <= limit; i += step)
                (new Vector<double>(real0[i..]) * new Vector<double>(real1[i..])).CopyTo(output[i..]);
        }
        for (; i < n; i++)
            output[i] = real0[i] * real1[i];
        return 0;
    }

    public static int Div(ReadOnlySpan<double> real0, ReadOnlySpan<double> real1, Span<double> output)
    {
        int n = Math.Min(real0.Length, real1.Length);
        int i = 0;
        if (Vector.IsHardwareAccelerated && n >= Vector<double>.Count)
        {
            int step = Vector<double>.Count;
            int limit = n - step;
            for (; i <= limit; i += step)
                (new Vector<double>(real0[i..]) / new Vector<double>(real1[i..])).CopyTo(output[i..]);
        }
        for (; i < n; i++)
            output[i] = real0[i] / real1[i];
        return 0;
    }

    public static int Max(ReadOnlySpan<double> real, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2, 100_000);
        int n = real.Length;
        int start = TaHelpers.FindFirstValid(real);
        if (timeperiod > n - start)
        {
            output.Fill(double.NaN);
            return n;
        }
        int begIdx = start + timeperiod - 1;
        TaHelpers.FillNaN(output, begIdx);
        int cap = (int)BitOperations.RoundUpToPowerOf2((uint)timeperiod);
        int mask = cap - 1;
        int[]? rented = cap > StackThreshold ? ArrayPool<int>.Shared.Rent(cap) : null;
        try
        {
            Span<int> dq = rented is not null ? rented.AsSpan(0, cap) : stackalloc int[cap];
            int head = 0, tail = 0;
            int lastNanIdx = -1;
            for (int i = start; i < begIdx; i++)
            {
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (tail > head && real[dq[(tail - 1) & mask]] <= v)
                        tail--;
                    dq[tail++ & mask] = i;
                }
            }
            int expire = start - 1;
            for (int i = begIdx; i < n; i++, expire++)
            {
                if (head < tail && dq[head & mask] <= expire)
                    head++;
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (tail > head && real[dq[(tail - 1) & mask]] <= v)
                        tail--;
                    dq[tail++ & mask] = i;
                }
                output[i] = lastNanIdx > expire ? double.NaN : real[dq[head & mask]];
            }
        }
        finally
        {
            if (rented is not null)
                ArrayPool<int>.Shared.Return(rented);
        }
        return begIdx;
    }

    public static int MaxIndex(ReadOnlySpan<double> real, int timeperiod, Span<int> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2, 100_000);
        int n = real.Length;
        int start = TaHelpers.FindFirstValid(real);
        if (timeperiod > n - start)
        {
            output.Fill(0);
            return n;
        }
        int begIdx = start + timeperiod - 1;
        TaHelpers.FillZero(output, begIdx);
        int cap = (int)BitOperations.RoundUpToPowerOf2((uint)timeperiod);
        int mask = cap - 1;
        int[]? rented = cap > StackThreshold ? ArrayPool<int>.Shared.Rent(cap) : null;
        try
        {
            Span<int> dq = rented is not null ? rented.AsSpan(0, cap) : stackalloc int[cap];
            int head = 0, tail = 0;
            int lastNanIdx = -1;
            for (int i = start; i < begIdx; i++)
            {
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (tail > head && real[dq[(tail - 1) & mask]] <= v)
                        tail--;
                    dq[tail++ & mask] = i;
                }
            }
            int expire = start - 1;
            for (int i = begIdx; i < n; i++, expire++)
            {
                if (head < tail && dq[head & mask] <= expire)
                    head++;
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (tail > head && real[dq[(tail - 1) & mask]] <= v)
                        tail--;
                    dq[tail++ & mask] = i;
                }
                output[i] = lastNanIdx > expire ? int.MinValue : dq[head & mask];
            }
        }
        finally
        {
            if (rented is not null)
                ArrayPool<int>.Shared.Return(rented);
        }
        return begIdx;
    }

    public static int Min(ReadOnlySpan<double> real, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2, 100_000);
        int n = real.Length;
        int start = TaHelpers.FindFirstValid(real);
        if (timeperiod > n - start)
        {
            output.Fill(double.NaN);
            return n;
        }
        int begIdx = start + timeperiod - 1;
        TaHelpers.FillNaN(output, begIdx);
        int cap = (int)BitOperations.RoundUpToPowerOf2((uint)timeperiod);
        int mask = cap - 1;
        int[]? rented = cap > StackThreshold ? ArrayPool<int>.Shared.Rent(cap) : null;
        try
        {
            Span<int> dq = rented is not null ? rented.AsSpan(0, cap) : stackalloc int[cap];
            int head = 0, tail = 0;
            int lastNanIdx = -1;
            for (int i = start; i < begIdx; i++)
            {
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (tail > head && real[dq[(tail - 1) & mask]] >= v)
                        tail--;
                    dq[tail++ & mask] = i;
                }
            }
            int expire = start - 1;
            for (int i = begIdx; i < n; i++, expire++)
            {
                if (head < tail && dq[head & mask] <= expire)
                    head++;
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (tail > head && real[dq[(tail - 1) & mask]] >= v)
                        tail--;
                    dq[tail++ & mask] = i;
                }
                output[i] = lastNanIdx > expire ? double.NaN : real[dq[head & mask]];
            }
        }
        finally
        {
            if (rented is not null)
                ArrayPool<int>.Shared.Return(rented);
        }
        return begIdx;
    }

    public static int MinIndex(ReadOnlySpan<double> real, int timeperiod, Span<int> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2, 100_000);
        int n = real.Length;
        int start = TaHelpers.FindFirstValid(real);
        if (timeperiod > n - start)
        {
            output.Fill(0);
            return n;
        }
        int begIdx = start + timeperiod - 1;
        TaHelpers.FillZero(output, begIdx);
        int cap = (int)BitOperations.RoundUpToPowerOf2((uint)timeperiod);
        int mask = cap - 1;
        int[]? rented = cap > StackThreshold ? ArrayPool<int>.Shared.Rent(cap) : null;
        try
        {
            Span<int> dq = rented is not null ? rented.AsSpan(0, cap) : stackalloc int[cap];
            int head = 0, tail = 0;
            int lastNanIdx = -1;
            for (int i = start; i < begIdx; i++)
            {
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (tail > head && real[dq[(tail - 1) & mask]] >= v)
                        tail--;
                    dq[tail++ & mask] = i;
                }
            }
            int expire = start - 1;
            for (int i = begIdx; i < n; i++, expire++)
            {
                if (head < tail && dq[head & mask] <= expire)
                    head++;
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (tail > head && real[dq[(tail - 1) & mask]] >= v)
                        tail--;
                    dq[tail++ & mask] = i;
                }
                output[i] = lastNanIdx > expire ? int.MinValue : dq[head & mask];
            }
        }
        finally
        {
            if (rented is not null)
                ArrayPool<int>.Shared.Return(rented);
        }
        return begIdx;
    }

    public static int MinMax(ReadOnlySpan<double> real, int timeperiod, Span<double> outMin, Span<double> outMax)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2, 100_000);
        int n = real.Length;
        int start = TaHelpers.FindFirstValid(real);
        if (timeperiod > n - start)
        {
            outMin.Fill(double.NaN);
            outMax.Fill(double.NaN);
            return n;
        }
        int begIdx = start + timeperiod - 1;
        TaHelpers.FillNaN(outMin, begIdx);
        TaHelpers.FillNaN(outMax, begIdx);
        int cap = (int)BitOperations.RoundUpToPowerOf2((uint)timeperiod);
        int mask = cap - 1;
        int[]? rented = cap > StackThreshold ? ArrayPool<int>.Shared.Rent(cap * 2) : null;
        try
        {
            Span<int> buf = rented is not null ? rented.AsSpan(0, cap * 2) : stackalloc int[cap * 2];
            Span<int> minDq = buf[..cap];
            Span<int> maxDq = buf[cap..];
            int minHead = 0, minTail = 0;
            int maxHead = 0, maxTail = 0;
            int lastNanIdx = -1;
            for (int i = start; i < begIdx; i++)
            {
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (minTail > minHead && real[minDq[(minTail - 1) & mask]] >= v)
                        minTail--;
                    minDq[minTail++ & mask] = i;
                    while (maxTail > maxHead && real[maxDq[(maxTail - 1) & mask]] <= v)
                        maxTail--;
                    maxDq[maxTail++ & mask] = i;
                }
            }
            int expire = start - 1;
            for (int i = begIdx; i < n; i++, expire++)
            {
                if (minHead < minTail && minDq[minHead & mask] <= expire)
                    minHead++;
                if (maxHead < maxTail && maxDq[maxHead & mask] <= expire)
                    maxHead++;
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (minTail > minHead && real[minDq[(minTail - 1) & mask]] >= v)
                        minTail--;
                    minDq[minTail++ & mask] = i;
                    while (maxTail > maxHead && real[maxDq[(maxTail - 1) & mask]] <= v)
                        maxTail--;
                    maxDq[maxTail++ & mask] = i;
                }
                if (lastNanIdx > expire)
                {
                    outMin[i] = double.NaN;
                    outMax[i] = double.NaN;
                }
                else
                {
                    outMin[i] = real[minDq[minHead & mask]];
                    outMax[i] = real[maxDq[maxHead & mask]];
                }
            }
        }
        finally
        {
            if (rented is not null)
                ArrayPool<int>.Shared.Return(rented);
        }
        return begIdx;
    }

    public static int MinMaxIndex(ReadOnlySpan<double> real, int timeperiod, Span<int> outMinIdx, Span<int> outMaxIdx)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2, 100_000);
        int n = real.Length;
        int start = TaHelpers.FindFirstValid(real);
        if (timeperiod > n - start)
        {
            outMinIdx.Fill(0);
            outMaxIdx.Fill(0);
            return n;
        }
        int begIdx = start + timeperiod - 1;
        TaHelpers.FillZero(outMinIdx, begIdx);
        TaHelpers.FillZero(outMaxIdx, begIdx);
        int cap = (int)BitOperations.RoundUpToPowerOf2((uint)timeperiod);
        int mask = cap - 1;
        int[]? rented = cap > StackThreshold ? ArrayPool<int>.Shared.Rent(cap * 2) : null;
        try
        {
            Span<int> buf = rented is not null ? rented.AsSpan(0, cap * 2) : stackalloc int[cap * 2];
            Span<int> minDq = buf[..cap];
            Span<int> maxDq = buf[cap..];
            int minHead = 0, minTail = 0;
            int maxHead = 0, maxTail = 0;
            int lastNanIdx = -1;
            for (int i = start; i < begIdx; i++)
            {
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (minTail > minHead && real[minDq[(minTail - 1) & mask]] >= v)
                        minTail--;
                    minDq[minTail++ & mask] = i;
                    while (maxTail > maxHead && real[maxDq[(maxTail - 1) & mask]] <= v)
                        maxTail--;
                    maxDq[maxTail++ & mask] = i;
                }
            }
            int expire = start - 1;
            for (int i = begIdx; i < n; i++, expire++)
            {
                if (minHead < minTail && minDq[minHead & mask] <= expire)
                    minHead++;
                if (maxHead < maxTail && maxDq[maxHead & mask] <= expire)
                    maxHead++;
                double v = real[i];
                if (!double.IsFinite(v))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (minTail > minHead && real[minDq[(minTail - 1) & mask]] >= v)
                        minTail--;
                    minDq[minTail++ & mask] = i;
                    while (maxTail > maxHead && real[maxDq[(maxTail - 1) & mask]] <= v)
                        maxTail--;
                    maxDq[maxTail++ & mask] = i;
                }
                if (lastNanIdx > expire)
                {
                    outMinIdx[i] = int.MinValue;
                    outMaxIdx[i] = int.MinValue;
                }
                else
                {
                    outMinIdx[i] = minDq[minHead & mask];
                    outMaxIdx[i] = maxDq[maxHead & mask];
                }
            }
        }
        finally
        {
            if (rented is not null)
                ArrayPool<int>.Shared.Return(rented);
        }
        return begIdx;
    }

    public static int Sum(ReadOnlySpan<double> real, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2, 100_000);
        int n = real.Length;
        int start = TaHelpers.FindFirstValid(real);
        if (timeperiod > n - start)
        {
            output.Fill(double.NaN);
            return n;
        }
        int begIdx = start + timeperiod - 1;
        TaHelpers.FillNaN(output, begIdx);
        double sum = 0.0;
        int nanCount = 0;
        for (int i = start; i < begIdx; i++)
        {
            double v = real[i];
            if (double.IsFinite(v)) sum += v;
            else nanCount++;
        }
        int trailing = start;
        for (int i = begIdx; i < n; i++)
        {
            double v = real[i];
            if (double.IsFinite(v)) sum += v;
            else nanCount++;
            output[i] = nanCount > 0 ? double.NaN : sum;
            double old = real[trailing++];
            if (double.IsFinite(old)) sum -= old;
            else nanCount--;
        }
        return begIdx;
    }

    // --- Math Transform ---

    public static int Acos(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Acos(real[i]);
        return 0;
    }

    public static int Asin(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Asin(real[i]);
        return 0;
    }

    public static int Atan(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Atan(real[i]);
        return 0;
    }

    public static int Ceil(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Ceiling(real[i]);
        return 0;
    }

    public static int Cos(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Cos(real[i]);
        return 0;
    }

    public static int Cosh(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Cosh(real[i]);
        return 0;
    }

    public static int Exp(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Exp(real[i]);
        return 0;
    }

    public static int Floor(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Floor(real[i]);
        return 0;
    }

    public static int Ln(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Log(real[i]);
        return 0;
    }

    public static int Log10(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Log10(real[i]);
        return 0;
    }

    public static int Sin(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Sin(real[i]);
        return 0;
    }

    public static int Sinh(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Sinh(real[i]);
        return 0;
    }

    public static int Sqrt(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Sqrt(real[i]);
        return 0;
    }

    public static int Tan(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Tan(real[i]);
        return 0;
    }

    public static int Tanh(ReadOnlySpan<double> real, Span<double> output)
    {
        int n = real.Length;
        for (int i = 0; i < n; i++)
            output[i] = Math.Tanh(real[i]);
        return 0;
    }
}
