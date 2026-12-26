using System.Runtime.CompilerServices;

namespace RePark.Ta;

public static class TaHelpers
{
    public const double Epsilon = 1e-14;
    public const double Rad2Deg = 180.0 / Math.PI;
    public const double Deg2Rad = Math.PI / 180.0;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsZero(double v) => v > -Epsilon && v < Epsilon;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static double PerToK(int period) => 2.0 / (period + 1);

    public static void FillNaN(Span<double> output, int count)
    {
        if (count > 0) output[..Math.Min(count, output.Length)].Fill(double.NaN);
    }

    public static void FillZero(Span<int> output, int count)
    {
        if (count > 0) output[..Math.Min(count, output.Length)].Fill(0);
    }

    public static int FindFirstValid(ReadOnlySpan<double> a)
    {
        for (int i = 0; i < a.Length; i++)
            if (double.IsFinite(a[i])) return i;
        return a.Length;
    }

    public static int FindFirstValid(ReadOnlySpan<double> a, ReadOnlySpan<double> b)
    {
        int n = Math.Min(a.Length, b.Length);
        for (int i = 0; i < n; i++)
            if (double.IsFinite(a[i]) && double.IsFinite(b[i])) return i;
        return n;
    }

    public static int FindFirstValid(ReadOnlySpan<double> a, ReadOnlySpan<double> b, ReadOnlySpan<double> c)
    {
        int n = Math.Min(a.Length, Math.Min(b.Length, c.Length));
        for (int i = 0; i < n; i++)
            if (double.IsFinite(a[i]) && double.IsFinite(b[i]) && double.IsFinite(c[i])) return i;
        return n;
    }

    public static int FindFirstValid(ReadOnlySpan<double> a, ReadOnlySpan<double> b, ReadOnlySpan<double> c, ReadOnlySpan<double> d)
    {
        int n = Math.Min(Math.Min(a.Length, b.Length), Math.Min(c.Length, d.Length));
        for (int i = 0; i < n; i++)
            if (double.IsFinite(a[i]) && double.IsFinite(b[i]) && double.IsFinite(c[i]) && double.IsFinite(d[i])) return i;
        return n;
    }

    public static void ValidatePeriod(int period, int min = 1, int max = 100_000, string name = "timeperiod")
    {
        if (period < min || period > max)
            throw new ArgumentOutOfRangeException(name, $"Parameter '{name}' must be in [{min}, {max}], got {period}.");
    }

    public static void ValidateRange(double value, double min, double max, string name)
    {
        if (double.IsNaN(value) || value < min || value > max)
            throw new ArgumentOutOfRangeException(name, $"Parameter '{name}' must be in [{min}, {max}], got {value}.");
    }

    /// <summary>Core aligned SMA writing [start + period - 1 .. n - 1] and returning first valid index.</summary>
    public static int SmaCore(ReadOnlySpan<double> input, int start, int period, Span<double> output)
    {
        int n = input.Length;
        int begIdx = start + period - 1;
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        FillNaN(output, begIdx);
        if (period == 1)
        {
            input[start..n].CopyTo(output[start..n]);
            return start;
        }
        double sum = 0.0;
        for (int i = start; i < begIdx; i++) sum += input[i];
        int trailing = start;
        for (int i = begIdx; i < n; i++)
        {
            sum += input[i];
            output[i] = sum / period;
            sum -= input[trailing++];
        }
        return begIdx;
    }

    /// <summary>Core aligned EMA with explicit smoothing constant k, seeded by SMA of first period bars.</summary>
    public static int EmaCore(ReadOnlySpan<double> input, int start, int period, double k, Span<double> output)
    {
        int n = input.Length;
        int begIdx = start + period - 1;
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        FillNaN(output, begIdx);
        double sum = 0.0;
        for (int i = start; i <= begIdx; i++) sum += input[i];
        double prev = sum / period;
        output[begIdx] = prev;
        double oneMinusK = 1.0 - k;
        for (int i = begIdx + 1; i < n; i++)
        {
            prev = (input[i] - prev) * k + prev;
            _ = oneMinusK;
            output[i] = prev;
        }
        return begIdx;
    }

    /// <summary>Core aligned population variance (ddof=0, TA-Lib VAR).</summary>
    public static int VarCore(ReadOnlySpan<double> input, int start, int period, Span<double> output)
    {
        int n = input.Length;
        int begIdx = start + period - 1;
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        FillNaN(output, begIdx);
        if (period == 1)
        {
            output[start..n].Fill(0.0);
            return start;
        }
        double sum1 = 0.0, sum2 = 0.0;
        for (int i = start; i < begIdx; i++)
        {
            double v = input[i];
            sum1 += v;
            sum2 += v * v;
        }
        int trailing = start;
        for (int i = begIdx; i < n; i++)
        {
            double v = input[i];
            sum1 += v;
            sum2 += v * v;
            double mean = sum1 / period;
            double variance = sum2 / period - mean * mean;
            output[i] = variance > 0.0 ? variance : 0.0;
            double old = input[trailing++];
            sum1 -= old;
            sum2 -= old * old;
        }
        return begIdx;
    }

    /// <summary>Core aligned True Range (lookback = 1 from start).</summary>
    public static int TrueRangeCore(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int start, Span<double> output)
    {
        int n = close.Length;
        int begIdx = start + 1;
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        FillNaN(output, begIdx);
        for (int i = begIdx; i < n; i++)
        {
            double h = high[i], l = low[i], pc = close[i - 1];
            double g = h - l;
            double v2 = Math.Abs(pc - h);
            if (v2 > g) g = v2;
            double v3 = Math.Abs(pc - l);
            if (v3 > g) g = v3;
            output[i] = g;
        }
        return begIdx;
    }
}
