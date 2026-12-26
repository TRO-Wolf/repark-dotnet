using System.Buffers;
using System.Numerics;

namespace RePark.Ta;

public static class OverlapIndicators
{
    private const double RealMin = -3e37;
    private const double RealMax = 3e37;

    public static int MaCore(ReadOnlySpan<double> input, int start, int period, MAType maType, Span<double> output)
    {
        TaHelpers.ValidatePeriod(period, 1, 100_000);
        ValidateMaType(maType);

        int n = input.Length;
        if (start >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        if (period == 1)
        {
            TaHelpers.FillNaN(output, start);
            for (int i = start; i < n; i++)
                output[i] = double.IsFinite(input[i]) ? input[i] : double.NaN;
            return start;
        }

        return maType switch
        {
            MAType.Sma => TaHelpers.SmaCore(input, start, period, output),
            MAType.Ema => TaHelpers.EmaCore(input, start, period, TaHelpers.PerToK(period), output),
            MAType.Wma => WmaCore(input, start, period, output),
            MAType.Dema => DemaCore(input, start, period, output),
            MAType.Tema => TemaCore(input, start, period, output),
            MAType.Trima => TrimaCore(input, start, period, output),
            MAType.Kama => KamaCore(input, start, period, output),
            MAType.Mama => MamaCore(input, start, 0.5, 0.05, output, Span<double>.Empty),
            MAType.T3 => T3Core(input, start, period, 0.7, output),
            _ => throw new ArgumentOutOfRangeException(nameof(maType), $"Parameter 'matype' must be in [0, 8], got {(int)maType}."),
        };
    }

    public static int WmaCore(ReadOnlySpan<double> input, int start, int period, Span<double> output)
    {
        TaHelpers.ValidatePeriod(period, 1, 100_000);
        int n = input.Length;
        int begIdx = start + period - 1;
        if (start >= n || begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        TaHelpers.FillNaN(output, begIdx);
        if (period == 1)
        {
            for (int i = start; i < n; i++)
                output[i] = double.IsFinite(input[i]) ? input[i] : double.NaN;
            return start;
        }

        double divider = (double)period * (period + 1) * 0.5;
        int lastNanIdx = -1;
        for (int i = start; i < begIdx; i++)
            if (!double.IsFinite(input[i])) lastNanIdx = i;

        double periodSub = 0.0;
        double periodSum = 0.0;
        int trailingIdx = start;
        double trailingValue = 0.0;
        bool needReinit = true;

        for (int inIdx = begIdx; inIdx < n; inIdx++)
        {
            double val = input[inIdx];
            if (!double.IsFinite(val))
                lastNanIdx = inIdx;

            if (lastNanIdx > inIdx - period)
            {
                output[inIdx] = double.NaN;
                needReinit = true;
                continue;
            }

            if (needReinit)
            {
                int winStart = inIdx - period + 1;
                periodSub = 0.0;
                periodSum = 0.0;
                for (int k = 0; k < period; k++)
                {
                    double v = input[winStart + k];
                    periodSub += v;
                    periodSum += v * (k + 1);
                }
                output[inIdx] = periodSum / divider;
                periodSum -= periodSub;
                trailingValue = input[winStart];
                trailingIdx = winStart + 1;
                needReinit = false;
            }
            else
            {
                periodSub += val;
                periodSub -= trailingValue;
                periodSum += val * period;
                trailingValue = input[trailingIdx++];
                output[inIdx] = periodSum / divider;
                periodSum -= periodSub;
            }
        }
        return begIdx;
    }

    public static int DemaCore(ReadOnlySpan<double> input, int start, int period, Span<double> output)
    {
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        int n = input.Length;
        int lookback = 2 * (period - 1);
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        double k = TaHelpers.PerToK(period);
        double[] rented = ArrayPool<double>.Shared.Rent(n);
        try
        {
            Span<double> ema1 = rented.AsSpan(0, n);
            int beg1 = TaHelpers.EmaCore(input, start, period, k, ema1);
            int beg2 = TaHelpers.EmaCore(ema1, beg1, period, k, output);
            for (int i = beg2; i < n; i++)
                output[i] = 2.0 * ema1[i] - output[i];
            return beg2;
        }
        finally
        {
            ArrayPool<double>.Shared.Return(rented);
        }
    }

    public static int TemaCore(ReadOnlySpan<double> input, int start, int period, Span<double> output)
    {
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        int n = input.Length;
        int lookback = 3 * (period - 1);
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        double k = TaHelpers.PerToK(period);
        double[] rented1 = ArrayPool<double>.Shared.Rent(n);
        double[]? rented2 = null;
        try
        {
            rented2 = ArrayPool<double>.Shared.Rent(n);
            Span<double> ema1 = rented1.AsSpan(0, n);
            Span<double> ema2 = rented2.AsSpan(0, n);
            int beg1 = TaHelpers.EmaCore(input, start, period, k, ema1);
            int beg2 = TaHelpers.EmaCore(ema1, beg1, period, k, ema2);
            int beg3 = TaHelpers.EmaCore(ema2, beg2, period, k, output);
            for (int i = beg3; i < n; i++)
                output[i] = output[i] + 3.0 * ema1[i] - 3.0 * ema2[i];
            return beg3;
        }
        finally
        {
            ArrayPool<double>.Shared.Return(rented1);
            if (rented2 is not null)
                ArrayPool<double>.Shared.Return(rented2);
        }
    }

    public static int TrimaCore(ReadOnlySpan<double> input, int start, int period, Span<double> output)
    {
        TaHelpers.ValidatePeriod(period, 1, 100_000);
        int n = input.Length;
        int begIdx = start + period - 1;
        if (start >= n || begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        TaHelpers.FillNaN(output, begIdx);
        if (period == 1)
        {
            for (int i = start; i < n; i++)
                output[i] = double.IsFinite(input[i]) ? input[i] : double.NaN;
            return start;
        }

        int half = period >> 1;
        int lastNanIdx = -1;
        for (int i = start; i < begIdx; i++)
            if (!double.IsFinite(input[i])) lastNanIdx = i;

        int trailingIdx = start;
        int middleIdx = start;
        double numerator = 0.0;
        double numeratorSub = 0.0;
        double numeratorAdd = 0.0;
        bool needReinit = true;

        if ((period & 1) == 1)
        {
            double factor = 1.0 / ((double)(half + 1) * (half + 1));
            for (int todayIdx = begIdx; todayIdx < n; todayIdx++)
            {
                if (!double.IsFinite(input[todayIdx]))
                    lastNanIdx = todayIdx;

                if (lastNanIdx > todayIdx - period)
                {
                    output[todayIdx] = double.NaN;
                    needReinit = true;
                    continue;
                }

                if (needReinit)
                {
                    int winStart = todayIdx - period + 1;
                    trailingIdx = winStart;
                    middleIdx = winStart + half;
                    numerator = 0.0;
                    numeratorSub = 0.0;
                    numeratorAdd = 0.0;
                    for (int j = 0; j <= half; j++)
                    {
                        double val = input[winStart + j];
                        numeratorSub += val;
                        numerator += val * (j + 1);
                    }
                    for (int j = 1; j <= half; j++)
                    {
                        double val = input[middleIdx + j];
                        numeratorAdd += val;
                        numerator += val * (half + 1 - j);
                    }
                    output[todayIdx] = numerator * factor;
                    needReinit = false;
                }
                else
                {
                    numerator -= numeratorSub;
                    numeratorSub -= input[trailingIdx++];
                    double midVal = input[++middleIdx];
                    numeratorSub += midVal;

                    numeratorAdd += input[todayIdx];
                    numerator += numeratorAdd;
                    numeratorAdd -= midVal;

                    output[todayIdx] = numerator * factor;
                }
            }
        }
        else
        {
            double factor = 1.0 / ((double)half * (half + 1));
            for (int todayIdx = begIdx; todayIdx < n; todayIdx++)
            {
                if (!double.IsFinite(input[todayIdx]))
                    lastNanIdx = todayIdx;

                if (lastNanIdx > todayIdx - period)
                {
                    output[todayIdx] = double.NaN;
                    needReinit = true;
                    continue;
                }

                if (needReinit)
                {
                    int winStart = todayIdx - period + 1;
                    trailingIdx = winStart;
                    middleIdx = winStart + half - 1;
                    numerator = 0.0;
                    numeratorSub = 0.0;
                    numeratorAdd = 0.0;
                    for (int j = 0; j < half; j++)
                    {
                        double val = input[winStart + j];
                        numeratorSub += val;
                        numerator += val * (j + 1);
                    }
                    for (int j = 0; j < half; j++)
                    {
                        double val = input[middleIdx + 1 + j];
                        numeratorAdd += val;
                        numerator += val * (half - j);
                    }
                    output[todayIdx] = numerator * factor;
                    needReinit = false;
                }
                else
                {
                    numerator -= numeratorSub;
                    numeratorSub -= input[trailingIdx++];
                    double midVal = input[++middleIdx];
                    numeratorSub += midVal;

                    numeratorAdd -= midVal;
                    numeratorAdd += input[todayIdx];
                    numerator += numeratorAdd;

                    output[todayIdx] = numerator * factor;
                }
            }
        }

        return begIdx;
    }

    public static int KamaCore(ReadOnlySpan<double> input, int start, int period, Span<double> output)
    {
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        int n = input.Length;
        int begIdx = start + period;
        if (start >= n || begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        TaHelpers.FillNaN(output, begIdx);

        const double slowSc = 2.0 / 31.0;
        const double diffSc = (2.0 / 3.0) - slowSc;

        int lastNanIdx = -1;
        for (int i = start; i < begIdx; i++)
            if (!double.IsFinite(input[i])) lastNanIdx = i;

        double sumRoc1 = 0.0;
        int trailingIdx = start;
        double trailingValue = 0.0;
        double prevKama = 0.0;
        bool needReinit = true;

        for (int today = begIdx; today < n; today++)
        {
            if (!double.IsFinite(input[today]))
                lastNanIdx = today;

            int winStart = today - period;
            if (lastNanIdx >= winStart)
            {
                output[today] = double.NaN;
                needReinit = true;
                continue;
            }

            if (needReinit)
            {
                sumRoc1 = 0.0;
                for (int i = winStart; i < today; i++)
                    sumRoc1 += Math.Abs(input[i + 1] - input[i]);
                trailingIdx = winStart;
                trailingValue = input[trailingIdx++];
                prevKama = input[today - 1];
                needReinit = false;
            }
            else
            {
                sumRoc1 -= Math.Abs(trailingValue - input[trailingIdx]);
                trailingValue = input[trailingIdx++];
                sumRoc1 += Math.Abs(input[today] - input[today - 1]);
                if (sumRoc1 < 0.0) sumRoc1 = 0.0;
            }

            double periodRoc = Math.Abs(input[today] - trailingValue);
            double er = (sumRoc1 <= periodRoc || TaHelpers.IsZero(sumRoc1)) ? 1.0 : periodRoc / sumRoc1;
            double sc = er * diffSc + slowSc;
            sc *= sc;
            prevKama = (input[today] - prevKama) * sc + prevKama;
            output[today] = prevKama;
        }

        return begIdx;
    }

    public static int MamaCore(
        ReadOnlySpan<double> input,
        int start,
        double fastLimit,
        double slowLimit,
        Span<double> mamaOut,
        Span<double> famaOut)
    {
        TaHelpers.ValidateRange(fastLimit, 0.01, 0.99, "fastlimit");
        TaHelpers.ValidateRange(slowLimit, 0.01, 0.99, "slowlimit");

        int n = input.Length;
        int begIdx = start + 32;
        if (start >= n || begIdx >= n)
        {
            mamaOut.Fill(double.NaN);
            if (!famaOut.IsEmpty) famaOut.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(mamaOut, begIdx);
        if (!famaOut.IsEmpty) TaHelpers.FillNaN(famaOut, begIdx);

        int trailingWmaIdx = start;
        int today = start;
        bool hasNonFinite = false;

        double tempReal = input[today++];
        if (!double.IsFinite(tempReal)) hasNonFinite = true;
        double periodWmaSub = tempReal;
        double periodWmaSum = tempReal;
        tempReal = input[today++];
        if (!double.IsFinite(tempReal)) hasNonFinite = true;
        periodWmaSub += tempReal;
        periodWmaSum += tempReal * 2.0;
        tempReal = input[today++];
        if (!double.IsFinite(tempReal)) hasNonFinite = true;
        periodWmaSub += tempReal;
        periodWmaSum += tempReal * 3.0;
        double trailingWmaValue = 0.0;

        for (int k = 0; k < 9; k++)
        {
            double price = input[today++];
            if (!double.IsFinite(price)) hasNonFinite = true;
            periodWmaSub += price;
            periodWmaSub -= trailingWmaValue;
            periodWmaSum += price * 4.0;
            trailingWmaValue = input[trailingWmaIdx++];
            periodWmaSum -= periodWmaSub;
        }

        HilbertVar detrender = default;
        HilbertVar q1 = default;
        HilbertVar jI = default;
        HilbertVar jQ = default;

        int hilbertIdx = 0;
        double period = 0.0;
        double prevI2 = 0.0;
        double prevQ2 = 0.0;
        double re = 0.0;
        double im = 0.0;
        double i1ForOddPrev2 = 0.0;
        double i1ForOddPrev3 = 0.0;
        double i1ForEvenPrev2 = 0.0;
        double i1ForEvenPrev3 = 0.0;
        double prevPhase = 0.0;
        double mama = 0.0;
        double fama = 0.0;

        while (today < n)
        {
            double todayValue = input[today];
            if (!double.IsFinite(todayValue)) hasNonFinite = true;
            if (hasNonFinite)
            {
                if (today >= begIdx)
                {
                    mamaOut[today] = double.NaN;
                    if (!famaOut.IsEmpty) famaOut[today] = double.NaN;
                }
                today++;
                continue;
            }

            double adjustedPrevPeriod = 0.075 * period + 0.54;

            periodWmaSub += todayValue;
            periodWmaSub -= trailingWmaValue;
            periodWmaSum += todayValue * 4.0;
            trailingWmaValue = input[trailingWmaIdx++];
            double smoothedValue = periodWmaSum * 0.1;
            periodWmaSum -= periodWmaSub;

            double i2;
            double q2;
            double phase;

            if (((today - start) & 1) == 0)
            {
                double det = detrender.UpdateEven(smoothedValue, hilbertIdx, adjustedPrevPeriod);
                double q1Val = q1.UpdateEven(det, hilbertIdx, adjustedPrevPeriod);
                double jIVal = jI.UpdateEven(i1ForEvenPrev3, hilbertIdx, adjustedPrevPeriod);
                double jQVal = jQ.UpdateEven(q1Val, hilbertIdx, adjustedPrevPeriod);
                if (++hilbertIdx == 3) hilbertIdx = 0;

                q2 = 0.2 * (q1Val + jIVal) + 0.8 * prevQ2;
                i2 = 0.2 * (i1ForEvenPrev3 - jQVal) + 0.8 * prevI2;

                i1ForOddPrev3 = i1ForOddPrev2;
                i1ForOddPrev2 = det;

                phase = i1ForEvenPrev3 != 0.0 ? Math.Atan(q1Val / i1ForEvenPrev3) * TaHelpers.Rad2Deg : 0.0;
            }
            else
            {
                double det = detrender.UpdateOdd(smoothedValue, hilbertIdx, adjustedPrevPeriod);
                double q1Val = q1.UpdateOdd(det, hilbertIdx, adjustedPrevPeriod);
                double jIVal = jI.UpdateOdd(i1ForOddPrev3, hilbertIdx, adjustedPrevPeriod);
                double jQVal = jQ.UpdateOdd(q1Val, hilbertIdx, adjustedPrevPeriod);

                q2 = 0.2 * (q1Val + jIVal) + 0.8 * prevQ2;
                i2 = 0.2 * (i1ForOddPrev3 - jQVal) + 0.8 * prevI2;

                i1ForEvenPrev3 = i1ForEvenPrev2;
                i1ForEvenPrev2 = det;

                phase = i1ForOddPrev3 != 0.0 ? Math.Atan(q1Val / i1ForOddPrev3) * TaHelpers.Rad2Deg : 0.0;
            }

            double deltaPhase = prevPhase - phase;
            prevPhase = phase;
            if (deltaPhase < 1.0) deltaPhase = 1.0;

            double alpha;
            if (deltaPhase > 1.0)
            {
                alpha = fastLimit / deltaPhase;
                if (alpha < slowLimit) alpha = slowLimit;
            }
            else
            {
                alpha = fastLimit;
            }

            mama = alpha * todayValue + (1.0 - alpha) * mama;
            double famaAlpha = alpha * 0.5;
            fama = famaAlpha * mama + (1.0 - famaAlpha) * fama;

            if (today >= begIdx)
            {
                mamaOut[today] = mama;
                if (!famaOut.IsEmpty) famaOut[today] = fama;
            }

            re = 0.2 * (i2 * prevI2 + q2 * prevQ2) + 0.8 * re;
            im = 0.2 * (i2 * prevQ2 - q2 * prevI2) + 0.8 * im;
            prevQ2 = q2;
            prevI2 = i2;

            double prevPeriod = period;
            if (im != 0.0 && re != 0.0)
                period = 360.0 / (Math.Atan(im / re) * TaHelpers.Rad2Deg);

            double maxPeriod = 1.5 * prevPeriod;
            if (period > maxPeriod) period = maxPeriod;
            double minPeriod = 0.67 * prevPeriod;
            if (period < minPeriod) period = minPeriod;
            if (period < 6.0) period = 6.0;
            else if (period > 50.0) period = 50.0;
            period = 0.2 * period + 0.8 * prevPeriod;

            today++;
        }

        return begIdx;
    }

    public static int T3Core(ReadOnlySpan<double> input, int start, int period, double vFactor, Span<double> output)
    {
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        TaHelpers.ValidateRange(vFactor, 0.0, 1.0, "vfactor");

        int n = input.Length;
        int lookback = 6 * (period - 1);
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + lookback;
        TaHelpers.FillNaN(output, begIdx);

        double k = TaHelpers.PerToK(period);
        double oneMinusK = 1.0 - k;
        int today = start;

        double sum = 0.0;
        for (int i = 0; i < period; i++)
            sum += input[today++];
        double e1 = sum / period;

        sum = e1;
        for (int i = 1; i < period; i++)
        {
            e1 = k * input[today++] + oneMinusK * e1;
            sum += e1;
        }
        double e2 = sum / period;

        sum = e2;
        for (int i = 1; i < period; i++)
        {
            e1 = k * input[today++] + oneMinusK * e1;
            e2 = k * e1 + oneMinusK * e2;
            sum += e2;
        }
        double e3 = sum / period;

        sum = e3;
        for (int i = 1; i < period; i++)
        {
            e1 = k * input[today++] + oneMinusK * e1;
            e2 = k * e1 + oneMinusK * e2;
            e3 = k * e2 + oneMinusK * e3;
            sum += e3;
        }
        double e4 = sum / period;

        sum = e4;
        for (int i = 1; i < period; i++)
        {
            e1 = k * input[today++] + oneMinusK * e1;
            e2 = k * e1 + oneMinusK * e2;
            e3 = k * e2 + oneMinusK * e3;
            e4 = k * e3 + oneMinusK * e4;
            sum += e4;
        }
        double e5 = sum / period;

        sum = e5;
        for (int i = 1; i < period; i++)
        {
            e1 = k * input[today++] + oneMinusK * e1;
            e2 = k * e1 + oneMinusK * e2;
            e3 = k * e2 + oneMinusK * e3;
            e4 = k * e3 + oneMinusK * e4;
            e5 = k * e4 + oneMinusK * e5;
            sum += e5;
        }
        double e6 = sum / period;

        double v2 = vFactor * vFactor;
        double c1 = -v2 * vFactor;
        double c2 = 3.0 * (v2 - c1);
        double c3 = -6.0 * v2 - 3.0 * (vFactor - c1);
        double c4 = 1.0 + 3.0 * vFactor - c1 + 3.0 * v2;

        output[begIdx] = c1 * e6 + c2 * e5 + c3 * e4 + c4 * e3;
        for (; today < n; today++)
        {
            e1 = k * input[today] + oneMinusK * e1;
            e2 = k * e1 + oneMinusK * e2;
            e3 = k * e2 + oneMinusK * e3;
            e4 = k * e3 + oneMinusK * e4;
            e5 = k * e4 + oneMinusK * e5;
            e6 = k * e5 + oneMinusK * e6;
            output[today] = c1 * e6 + c2 * e5 + c3 * e4 + c4 * e3;
        }

        return begIdx;
    }

    public static int MavpCore(
        ReadOnlySpan<double> real,
        ReadOnlySpan<double> periods,
        int minPeriod,
        int maxPeriod,
        MAType maType,
        Span<double> output)
    {
        TaHelpers.ValidatePeriod(minPeriod, 2, 100_000, "minperiod");
        TaHelpers.ValidatePeriod(maxPeriod, 2, 100_000, "maxperiod");
        if (minPeriod > maxPeriod)
            throw new ArgumentOutOfRangeException(nameof(minPeriod), $"Parameter 'minperiod' ({minPeriod}) must be <= 'maxperiod' ({maxPeriod}).");
        ValidateMaType(maType);

        int n = Math.Min(real.Length, periods.Length);
        int startReal = TaHelpers.FindFirstValid(real[..n]);
        int startPeriods = TaHelpers.FindFirstValid(periods[..n]);
        int lookback = MaLookback(maxPeriod, maType);
        if (startReal >= n || startPeriods >= n || n - startReal <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = Math.Max(startReal + lookback, startPeriods);
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, begIdx);

        int outCount = n - begIdx;
        int[] rentedPeriods = ArrayPool<int>.Shared.Rent(outCount);
        double[]? rentedTemp = null;
        try
        {
            rentedTemp = ArrayPool<double>.Shared.Rent(n);
            Span<int> localPeriods = rentedPeriods.AsSpan(0, outCount);
            Span<double> tempBuf = rentedTemp.AsSpan(0, n);

            for (int i = 0; i < outCount; i++)
            {
                double rawP = periods[begIdx + i];
                if (!double.IsFinite(rawP))
                {
                    localPeriods[i] = 0;
                    output[begIdx + i] = double.NaN;
                }
                else if (rawP >= maxPeriod)
                {
                    localPeriods[i] = maxPeriod;
                }
                else if (rawP <= minPeriod)
                {
                    localPeriods[i] = minPeriod;
                }
                else
                {
                    localPeriods[i] = (int)rawP;
                }
            }

            for (int i = 0; i < outCount; i++)
            {
                int curPeriod = localPeriods[i];
                if (curPeriod == 0) continue;

                int maStart = begIdx - MaLookback(curPeriod, maType);
                MaCore(real[..n], maStart, curPeriod, maType, tempBuf);

                output[begIdx + i] = tempBuf[begIdx + i];
                localPeriods[i] = 0;

                for (int j = i + 1; j < outCount; j++)
                {
                    if (localPeriods[j] == curPeriod)
                    {
                        output[begIdx + j] = tempBuf[begIdx + j];
                        localPeriods[j] = 0;
                    }
                }
            }

            return begIdx;
        }
        finally
        {
            ArrayPool<int>.Shared.Return(rentedPeriods);
            if (rentedTemp is not null)
                ArrayPool<double>.Shared.Return(rentedTemp);
        }
    }

    public static int BbandsCore(
        ReadOnlySpan<double> input,
        int start,
        int period,
        double nbDevUp,
        double nbDevDn,
        MAType maType,
        Span<double> upper,
        Span<double> middle,
        Span<double> lower)
    {
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        TaHelpers.ValidateRange(nbDevUp, RealMin, RealMax, "nbdevup");
        TaHelpers.ValidateRange(nbDevDn, RealMin, RealMax, "nbdevdn");
        ValidateMaType(maType);

        int n = input.Length;
        int lookback = Math.Max(MaLookback(period, maType), period - 1);
        if (start >= n || n - start <= lookback)
        {
            upper.Fill(double.NaN);
            middle.Fill(double.NaN);
            lower.Fill(double.NaN);
            return n;
        }

        double[] rented = ArrayPool<double>.Shared.Rent(n);
        try
        {
            Span<double> variance = rented.AsSpan(0, n);
            int begMa = MaCore(input, start, period, maType, middle);
            int begVar = TaHelpers.VarCore(input, start, period, variance);
            int begIdx = Math.Max(begMa, begVar);

            TaHelpers.FillNaN(upper, begIdx);
            TaHelpers.FillNaN(middle, begIdx);
            TaHelpers.FillNaN(lower, begIdx);

            if (nbDevUp == nbDevDn)
            {
                if (nbDevUp == 1.0)
                {
                    for (int i = begIdx; i < n; i++)
                    {
                        double sd = Math.Sqrt(variance[i]);
                        double mid = middle[i];
                        upper[i] = mid + sd;
                        lower[i] = mid - sd;
                    }
                }
                else
                {
                    for (int i = begIdx; i < n; i++)
                    {
                        double delta = Math.Sqrt(variance[i]) * nbDevUp;
                        double mid = middle[i];
                        upper[i] = mid + delta;
                        lower[i] = mid - delta;
                    }
                }
            }
            else
            {
                for (int i = begIdx; i < n; i++)
                {
                    double sd = Math.Sqrt(variance[i]);
                    double mid = middle[i];
                    upper[i] = mid + sd * nbDevUp;
                    lower[i] = mid - sd * nbDevDn;
                }
            }

            return begIdx;
        }
        finally
        {
            ArrayPool<double>.Shared.Return(rented);
        }
    }

    public static int MidpointCore(ReadOnlySpan<double> input, int start, int period, Span<double> output) =>
        MidRangeCore(input, input, start, period, output);

    public static int MidpriceCore(ReadOnlySpan<double> high, ReadOnlySpan<double> low, int start, int period, Span<double> output) =>
        MidRangeCore(high, low, start, period, output);

    private static int MidRangeCore(ReadOnlySpan<double> high, ReadOnlySpan<double> low, int start, int period, Span<double> output)
    {
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        int n = Math.Min(high.Length, low.Length);
        int begIdx = start + period - 1;
        if (start >= n || begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        TaHelpers.FillNaN(output, begIdx);

        int cap = (int)BitOperations.RoundUpToPowerOf2((uint)(Math.Min(period, n) + 1));
        int mask = cap - 1;
        int[] rentedMax = ArrayPool<int>.Shared.Rent(cap);
        int[]? rentedMin = null;
        try
        {
            rentedMin = ArrayPool<int>.Shared.Rent(cap);
            int maxHead = 0, maxTail = 0;
            int minHead = 0, minTail = 0;
            int lastNanIdx = -1;

            for (int i = start; i < n; i++)
            {
                int expired = i - period;
                if (maxHead != maxTail && rentedMax[maxHead & mask] <= expired) maxHead++;
                if (minHead != minTail && rentedMin[minHead & mask] <= expired) minHead++;

                double h = high[i];
                double l = low[i];
                if (!double.IsFinite(h) || !double.IsFinite(l))
                {
                    lastNanIdx = i;
                }
                else
                {
                    while (maxHead != maxTail && high[rentedMax[(maxTail - 1) & mask]] <= h) maxTail--;
                    rentedMax[maxTail++ & mask] = i;

                    while (minHead != minTail && low[rentedMin[(minTail - 1) & mask]] >= l) minTail--;
                    rentedMin[minTail++ & mask] = i;
                }

                if (i >= begIdx)
                    output[i] = lastNanIdx > expired
                        ? double.NaN
                        : (high[rentedMax[maxHead & mask]] + low[rentedMin[minHead & mask]]) * 0.5;
            }

            return begIdx;
        }
        finally
        {
            ArrayPool<int>.Shared.Return(rentedMax);
            if (rentedMin is not null)
                ArrayPool<int>.Shared.Return(rentedMin);
        }
    }

    public static int SarCore(
        ReadOnlySpan<double> high,
        ReadOnlySpan<double> low,
        double acceleration,
        double maximum,
        Span<double> output)
    {
        TaHelpers.ValidateRange(acceleration, 0.0, 1e9, "acceleration");
        TaHelpers.ValidateRange(maximum, 0.0, 1e9, "maximum");

        int n = Math.Min(high.Length, low.Length);
        int start = TaHelpers.FindFirstValid(high[..n], low[..n]);
        int begIdx = start + 1;
        if (start >= n || begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        TaHelpers.FillNaN(output, begIdx);

        double af = acceleration;
        if (af > maximum)
        {
            af = maximum;
            acceleration = maximum;
        }

        // Initial trend from 1-period MINUS_DM on first two valid bars.
        double diffP = high[begIdx] - high[start];
        double diffM = low[start] - low[begIdx];
        bool isLong = !(diffM > 0.0 && diffP < diffM);

        double newHigh = high[start];
        double newLow = low[start];
        double ep;
        double sar;

        if (isLong)
        {
            ep = high[begIdx];
            sar = newLow;
        }
        else
        {
            ep = low[begIdx];
            sar = newHigh;
        }

        // Seed prior bar high/low to begIdx bar to match TA-Lib's first-iteration clamping.
        newLow = low[begIdx];
        newHigh = high[begIdx];
        bool poisoned = !double.IsFinite(newHigh) || !double.IsFinite(newLow);

        for (int todayIdx = begIdx; todayIdx < n; todayIdx++)
        {
            double prevLow = newLow;
            double prevHigh = newHigh;
            newLow = low[todayIdx];
            newHigh = high[todayIdx];

            if (poisoned || !double.IsFinite(newHigh) || !double.IsFinite(newLow) || !double.IsFinite(sar))
            {
                poisoned = true;
                output[todayIdx] = double.NaN;
                continue;
            }

            if (isLong)
            {
                if (newLow <= sar)
                {
                    isLong = false;
                    sar = ep;
                    if (sar < prevHigh) sar = prevHigh;
                    if (sar < newHigh) sar = newHigh;

                    output[todayIdx] = sar;

                    af = acceleration;
                    ep = newLow;

                    sar = sar + af * (ep - sar);
                    if (sar < prevHigh) sar = prevHigh;
                    if (sar < newHigh) sar = newHigh;
                }
                else
                {
                    output[todayIdx] = sar;

                    if (newHigh > ep)
                    {
                        ep = newHigh;
                        af += acceleration;
                        if (af > maximum) af = maximum;
                    }

                    sar = sar + af * (ep - sar);
                    if (sar > prevLow) sar = prevLow;
                    if (sar > newLow) sar = newLow;
                }
            }
            else
            {
                if (newHigh >= sar)
                {
                    isLong = true;
                    sar = ep;
                    if (sar > prevLow) sar = prevLow;
                    if (sar > newLow) sar = newLow;

                    output[todayIdx] = sar;

                    af = acceleration;
                    ep = newHigh;

                    sar = sar + af * (ep - sar);
                    if (sar > prevLow) sar = prevLow;
                    if (sar > newLow) sar = newLow;
                }
                else
                {
                    output[todayIdx] = sar;

                    if (newLow < ep)
                    {
                        ep = newLow;
                        af += acceleration;
                        if (af > maximum) af = maximum;
                    }

                    sar = sar + af * (ep - sar);
                    if (sar < prevHigh) sar = prevHigh;
                    if (sar < newHigh) sar = newHigh;
                }
            }
        }

        return begIdx;
    }

    public static int SarExtCore(
        ReadOnlySpan<double> high,
        ReadOnlySpan<double> low,
        double startValue,
        double offsetOnReverse,
        double accelerationInitLong,
        double accelerationLong,
        double accelerationMaxLong,
        double accelerationInitShort,
        double accelerationShort,
        double accelerationMaxShort,
        Span<double> output)
    {
        TaHelpers.ValidateRange(startValue, RealMin, RealMax, "startvalue");
        TaHelpers.ValidateRange(offsetOnReverse, 0.0, 1e9, "offsetonreverse");
        TaHelpers.ValidateRange(accelerationInitLong, 0.0, 1e9, "accelerationinitlong");
        TaHelpers.ValidateRange(accelerationLong, 0.0, 1e9, "accelerationlong");
        TaHelpers.ValidateRange(accelerationMaxLong, 0.0, 1e9, "accelerationmaxlong");
        TaHelpers.ValidateRange(accelerationInitShort, 0.0, 1e9, "accelerationinitshort");
        TaHelpers.ValidateRange(accelerationShort, 0.0, 1e9, "accelerationshort");
        TaHelpers.ValidateRange(accelerationMaxShort, 0.0, 1e9, "accelerationmaxshort");

        int n = Math.Min(high.Length, low.Length);
        int start = TaHelpers.FindFirstValid(high[..n], low[..n]);
        int begIdx = start + 1;
        if (start >= n || begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        TaHelpers.FillNaN(output, begIdx);

        double afLong = accelerationInitLong;
        if (afLong > accelerationMaxLong)
        {
            afLong = accelerationMaxLong;
            accelerationInitLong = accelerationMaxLong;
        }
        if (accelerationLong > accelerationMaxLong)
            accelerationLong = accelerationMaxLong;

        double afShort = accelerationInitShort;
        if (afShort > accelerationMaxShort)
        {
            afShort = accelerationMaxShort;
            accelerationInitShort = accelerationMaxShort;
        }
        if (accelerationShort > accelerationMaxShort)
            accelerationShort = accelerationMaxShort;

        bool isLong;
        if (startValue == 0.0)
        {
            double diffP = high[begIdx] - high[start];
            double diffM = low[start] - low[begIdx];
            isLong = !(diffM > 0.0 && diffP < diffM);
        }
        else
        {
            isLong = startValue > 0.0;
        }

        double newHigh = high[start];
        double newLow = low[start];
        double ep;
        double sar;

        if (startValue == 0.0)
        {
            if (isLong)
            {
                ep = high[begIdx];
                sar = newLow;
            }
            else
            {
                ep = low[begIdx];
                sar = newHigh;
            }
        }
        else if (startValue > 0.0)
        {
            ep = high[begIdx];
            sar = startValue;
        }
        else
        {
            ep = low[begIdx];
            sar = -startValue;
        }

        newLow = low[begIdx];
        newHigh = high[begIdx];
        bool poisoned = !double.IsFinite(newHigh) || !double.IsFinite(newLow);

        for (int todayIdx = begIdx; todayIdx < n; todayIdx++)
        {
            double prevLow = newLow;
            double prevHigh = newHigh;
            newLow = low[todayIdx];
            newHigh = high[todayIdx];

            if (poisoned || !double.IsFinite(newHigh) || !double.IsFinite(newLow) || !double.IsFinite(sar))
            {
                poisoned = true;
                output[todayIdx] = double.NaN;
                continue;
            }

            if (isLong)
            {
                if (newLow <= sar)
                {
                    isLong = false;
                    sar = ep;
                    if (sar < prevHigh) sar = prevHigh;
                    if (sar < newHigh) sar = newHigh;

                    if (offsetOnReverse != 0.0)
                        sar += sar * offsetOnReverse;

                    output[todayIdx] = -sar;

                    afShort = accelerationInitShort;
                    ep = newLow;

                    sar = sar + afShort * (ep - sar);
                    if (sar < prevHigh) sar = prevHigh;
                    if (sar < newHigh) sar = newHigh;
                }
                else
                {
                    output[todayIdx] = sar;

                    if (newHigh > ep)
                    {
                        ep = newHigh;
                        afLong += accelerationLong;
                        if (afLong > accelerationMaxLong) afLong = accelerationMaxLong;
                    }

                    sar = sar + afLong * (ep - sar);
                    if (sar > prevLow) sar = prevLow;
                    if (sar > newLow) sar = newLow;
                }
            }
            else
            {
                if (newHigh >= sar)
                {
                    isLong = true;
                    sar = ep;
                    if (sar > prevLow) sar = prevLow;
                    if (sar > newLow) sar = newLow;

                    if (offsetOnReverse != 0.0)
                        sar -= sar * offsetOnReverse;

                    output[todayIdx] = sar;

                    afLong = accelerationInitLong;
                    ep = newHigh;

                    sar = sar + afLong * (ep - sar);
                    if (sar > prevLow) sar = prevLow;
                    if (sar > newLow) sar = newLow;
                }
                else
                {
                    output[todayIdx] = -sar;

                    if (newLow < ep)
                    {
                        ep = newLow;
                        afShort += accelerationShort;
                        if (afShort > accelerationMaxShort) afShort = accelerationMaxShort;
                    }

                    sar = sar + afShort * (ep - sar);
                    if (sar < prevHigh) sar = prevHigh;
                    if (sar < newHigh) sar = newHigh;
                }
            }
        }

        return begIdx;
    }

    public static int HtTrendlineCore(ReadOnlySpan<double> input, int start, Span<double> output)
    {
        int n = input.Length;
        int begIdx = start + 63;
        if (start >= n || begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }
        TaHelpers.FillNaN(output, begIdx);

        int trailingWmaIdx = start;
        int today = start;
        bool hasNonFinite = false;

        double tempReal = input[today++];
        if (!double.IsFinite(tempReal)) hasNonFinite = true;
        double periodWmaSub = tempReal;
        double periodWmaSum = tempReal;
        tempReal = input[today++];
        if (!double.IsFinite(tempReal)) hasNonFinite = true;
        periodWmaSub += tempReal;
        periodWmaSum += tempReal * 2.0;
        tempReal = input[today++];
        if (!double.IsFinite(tempReal)) hasNonFinite = true;
        periodWmaSub += tempReal;
        periodWmaSum += tempReal * 3.0;
        double trailingWmaValue = 0.0;

        for (int k = 0; k < 34; k++)
        {
            double price = input[today++];
            if (!double.IsFinite(price)) hasNonFinite = true;
            periodWmaSub += price;
            periodWmaSub -= trailingWmaValue;
            periodWmaSum += price * 4.0;
            trailingWmaValue = input[trailingWmaIdx++];
            periodWmaSum -= periodWmaSub;
        }

        HilbertVar detrender = default;
        HilbertVar q1 = default;
        HilbertVar jI = default;
        HilbertVar jQ = default;

        int hilbertIdx = 0;
        double period = 0.0;
        double smoothPeriod = 0.0;
        double prevI2 = 0.0;
        double prevQ2 = 0.0;
        double re = 0.0;
        double im = 0.0;
        double i1ForOddPrev2 = 0.0;
        double i1ForOddPrev3 = 0.0;
        double i1ForEvenPrev2 = 0.0;
        double i1ForEvenPrev3 = 0.0;
        double iTrend1 = 0.0;
        double iTrend2 = 0.0;
        double iTrend3 = 0.0;

        while (today < n)
        {
            double todayValue = input[today];
            if (!double.IsFinite(todayValue)) hasNonFinite = true;
            if (hasNonFinite)
            {
                if (today >= begIdx)
                    output[today] = double.NaN;
                today++;
                continue;
            }

            double adjustedPrevPeriod = 0.075 * period + 0.54;

            periodWmaSub += todayValue;
            periodWmaSub -= trailingWmaValue;
            periodWmaSum += todayValue * 4.0;
            trailingWmaValue = input[trailingWmaIdx++];
            double smoothedValue = periodWmaSum * 0.1;
            periodWmaSum -= periodWmaSub;

            double i2;
            double q2;

            if (((today - start) & 1) == 0)
            {
                double det = detrender.UpdateEven(smoothedValue, hilbertIdx, adjustedPrevPeriod);
                double q1Val = q1.UpdateEven(det, hilbertIdx, adjustedPrevPeriod);
                double jIVal = jI.UpdateEven(i1ForEvenPrev3, hilbertIdx, adjustedPrevPeriod);
                double jQVal = jQ.UpdateEven(q1Val, hilbertIdx, adjustedPrevPeriod);
                if (++hilbertIdx == 3) hilbertIdx = 0;

                q2 = 0.2 * (q1Val + jIVal) + 0.8 * prevQ2;
                i2 = 0.2 * (i1ForEvenPrev3 - jQVal) + 0.8 * prevI2;

                i1ForOddPrev3 = i1ForOddPrev2;
                i1ForOddPrev2 = det;
            }
            else
            {
                double det = detrender.UpdateOdd(smoothedValue, hilbertIdx, adjustedPrevPeriod);
                double q1Val = q1.UpdateOdd(det, hilbertIdx, adjustedPrevPeriod);
                double jIVal = jI.UpdateOdd(i1ForOddPrev3, hilbertIdx, adjustedPrevPeriod);
                double jQVal = jQ.UpdateOdd(q1Val, hilbertIdx, adjustedPrevPeriod);

                q2 = 0.2 * (q1Val + jIVal) + 0.8 * prevQ2;
                i2 = 0.2 * (i1ForOddPrev3 - jQVal) + 0.8 * prevI2;

                i1ForEvenPrev3 = i1ForEvenPrev2;
                i1ForEvenPrev2 = det;
            }

            re = 0.2 * (i2 * prevI2 + q2 * prevQ2) + 0.8 * re;
            im = 0.2 * (i2 * prevQ2 - q2 * prevI2) + 0.8 * im;
            prevQ2 = q2;
            prevI2 = i2;

            double prevPeriod = period;
            if (im != 0.0 && re != 0.0)
                period = 360.0 / (Math.Atan(im / re) * TaHelpers.Rad2Deg);

            double maxPeriod = 1.5 * prevPeriod;
            if (period > maxPeriod) period = maxPeriod;
            double minPeriod = 0.67 * prevPeriod;
            if (period < minPeriod) period = minPeriod;
            if (period < 6.0) period = 6.0;
            else if (period > 50.0) period = 50.0;
            period = 0.2 * period + 0.8 * prevPeriod;

            smoothPeriod = 0.33 * period + 0.67 * smoothPeriod;

            if (!double.IsFinite(smoothPeriod))
            {
                hasNonFinite = true;
                if (today >= begIdx)
                    output[today] = double.NaN;
                today++;
                continue;
            }

            int dcPeriodInt = Math.Min((int)(smoothPeriod + 0.5), today - start + 1);
            double sum = 0.0;
            int idx = today;
            for (int j = 0; j < dcPeriodInt; j++)
                sum += input[idx--];

            double iTrend = dcPeriodInt > 0 ? sum / dcPeriodInt : 0.0;
            double trendline = (4.0 * iTrend + 3.0 * iTrend1 + 2.0 * iTrend2 + iTrend3) / 10.0;
            iTrend3 = iTrend2;
            iTrend2 = iTrend1;
            iTrend1 = iTrend;

            if (today >= begIdx)
                output[today] = double.IsFinite(trendline) ? trendline : double.NaN;

            today++;
        }

        return begIdx;
    }

    public static int AccbandsCore(
        ReadOnlySpan<double> high,
        ReadOnlySpan<double> low,
        ReadOnlySpan<double> close,
        int start,
        int period,
        Span<double> upper,
        Span<double> middle,
        Span<double> lower)
    {
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int begIdx = start + period - 1;
        if (start >= n || begIdx >= n)
        {
            upper.Fill(double.NaN);
            middle.Fill(double.NaN);
            lower.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(upper, begIdx);
        TaHelpers.FillNaN(middle, begIdx);
        TaHelpers.FillNaN(lower, begIdx);

        double sumUpper = 0.0;
        double sumMiddle = 0.0;
        double sumLower = 0.0;
        int nanCount = 0;

        for (int i = start; i < begIdx; i++)
        {
            double h = high[i];
            double l = low[i];
            double c = close[i];
            if (double.IsFinite(h) && double.IsFinite(l) && double.IsFinite(c))
            {
                double hl = h + l;
                double factor = TaHelpers.IsZero(hl) ? 0.0 : 4.0 * (h - l) / hl;
                sumUpper += h * (1.0 + factor);
                sumMiddle += c;
                sumLower += l * (1.0 - factor);
            }
            else
            {
                nanCount++;
            }
        }

        int trailing = start;
        for (int i = begIdx; i < n; i++)
        {
            double h = high[i];
            double l = low[i];
            double c = close[i];
            if (double.IsFinite(h) && double.IsFinite(l) && double.IsFinite(c))
            {
                double hl = h + l;
                double factor = TaHelpers.IsZero(hl) ? 0.0 : 4.0 * (h - l) / hl;
                sumUpper += h * (1.0 + factor);
                sumMiddle += c;
                sumLower += l * (1.0 - factor);
            }
            else
            {
                nanCount++;
            }

            if (nanCount > 0)
            {
                upper[i] = double.NaN;
                middle[i] = double.NaN;
                lower[i] = double.NaN;
            }
            else
            {
                upper[i] = sumUpper / period;
                middle[i] = sumMiddle / period;
                lower[i] = sumLower / period;
            }

            double th = high[trailing];
            double tl = low[trailing];
            double tc = close[trailing++];
            if (double.IsFinite(th) && double.IsFinite(tl) && double.IsFinite(tc))
            {
                double thl = th + tl;
                double tfactor = TaHelpers.IsZero(thl) ? 0.0 : 4.0 * (th - tl) / thl;
                sumUpper -= th * (1.0 + tfactor);
                sumMiddle -= tc;
                sumLower -= tl * (1.0 - tfactor);
            }
            else
            {
                nanCount--;
            }
        }

        return begIdx;
    }

    public static void Register(List<TaFunctionDef> list)
    {
        const string group = "Overlap Studies";

        list.Add(new TaFunctionDef(
            "SMA",
            group,
            ["real"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 30, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return TaHelpers.SmaCore(real, start, period, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "EMA",
            group,
            ["real"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 30, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return TaHelpers.EmaCore(real, start, period, TaHelpers.PerToK(period), doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "WMA",
            group,
            ["real"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 30, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return WmaCore(real, start, period, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "DEMA",
            group,
            ["real"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 30, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return DemaCore(real, start, period, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "TEMA",
            group,
            ["real"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 30, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return TemaCore(real, start, period, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "TRIMA",
            group,
            ["real"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 30, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return TrimaCore(real, start, period, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "KAMA",
            group,
            ["real"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 30, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return KamaCore(real, start, period, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "MAMA",
            group,
            ["real"],
            [
                new TaParamDef("fastlimit", TaParamKind.Double, 0.5, 0.01, 0.99),
                new TaParamDef("slowlimit", TaParamKind.Double, 0.05, 0.01, 0.99),
            ],
            [
                new TaOutputField("mama", TaOutputKind.Double),
                new TaOutputField("fama", TaOutputKind.Double),
            ],
            (inputs, parameters, doubleOutputs, _) =>
            {
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return MamaCore(real, start, parameters[0], parameters[1], doubleOutputs[0].Span, doubleOutputs[1].Span);
            }));

        list.Add(new TaFunctionDef(
            "T3",
            group,
            ["real"],
            [
                new TaParamDef("timeperiod", TaParamKind.Int32, 5, 2, 100_000),
                new TaParamDef("vfactor", TaParamKind.Double, 0.7, 0.0, 1.0),
            ],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return T3Core(real, start, period, parameters[1], doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "MA",
            group,
            ["real"],
            [
                new TaParamDef("timeperiod", TaParamKind.Int32, 30, 1, 100_000),
                new TaParamDef("matype", TaParamKind.MAType, 0, 0, 8),
            ],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 1, 100_000);
                MAType maType = ReadMaType(parameters, 1);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return MaCore(real, start, period, maType, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "MAVP",
            group,
            ["real", "periods"],
            [
                new TaParamDef("minperiod", TaParamKind.Int32, 2, 2, 100_000),
                new TaParamDef("maxperiod", TaParamKind.Int32, 30, 2, 100_000),
                new TaParamDef("matype", TaParamKind.MAType, 0, 0, 8),
            ],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int minPeriod = ReadPeriod(parameters, 0, 2, 100_000, "minperiod");
                int maxPeriod = ReadPeriod(parameters, 1, 2, 100_000, "maxperiod");
                MAType maType = ReadMaType(parameters, 2);
                return MavpCore(inputs[0].Span, inputs[1].Span, minPeriod, maxPeriod, maType, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "BBANDS",
            group,
            ["real"],
            [
                new TaParamDef("timeperiod", TaParamKind.Int32, 5, 2, 100_000),
                new TaParamDef("nbdevup", TaParamKind.Double, 2.0, RealMin, RealMax),
                new TaParamDef("nbdevdn", TaParamKind.Double, 2.0, RealMin, RealMax),
                new TaParamDef("matype", TaParamKind.MAType, 0, 0, 8),
            ],
            [
                new TaOutputField("upperband", TaOutputKind.Double),
                new TaOutputField("middleband", TaOutputKind.Double),
                new TaOutputField("lowerband", TaOutputKind.Double),
            ],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                MAType maType = ReadMaType(parameters, 3);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return BbandsCore(real, start, period, parameters[1], parameters[2], maType,
                    doubleOutputs[0].Span, doubleOutputs[1].Span, doubleOutputs[2].Span);
            }));

        list.Add(new TaFunctionDef(
            "MIDPOINT",
            group,
            ["real"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 14, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return MidpointCore(real, start, period, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "MIDPRICE",
            group,
            ["high", "low"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 14, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var high = inputs[0].Span;
                var low = inputs[1].Span;
                int start = TaHelpers.FindFirstValid(high, low);
                return MidpriceCore(high, low, start, period, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "SAR",
            group,
            ["high", "low"],
            [
                new TaParamDef("acceleration", TaParamKind.Double, 0.02, 0.0, 1e9),
                new TaParamDef("maximum", TaParamKind.Double, 0.2, 0.0, 1e9),
            ],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
                SarCore(inputs[0].Span, inputs[1].Span, parameters[0], parameters[1], doubleOutputs[0].Span)));

        list.Add(new TaFunctionDef(
            "SAREXT",
            group,
            ["high", "low"],
            [
                new TaParamDef("startvalue", TaParamKind.Double, 0.0, RealMin, RealMax),
                new TaParamDef("offsetonreverse", TaParamKind.Double, 0.0, 0.0, 1e9),
                new TaParamDef("accelerationinitlong", TaParamKind.Double, 0.02, 0.0, 1e9),
                new TaParamDef("accelerationlong", TaParamKind.Double, 0.02, 0.0, 1e9),
                new TaParamDef("accelerationmaxlong", TaParamKind.Double, 0.2, 0.0, 1e9),
                new TaParamDef("accelerationinitshort", TaParamKind.Double, 0.02, 0.0, 1e9),
                new TaParamDef("accelerationshort", TaParamKind.Double, 0.02, 0.0, 1e9),
                new TaParamDef("accelerationmaxshort", TaParamKind.Double, 0.2, 0.0, 1e9),
            ],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
                SarExtCore(
                    inputs[0].Span, inputs[1].Span,
                    parameters[0], parameters[1],
                    parameters[2], parameters[3], parameters[4],
                    parameters[5], parameters[6], parameters[7],
                    doubleOutputs[0].Span)));

        list.Add(new TaFunctionDef(
            "HT_TRENDLINE",
            group,
            ["real"],
            [],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, _, doubleOutputs, _) =>
            {
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return HtTrendlineCore(real, start, doubleOutputs[0].Span);
            }));

        list.Add(new TaFunctionDef(
            "ACCBANDS",
            group,
            ["high", "low", "close"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 20, 2, 100_000)],
            [
                new TaOutputField("upperband", TaOutputKind.Double),
                new TaOutputField("middleband", TaOutputKind.Double),
                new TaOutputField("lowerband", TaOutputKind.Double),
            ],
            (inputs, parameters, doubleOutputs, _) =>
            {
                int period = ReadPeriod(parameters, 0, 2, 100_000);
                var high = inputs[0].Span;
                var low = inputs[1].Span;
                var close = inputs[2].Span;
                int start = TaHelpers.FindFirstValid(high, low, close);
                return AccbandsCore(high, low, close, start, period,
                    doubleOutputs[0].Span, doubleOutputs[1].Span, doubleOutputs[2].Span);
            }));
    }

    private static int MaLookback(int period, MAType maType)
    {
        if (period <= 1) return 0;
        return maType switch
        {
            MAType.Sma or MAType.Ema or MAType.Wma or MAType.Trima => period - 1,
            MAType.Dema => 2 * (period - 1),
            MAType.Tema => 3 * (period - 1),
            MAType.Kama => period,
            MAType.Mama => 32,
            MAType.T3 => 6 * (period - 1),
            _ => throw new ArgumentOutOfRangeException(nameof(maType), $"Parameter 'matype' must be in [0, 8], got {(int)maType}."),
        };
    }

    private static void ValidateMaType(MAType maType)
    {
        if ((uint)maType > (uint)MAType.T3)
            throw new ArgumentOutOfRangeException(nameof(maType), $"Parameter 'matype' must be in [0, 8], got {(int)maType}.");
    }

    private static int ReadPeriod(ReadOnlySpan<double> parameters, int index, int min, int max, string name = "timeperiod")
    {
        double raw = parameters[index];
        TaHelpers.ValidateRange(raw, min, max, name);
        int value = (int)raw;
        TaHelpers.ValidatePeriod(value, min, max, name);
        return value;
    }

    private static MAType ReadMaType(ReadOnlySpan<double> parameters, int index)
    {
        double raw = parameters[index];
        TaHelpers.ValidateRange(raw, 0.0, 8.0, "matype");
        return (MAType)(int)raw;
    }

    private struct HilbertVar
    {
        public double Odd0, Odd1, Odd2;
        public double Even0, Even1, Even2;
        public double PrevOdd, PrevEven;
        public double PrevInputOdd, PrevInputEven;

        public double UpdateEven(double input, int hilbertIdx, double adjustedPrevPeriod)
        {
            const double a = 0.0962;
            const double b = 0.5769;
            double hilbertTemp = a * input;
            double val;
            if (hilbertIdx == 0)
            {
                val = -Even0;
                Even0 = hilbertTemp;
            }
            else if (hilbertIdx == 1)
            {
                val = -Even1;
                Even1 = hilbertTemp;
            }
            else
            {
                val = -Even2;
                Even2 = hilbertTemp;
            }
            val += hilbertTemp;
            val -= PrevEven;
            PrevEven = b * PrevInputEven;
            val += PrevEven;
            PrevInputEven = input;
            return val * adjustedPrevPeriod;
        }

        public double UpdateOdd(double input, int hilbertIdx, double adjustedPrevPeriod)
        {
            const double a = 0.0962;
            const double b = 0.5769;
            double hilbertTemp = a * input;
            double val;
            if (hilbertIdx == 0)
            {
                val = -Odd0;
                Odd0 = hilbertTemp;
            }
            else if (hilbertIdx == 1)
            {
                val = -Odd1;
                Odd1 = hilbertTemp;
            }
            else
            {
                val = -Odd2;
                Odd2 = hilbertTemp;
            }
            val += hilbertTemp;
            val -= PrevOdd;
            PrevOdd = b * PrevInputOdd;
            val += PrevOdd;
            PrevInputOdd = input;
            return val * adjustedPrevPeriod;
        }
    }
}
