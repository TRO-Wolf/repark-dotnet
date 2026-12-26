using System.Runtime.CompilerServices;

namespace RePark.Ta;

public static class VolatilityVolumeCycleStatIndicators
{
    private const string VolumeGroup = "Volume Indicators";
    private const string VolatilityGroup = "Volatility Indicators";
    private const string CycleGroup = "Cycle Indicators";
    private const string StatGroup = "Statistic Functions";
    private const double RealMin = -3e37;
    private const double RealMax = 3e37;
    private const double ConstDeg2RadBy360 = 2.0 * Math.PI;

    private static readonly TaOutputField[] SingleDoubleOut = [new("real", TaOutputKind.Double)];
    private static readonly TaOutputField[] SingleIntOut = [new("integer", TaOutputKind.Int32Nullable)];
    private static readonly TaOutputField[] PhasorOuts =
    [
        new("inphase", TaOutputKind.Double),
        new("quadrature", TaOutputKind.Double),
    ];
    private static readonly TaOutputField[] SineOuts =
    [
        new("sine", TaOutputKind.Double),
        new("leadsine", TaOutputKind.Double),
    ];

    private enum HilbertMode
    {
        DcPeriod,
        DcPhase,
        Phasor,
        Sine,
        TrendMode,
    }

    private enum LinearRegMode
    {
        Value,
        Angle,
        Intercept,
        Slope,
        Forecast,
    }

    public static void Register(List<TaFunctionDef> list)
    {
        // Volume Indicators (3)
        list.Add(new TaFunctionDef(
            "AD", VolumeGroup, ["high", "low", "close", "volume"],
            [], SingleDoubleOut, ComputeAd));

        list.Add(new TaFunctionDef(
            "ADOSC", VolumeGroup, ["high", "low", "close", "volume"],
            [
                new("fastperiod", TaParamKind.Int32, 3, 2, 100_000),
                new("slowperiod", TaParamKind.Int32, 10, 2, 100_000),
            ],
            SingleDoubleOut, ComputeAdosc));

        list.Add(new TaFunctionDef(
            "OBV", VolumeGroup, ["real", "volume"],
            [], SingleDoubleOut, ComputeObv));

        // Volatility Indicators (3)
        list.Add(new TaFunctionDef(
            "TRANGE", VolatilityGroup, ["high", "low", "close"],
            [], SingleDoubleOut, ComputeTrange));

        list.Add(new TaFunctionDef(
            "ATR", VolatilityGroup, ["high", "low", "close"],
            [new("timeperiod", TaParamKind.Int32, 14, 1, 100_000)],
            SingleDoubleOut, ComputeAtr));

        list.Add(new TaFunctionDef(
            "NATR", VolatilityGroup, ["high", "low", "close"],
            [new("timeperiod", TaParamKind.Int32, 14, 1, 100_000)],
            SingleDoubleOut, ComputeNatr));

        // Cycle Indicators (5)
        list.Add(new TaFunctionDef(
            "HT_DCPERIOD", CycleGroup, ["real"],
            [], SingleDoubleOut, ComputeHtDcPeriod));

        list.Add(new TaFunctionDef(
            "HT_DCPHASE", CycleGroup, ["real"],
            [], SingleDoubleOut, ComputeHtDcPhase));

        list.Add(new TaFunctionDef(
            "HT_PHASOR", CycleGroup, ["real"],
            [], PhasorOuts, ComputeHtPhasor));

        list.Add(new TaFunctionDef(
            "HT_SINE", CycleGroup, ["real"],
            [], SineOuts, ComputeHtSine));

        list.Add(new TaFunctionDef(
            "HT_TRENDMODE", CycleGroup, ["real"],
            [], SingleIntOut, ComputeHtTrendMode));

        // Statistic Functions (9)
        list.Add(new TaFunctionDef(
            "BETA", StatGroup, ["real0", "real1"],
            [new("timeperiod", TaParamKind.Int32, 5, 1, 100_000)],
            SingleDoubleOut, ComputeBeta));

        list.Add(new TaFunctionDef(
            "CORREL", StatGroup, ["real0", "real1"],
            [new("timeperiod", TaParamKind.Int32, 30, 1, 100_000)],
            SingleDoubleOut, ComputeCorrel));

        list.Add(new TaFunctionDef(
            "LINEARREG", StatGroup, ["real"],
            [new("timeperiod", TaParamKind.Int32, 14, 2, 100_000)],
            SingleDoubleOut, ComputeLinearReg));

        list.Add(new TaFunctionDef(
            "LINEARREG_ANGLE", StatGroup, ["real"],
            [new("timeperiod", TaParamKind.Int32, 14, 2, 100_000)],
            SingleDoubleOut, ComputeLinearRegAngle));

        list.Add(new TaFunctionDef(
            "LINEARREG_INTERCEPT", StatGroup, ["real"],
            [new("timeperiod", TaParamKind.Int32, 14, 2, 100_000)],
            SingleDoubleOut, ComputeLinearRegIntercept));

        list.Add(new TaFunctionDef(
            "LINEARREG_SLOPE", StatGroup, ["real"],
            [new("timeperiod", TaParamKind.Int32, 14, 2, 100_000)],
            SingleDoubleOut, ComputeLinearRegSlope));

        list.Add(new TaFunctionDef(
            "STDDEV", StatGroup, ["real"],
            [
                new("timeperiod", TaParamKind.Int32, 5, 2, 100_000),
                new("nbdev", TaParamKind.Double, 1.0, RealMin, RealMax),
            ],
            SingleDoubleOut, ComputeStdDev));

        list.Add(new TaFunctionDef(
            "TSF", StatGroup, ["real"],
            [new("timeperiod", TaParamKind.Int32, 14, 2, 100_000)],
            SingleDoubleOut, ComputeTsf));

        list.Add(new TaFunctionDef(
            "VAR", StatGroup, ["real"],
            [
                new("timeperiod", TaParamKind.Int32, 5, 1, 100_000),
                new("nbdev", TaParamKind.Double, 1.0, RealMin, RealMax),
            ],
            SingleDoubleOut, ComputeVar));
    }

    // =========================================================================
    // Volume Indicators
    // =========================================================================

    private static int ComputeAd(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        double[] high = inputs[0];
        double[] low = inputs[1];
        double[] close = inputs[2];
        double[] volume = inputs[3];
        Span<double> output = doubleOutputs[0];
        int n = close.Length;

        int start = TaHelpers.FindFirstValid(high, low, close, volume);
        if (start >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, start);
        double ad = 0.0;
        for (int i = start; i < n; i++)
        {
            double h = high[i];
            double l = low[i];
            double range = h - l;
            if (range > 0.0)
            {
                double c = close[i];
                ad += ((c - l) - (h - c)) / range * volume[i];
            }
            output[i] = ad;
        }

        return start;
    }

    private static int ComputeAdosc(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        int fastPeriod = (int)parameters[0];
        int slowPeriod = (int)parameters[1];
        TaHelpers.ValidatePeriod(fastPeriod, 2, 100_000, "fastperiod");
        TaHelpers.ValidatePeriod(slowPeriod, 2, 100_000, "slowperiod");

        double[] high = inputs[0];
        double[] low = inputs[1];
        double[] close = inputs[2];
        double[] volume = inputs[3];
        Span<double> output = doubleOutputs[0];
        int n = close.Length;

        int start = TaHelpers.FindFirstValid(high, low, close, volume);
        int slowestPeriod = Math.Max(fastPeriod, slowPeriod);
        int begIdx = start + slowestPeriod - 1;
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, begIdx);

        double fastK = TaHelpers.PerToK(fastPeriod);
        double oneMinusFastK = 1.0 - fastK;
        double slowK = TaHelpers.PerToK(slowPeriod);
        double oneMinusSlowK = 1.0 - slowK;

        // TA-Lib seeds both fast and slow EMAs with AD[start].
        double ad = AdStep(high[start], low[start], close[start], volume[start], 0.0);
        double fastEma = ad;
        double slowEma = ad;

        for (int i = start + 1; i < begIdx; i++)
        {
            ad = AdStep(high[i], low[i], close[i], volume[i], ad);
            fastEma = fastK * ad + oneMinusFastK * fastEma;
            slowEma = slowK * ad + oneMinusSlowK * slowEma;
        }

        for (int i = begIdx; i < n; i++)
        {
            ad = AdStep(high[i], low[i], close[i], volume[i], ad);
            fastEma = fastK * ad + oneMinusFastK * fastEma;
            slowEma = slowK * ad + oneMinusSlowK * slowEma;
            output[i] = fastEma - slowEma;
        }

        return begIdx;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double AdStep(double h, double l, double c, double vol, double ad)
    {
        double range = h - l;
        if (range > 0.0)
            ad += ((c - l) - (h - c)) / range * vol;
        return ad;
    }

    private static int ComputeObv(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        double[] real = inputs[0];
        double[] volume = inputs[1];
        Span<double> output = doubleOutputs[0];
        int n = real.Length;

        int start = TaHelpers.FindFirstValid(real, volume);
        if (start >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, start);
        double prevObv = volume[start];
        double prevReal = real[start];
        output[start] = prevObv;

        for (int i = start + 1; i < n; i++)
        {
            double curr = real[i];
            if (curr > prevReal)
                prevObv += volume[i];
            else if (curr < prevReal)
                prevObv -= volume[i];
            output[i] = prevObv;
            prevReal = curr;
        }

        return start;
    }

    // =========================================================================
    // Volatility Indicators
    // =========================================================================

    private static int ComputeTrange(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        double[] high = inputs[0];
        double[] low = inputs[1];
        double[] close = inputs[2];
        int start = TaHelpers.FindFirstValid(high, low, close);
        return TaHelpers.TrueRangeCore(high, low, close, start, doubleOutputs[0]);
    }

    private static int ComputeAtr(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        int period = (int)parameters[0];
        TaHelpers.ValidatePeriod(period, 1, 100_000);

        double[] high = inputs[0];
        double[] low = inputs[1];
        double[] close = inputs[2];
        int start = TaHelpers.FindFirstValid(high, low, close);
        return ComputeAtrCore(high, low, close, start, period, doubleOutputs[0]);
    }

    private static int ComputeNatr(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        int period = (int)parameters[0];
        TaHelpers.ValidatePeriod(period, 1, 100_000);

        double[] high = inputs[0];
        double[] low = inputs[1];
        double[] close = inputs[2];
        Span<double> output = doubleOutputs[0];
        int n = close.Length;

        int start = TaHelpers.FindFirstValid(high, low, close);
        int begIdx = ComputeAtrCore(high, low, close, start, period, output);
        for (int i = begIdx; i < n; i++)
        {
            double c = close[i];
            output[i] = !TaHelpers.IsZero(c) ? (output[i] / c) * 100.0 : 0.0;
        }

        return begIdx;
    }

    private static int ComputeAtrCore(
        ReadOnlySpan<double> high,
        ReadOnlySpan<double> low,
        ReadOnlySpan<double> close,
        int start,
        int period,
        Span<double> output)
    {
        if (period == 1)
            return TaHelpers.TrueRangeCore(high, low, close, start, output);

        int n = close.Length;
        int begIdx = start + period;
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, begIdx);

        double trSum = 0.0;
        for (int i = start + 1; i <= begIdx; i++)
            trSum += TrueRangeAt(high[i], low[i], close[i - 1]);

        double prevAtr = trSum / period;
        output[begIdx] = prevAtr;

        for (int i = begIdx + 1; i < n; i++)
        {
            double tr = TrueRangeAt(high[i], low[i], close[i - 1]);
            prevAtr = (prevAtr * (period - 1) + tr) / period;
            output[i] = prevAtr;
        }

        return begIdx;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double TrueRangeAt(double h, double l, double prevClose)
    {
        double g = h - l;
        double v2 = Math.Abs(prevClose - h);
        if (v2 > g) g = v2;
        double v3 = Math.Abs(prevClose - l);
        if (v3 > g) g = v3;
        return g;
    }

    // =========================================================================
    // Cycle / Hilbert Transform Indicators
    // =========================================================================

    private static int ComputeHtDcPeriod(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        RunHilbert(inputs[0], HilbertMode.DcPeriod, doubleOutputs[0], Span<double>.Empty, Span<int>.Empty);

    private static int ComputeHtDcPhase(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        RunHilbert(inputs[0], HilbertMode.DcPhase, doubleOutputs[0], Span<double>.Empty, Span<int>.Empty);

    private static int ComputeHtPhasor(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        RunHilbert(inputs[0], HilbertMode.Phasor, doubleOutputs[0], doubleOutputs[1], Span<int>.Empty);

    private static int ComputeHtSine(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        RunHilbert(inputs[0], HilbertMode.Sine, doubleOutputs[0], doubleOutputs[1], Span<int>.Empty);

    private static int ComputeHtTrendMode(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        RunHilbert(inputs[0], HilbertMode.TrendMode, Span<double>.Empty, Span<double>.Empty, intOutputs[0]);

    private static int RunHilbert(
        ReadOnlySpan<double> input,
        HilbertMode mode,
        Span<double> out0,
        Span<double> out1,
        Span<int> intOut)
    {
        int n = input.Length;
        int lookback = mode is HilbertMode.DcPeriod or HilbertMode.Phasor ? 32 : 63;
        int start = TaHelpers.FindFirstValid(input);
        int begIdx = start + lookback;

        if (begIdx >= n)
        {
            if (!out0.IsEmpty) out0.Fill(double.NaN);
            if (!out1.IsEmpty) out1.Fill(double.NaN);
            if (!intOut.IsEmpty) intOut.Fill(0);
            return n;
        }

        if (!out0.IsEmpty) TaHelpers.FillNaN(out0, begIdx);
        if (!out1.IsEmpty) TaHelpers.FillNaN(out1, begIdx);
        if (!intOut.IsEmpty) TaHelpers.FillZero(intOut, begIdx);

        ReadOnlySpan<double> src = input[start..n];
        int m = src.Length;

        // 4-bar WMA price smoother initialization (TA-Lib unrolled warmup: 3 + 9 = 12 bars).
        int trailingWmaIdx = 0;
        int today = 0;
        double tempReal = src[today++];
        double periodWmaSub = tempReal;
        double periodWmaSum = tempReal;
        tempReal = src[today++];
        periodWmaSub += tempReal;
        periodWmaSum += tempReal * 2.0;
        tempReal = src[today++];
        periodWmaSub += tempReal;
        periodWmaSum += tempReal * 3.0;
        double trailingWmaValue = 0.0;

        for (int w = 0; w < 9; w++)
        {
            tempReal = src[today++];
            periodWmaSub += tempReal;
            periodWmaSub -= trailingWmaValue;
            periodWmaSum += tempReal * 4.0;
            trailingWmaValue = src[trailingWmaIdx++];
            periodWmaSum -= periodWmaSub;
        }

        // Hilbert circular buffers (size 3 each for odd/even bar parity).
        Span<double> detrenderOdd = stackalloc double[3]; detrenderOdd.Clear();
        Span<double> detrenderEven = stackalloc double[3]; detrenderEven.Clear();
        Span<double> q1Odd = stackalloc double[3]; q1Odd.Clear();
        Span<double> q1Even = stackalloc double[3]; q1Even.Clear();
        Span<double> jIOdd = stackalloc double[3]; jIOdd.Clear();
        Span<double> jIEven = stackalloc double[3]; jIEven.Clear();
        Span<double> jQOdd = stackalloc double[3]; jQOdd.Clear();
        Span<double> jQEven = stackalloc double[3]; jQEven.Clear();

        double prevDetrenderOdd = 0.0, prevDetrenderEven = 0.0;
        double prevDetrenderInputOdd = 0.0, prevDetrenderInputEven = 0.0;
        double prevQ1Odd = 0.0, prevQ1Even = 0.0;
        double prevQ1InputOdd = 0.0, prevQ1InputEven = 0.0;
        double prevJIOdd = 0.0, prevJIEven = 0.0;
        double prevJIInputOdd = 0.0, prevJIInputEven = 0.0;
        double prevJQOdd = 0.0, prevJQEven = 0.0;
        double prevJQInputOdd = 0.0, prevJQInputEven = 0.0;

        int hilbertIdx = 0;
        double period = 0.0;
        double smoothPeriod = 0.0;
        double prevI2 = 0.0, prevQ2 = 0.0;
        double re = 0.0, im = 0.0;
        double i1ForOddPrev2 = 0.0, i1ForOddPrev3 = 0.0;
        double i1ForEvenPrev2 = 0.0, i1ForEvenPrev3 = 0.0;

        bool needsPhase = mode is HilbertMode.DcPhase or HilbertMode.Sine or HilbertMode.TrendMode;
        Span<double> smoothPrice = stackalloc double[50];
        if (needsPhase) smoothPrice.Clear();
        int smoothPriceIdx = 0;
        double dcPhase = 0.0;
        double prevSine = 0.0, prevLeadSine = 0.0;
        double iTrend1 = 0.0, iTrend2 = 0.0, iTrend3 = 0.0;
        int daysInTrend = 0;

        for (; today < m; today++)
        {
            double adjustedPrevPeriod = (0.075 * period) + 0.54;

            double todayValue = src[today];
            periodWmaSub += todayValue;
            periodWmaSub -= trailingWmaValue;
            periodWmaSum += todayValue * 4.0;
            trailingWmaValue = src[trailingWmaIdx++];
            double smoothedValue = periodWmaSum * 0.1;
            periodWmaSum -= periodWmaSub;

            if (needsPhase)
                smoothPrice[smoothPriceIdx] = smoothedValue;

            double q1, i2, q2, currentI1;
            if ((today & 1) == 0)
            {
                double detrender = HilbertStep(detrenderEven, hilbertIdx, ref prevDetrenderEven, ref prevDetrenderInputEven, smoothedValue, adjustedPrevPeriod);
                q1 = HilbertStep(q1Even, hilbertIdx, ref prevQ1Even, ref prevQ1InputEven, detrender, adjustedPrevPeriod);
                double jI = HilbertStep(jIEven, hilbertIdx, ref prevJIEven, ref prevJIInputEven, i1ForEvenPrev3, adjustedPrevPeriod);
                double jQ = HilbertStep(jQEven, hilbertIdx, ref prevJQEven, ref prevJQInputEven, q1, adjustedPrevPeriod);

                if (++hilbertIdx == 3)
                    hilbertIdx = 0;

                q2 = (0.2 * (q1 + jI)) + (0.8 * prevQ2);
                i2 = (0.2 * (i1ForEvenPrev3 - jQ)) + (0.8 * prevI2);
                currentI1 = i1ForEvenPrev3;

                i1ForOddPrev3 = i1ForOddPrev2;
                i1ForOddPrev2 = detrender;
            }
            else
            {
                double detrender = HilbertStep(detrenderOdd, hilbertIdx, ref prevDetrenderOdd, ref prevDetrenderInputOdd, smoothedValue, adjustedPrevPeriod);
                q1 = HilbertStep(q1Odd, hilbertIdx, ref prevQ1Odd, ref prevQ1InputOdd, detrender, adjustedPrevPeriod);
                double jI = HilbertStep(jIOdd, hilbertIdx, ref prevJIOdd, ref prevJIInputOdd, i1ForOddPrev3, adjustedPrevPeriod);
                double jQ = HilbertStep(jQOdd, hilbertIdx, ref prevJQOdd, ref prevJQInputOdd, q1, adjustedPrevPeriod);

                q2 = (0.2 * (q1 + jI)) + (0.8 * prevQ2);
                i2 = (0.2 * (i1ForOddPrev3 - jQ)) + (0.8 * prevI2);
                currentI1 = i1ForOddPrev3;

                i1ForEvenPrev3 = i1ForEvenPrev2;
                i1ForEvenPrev2 = detrender;
            }

            re = (0.2 * ((i2 * prevI2) + (q2 * prevQ2))) + (0.8 * re);
            im = (0.2 * ((i2 * prevQ2) - (q2 * prevI2))) + (0.8 * im);
            prevQ2 = q2;
            prevI2 = i2;

            tempReal = period;
            if (im != 0.0 && re != 0.0)
                period = 360.0 / (Math.Atan(im / re) * TaHelpers.Rad2Deg);

            double tempReal2 = 1.5 * tempReal;
            if (period > tempReal2)
                period = tempReal2;
            tempReal2 = 0.67 * tempReal;
            if (period < tempReal2)
                period = tempReal2;

            if (period < 6.0)
                period = 6.0;
            else if (period > 50.0)
                period = 50.0;

            period = (0.2 * period) + (0.8 * tempReal);
            smoothPeriod = (0.33 * period) + (0.67 * smoothPeriod);

            if (mode == HilbertMode.DcPeriod)
            {
                if (today >= 32)
                    out0[start + today] = smoothPeriod;
                continue;
            }

            if (mode == HilbertMode.Phasor)
            {
                if (today >= 32)
                {
                    out0[start + today] = currentI1;
                    out1[start + today] = q1;
                }
                continue;
            }

            double prevDcPhase = dcPhase;
            double dcPeriod = smoothPeriod + 0.5;
            int dcPeriodInt = dcPeriod > 0.0 ? Math.Min((int)dcPeriod, 50) : 0;

            double realPart = 0.0;
            double imagPart = 0.0;
            int idx = smoothPriceIdx;
            for (int i = 0; i < dcPeriodInt; i++)
            {
                double angle = (i * ConstDeg2RadBy360) / dcPeriodInt;
                double price = smoothPrice[idx];
                realPart += Math.Sin(angle) * price;
                imagPart += Math.Cos(angle) * price;
                idx = idx == 0 ? 49 : idx - 1;
            }

            double absImag = Math.Abs(imagPart);
            if (absImag > 0.0)
            {
                dcPhase = Math.Atan(realPart / imagPart) * TaHelpers.Rad2Deg;
            }
            else if (absImag <= 0.01)
            {
                if (realPart < 0.0)
                    dcPhase -= 90.0;
                else if (realPart > 0.0)
                    dcPhase += 90.0;
            }
            dcPhase += 90.0;

            // Compensate for one bar lag of the 4-bar WMA smoother.
            if (smoothPeriod > 0.0)
                dcPhase += 360.0 / smoothPeriod;
            if (imagPart < 0.0)
                dcPhase += 180.0;
            if (dcPhase > 315.0)
                dcPhase -= 360.0;

            if (mode == HilbertMode.DcPhase)
            {
                if (today >= 63)
                    out0[start + today] = dcPhase;
            }
            else if (mode == HilbertMode.Sine)
            {
                if (today >= 63)
                {
                    out0[start + today] = Math.Sin(dcPhase * TaHelpers.Deg2Rad);
                    out1[start + today] = Math.Sin((dcPhase + 45.0) * TaHelpers.Deg2Rad);
                }
            }
            else
            {
                double sine = Math.Sin(dcPhase * TaHelpers.Deg2Rad);
                double leadSine = Math.Sin((dcPhase + 45.0) * TaHelpers.Deg2Rad);

                int trendBars = Math.Min(dcPeriodInt, today + 1);
                double trendSum = 0.0;
                for (int j = 0; j < trendBars; j++)
                    trendSum += src[today - j];
                if (trendBars > 0)
                    trendSum /= trendBars;

                double trendline = (4.0 * trendSum + 3.0 * iTrend1 + 2.0 * iTrend2 + iTrend3) / 10.0;
                iTrend3 = iTrend2;
                iTrend2 = iTrend1;
                iTrend1 = trendSum;

                int trend = 1;
                if (((sine > leadSine) && (prevSine <= prevLeadSine)) ||
                    ((sine < leadSine) && (prevSine >= prevLeadSine)))
                {
                    daysInTrend = 0;
                    trend = 0;
                }
                daysInTrend++;

                if (daysInTrend < (0.5 * smoothPeriod))
                    trend = 0;

                double phaseDiff = dcPhase - prevDcPhase;
                if (smoothPeriod != 0.0 &&
                    phaseDiff > (0.67 * 360.0 / smoothPeriod) &&
                    phaseDiff < (1.5 * 360.0 / smoothPeriod))
                {
                    trend = 0;
                }

                double smoothNow = smoothPrice[smoothPriceIdx];
                if (trendline != 0.0 && Math.Abs((smoothNow - trendline) / trendline) >= 0.015)
                    trend = 1;

                if (today >= 63)
                    intOut[start + today] = trend;

                prevSine = sine;
                prevLeadSine = leadSine;
            }

            if (++smoothPriceIdx == 50)
                smoothPriceIdx = 0;
        }

        return begIdx;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double HilbertStep(
        Span<double> ring,
        int hilbertIdx,
        ref double prev,
        ref double prevInput,
        double input,
        double adjustedPrevPeriod)
    {
        const double a = 0.0962;
        const double b = 0.5769;
        double hilbertTempReal = a * input;
        double result = -ring[hilbertIdx];
        ring[hilbertIdx] = hilbertTempReal;
        result += hilbertTempReal;
        result -= prev;
        prev = b * prevInput;
        result += prev;
        prevInput = input;
        return result * adjustedPrevPeriod;
    }

    // =========================================================================
    // Statistic Functions
    // =========================================================================

    private static int ComputeBeta(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        int period = (int)parameters[0];
        TaHelpers.ValidatePeriod(period, 1, 100_000);

        double[] in0 = inputs[0];
        double[] in1 = inputs[1];
        Span<double> output = doubleOutputs[0];
        int n = in0.Length;

        int start = TaHelpers.FindFirstValid(in0, in1);
        int begIdx = start + period;
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, begIdx);

        double lastPriceX = in0[start];
        double lastPriceY = in1[start];
        double trailingLastPriceX = lastPriceX;
        double trailingLastPriceY = lastPriceY;
        int trailingIdx = start + 1;

        double sXX = 0.0, sXY = 0.0, sX = 0.0, sY = 0.0;
        for (int i = start + 1; i < begIdx; i++)
        {
            double px = in0[i];
            double x = !TaHelpers.IsZero(lastPriceX) ? (px - lastPriceX) / lastPriceX : 0.0;
            lastPriceX = px;

            double py = in1[i];
            double y = !TaHelpers.IsZero(lastPriceY) ? (py - lastPriceY) / lastPriceY : 0.0;
            lastPriceY = py;

            sXX += x * x;
            sXY += x * y;
            sX += x;
            sY += y;
        }

        double p = period;
        for (int i = begIdx; i < n; i++)
        {
            double px = in0[i];
            double x = !TaHelpers.IsZero(lastPriceX) ? (px - lastPriceX) / lastPriceX : 0.0;
            lastPriceX = px;

            double py = in1[i];
            double y = !TaHelpers.IsZero(lastPriceY) ? (py - lastPriceY) / lastPriceY : 0.0;
            lastPriceY = py;

            sXX += x * x;
            sXY += x * y;
            sX += x;
            sY += y;

            double denom = (p * sXX) - (sX * sX);
            output[i] = !TaHelpers.IsZero(denom) ? ((p * sXY) - (sX * sY)) / denom : 0.0;

            double tpx = in0[trailingIdx];
            double tx = !TaHelpers.IsZero(trailingLastPriceX) ? (tpx - trailingLastPriceX) / trailingLastPriceX : 0.0;
            trailingLastPriceX = tpx;

            double tpy = in1[trailingIdx];
            double ty = !TaHelpers.IsZero(trailingLastPriceY) ? (tpy - trailingLastPriceY) / trailingLastPriceY : 0.0;
            trailingLastPriceY = tpy;
            trailingIdx++;

            sXX -= tx * tx;
            sXY -= tx * ty;
            sX -= tx;
            sY -= ty;
        }

        return begIdx;
    }

    private static int ComputeCorrel(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        int period = (int)parameters[0];
        TaHelpers.ValidatePeriod(period, 1, 100_000);

        double[] in0 = inputs[0];
        double[] in1 = inputs[1];
        Span<double> output = doubleOutputs[0];
        int n = in0.Length;

        int start = TaHelpers.FindFirstValid(in0, in1);
        int begIdx = start + period - 1;
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, begIdx);
        if (period == 1)
        {
            output[start..n].Fill(0.0);
            return start;
        }

        double sumX = 0.0, sumY = 0.0, sumX2 = 0.0, sumY2 = 0.0, sumXY = 0.0;
        for (int i = start; i < begIdx; i++)
        {
            double x = in0[i];
            double y = in1[i];
            sumX += x;
            sumY += y;
            sumX2 += x * x;
            sumY2 += y * y;
            sumXY += x * y;
        }

        double p = period;
        int trailing = start;
        for (int i = begIdx; i < n; i++)
        {
            double x = in0[i];
            double y = in1[i];
            sumX += x;
            sumY += y;
            sumX2 += x * x;
            sumY2 += y * y;
            sumXY += x * y;

            double varX = sumX2 - (sumX * sumX) / p;
            double varY = sumY2 - (sumY * sumY) / p;
            double denom = varX * varY;
            output[i] = varX > 0.0 && varY > 0.0 && denom >= TaHelpers.Epsilon
                ? (sumXY - (sumX * sumY) / p) / Math.Sqrt(denom)
                : 0.0;

            double tx = in0[trailing];
            double ty = in1[trailing++];
            sumX -= tx;
            sumY -= ty;
            sumX2 -= tx * tx;
            sumY2 -= ty * ty;
            sumXY -= tx * ty;
        }

        return begIdx;
    }

    private static int ComputeLinearReg(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        ComputeLinearRegCore(inputs[0], (int)parameters[0], doubleOutputs[0], LinearRegMode.Value);

    private static int ComputeLinearRegAngle(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        ComputeLinearRegCore(inputs[0], (int)parameters[0], doubleOutputs[0], LinearRegMode.Angle);

    private static int ComputeLinearRegIntercept(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        ComputeLinearRegCore(inputs[0], (int)parameters[0], doubleOutputs[0], LinearRegMode.Intercept);

    private static int ComputeLinearRegSlope(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        ComputeLinearRegCore(inputs[0], (int)parameters[0], doubleOutputs[0], LinearRegMode.Slope);

    private static int ComputeTsf(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs) =>
        ComputeLinearRegCore(inputs[0], (int)parameters[0], doubleOutputs[0], LinearRegMode.Forecast);

    private static int ComputeLinearRegCore(
        ReadOnlySpan<double> input,
        int period,
        Span<double> output,
        LinearRegMode mode)
    {
        TaHelpers.ValidatePeriod(period, 2, 100_000);

        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        int begIdx = start + period - 1;
        if (begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, begIdx);

        double p = period;
        double sumX = p * (p - 1.0) * 0.5;
        double divisor = p * p * (p * p - 1.0) / 12.0;

        for (int i = begIdx; i < n; i++)
        {
            int windowStart = i - period + 1;
            double sumY = 0.0;
            double sumXY = 0.0;
            for (int k = 0; k < period; k++)
            {
                double v = input[windowStart + k];
                sumY += v;
                sumXY += k * v;
            }

            double m = (p * sumXY - sumX * sumY) / divisor;
            output[i] = mode switch
            {
                LinearRegMode.Slope => m,
                LinearRegMode.Angle => Math.Atan(m) * TaHelpers.Rad2Deg,
                LinearRegMode.Intercept => (sumY - m * sumX) / p,
                LinearRegMode.Value => (sumY - m * sumX) / p + m * (p - 1.0),
                LinearRegMode.Forecast => (sumY - m * sumX) / p + m * p,
                _ => throw new InvalidOperationException(),
            };
        }

        return begIdx;
    }

    private static int ComputeStdDev(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        int period = (int)parameters[0];
        double nbDev = parameters[1];
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        TaHelpers.ValidateRange(nbDev, RealMin, RealMax, "nbdev");

        double[] input = inputs[0];
        Span<double> output = doubleOutputs[0];
        int n = input.Length;

        int start = TaHelpers.FindFirstValid(input);
        int begIdx = TaHelpers.VarCore(input, start, period, output);
        for (int i = begIdx; i < n; i++)
        {
            double v = output[i];
            if (v >= TaHelpers.Epsilon)
                output[i] = nbDev == 1.0 ? Math.Sqrt(v) : Math.Sqrt(v) * nbDev;
            else
                output[i] = 0.0;
        }

        return begIdx;
    }

    private static int ComputeVar(
        ReadOnlySpan<double[]> inputs,
        ReadOnlySpan<double> parameters,
        double[][] doubleOutputs,
        int[][] intOutputs)
    {
        int period = (int)parameters[0];
        double nbDev = parameters[1];
        TaHelpers.ValidatePeriod(period, 1, 100_000);
        TaHelpers.ValidateRange(nbDev, RealMin, RealMax, "nbdev");

        double[] input = inputs[0];
        int start = TaHelpers.FindFirstValid(input);
        return TaHelpers.VarCore(input, start, period, doubleOutputs[0]);
    }
}
