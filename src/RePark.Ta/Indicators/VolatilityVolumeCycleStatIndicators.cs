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
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        ReadOnlySpan<double> high = inputs[0].Span;
        ReadOnlySpan<double> low = inputs[1].Span;
        ReadOnlySpan<double> close = inputs[2].Span;
        ReadOnlySpan<double> volume = inputs[3].Span;
        Span<double> output = doubleOutputs[0].Span;
        int n = Math.Min(Math.Min(high.Length, low.Length), Math.Min(close.Length, volume.Length));

        int start = TaHelpers.FindFirstValid(high[..n], low[..n], close[..n], volume[..n]);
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
            double c = close[i];
            double vol = volume[i];
            if (!double.IsFinite(h) || !double.IsFinite(l) || !double.IsFinite(c) || !double.IsFinite(vol))
            {
                ad = double.NaN;
            }
            else if (!double.IsNaN(ad))
            {
                double range = h - l;
                if (range > 0.0)
                    ad += ((c - l) - (h - c)) / range * vol;
            }
            output[i] = ad;
        }

        return start;
    }

    private static int ComputeAdosc(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        int fastPeriod = (int)parameters[0];
        int slowPeriod = (int)parameters[1];
        TaHelpers.ValidatePeriod(fastPeriod, 2, 100_000, "fastperiod");
        TaHelpers.ValidatePeriod(slowPeriod, 2, 100_000, "slowperiod");

        ReadOnlySpan<double> high = inputs[0].Span;
        ReadOnlySpan<double> low = inputs[1].Span;
        ReadOnlySpan<double> close = inputs[2].Span;
        ReadOnlySpan<double> volume = inputs[3].Span;
        Span<double> output = doubleOutputs[0].Span;
        int n = Math.Min(Math.Min(high.Length, low.Length), Math.Min(close.Length, volume.Length));

        int start = TaHelpers.FindFirstValid(high[..n], low[..n], close[..n], volume[..n]);
        int slowestPeriod = Math.Max(fastPeriod, slowPeriod);
        int begIdx = start + slowestPeriod - 1;
        if (start >= n || begIdx >= n)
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
        if (!double.IsFinite(h) || !double.IsFinite(l) || !double.IsFinite(c) || !double.IsFinite(vol) || double.IsNaN(ad))
            return double.NaN;
        double range = h - l;
        if (range > 0.0)
            ad += ((c - l) - (h - c)) / range * vol;
        return ad;
    }

    private static int ComputeObv(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        ReadOnlySpan<double> real = inputs[0].Span;
        ReadOnlySpan<double> volume = inputs[1].Span;
        Span<double> output = doubleOutputs[0].Span;
        int n = Math.Min(real.Length, volume.Length);

        int start = TaHelpers.FindFirstValid(real[..n], volume[..n]);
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
            double vol = volume[i];
            if (!double.IsFinite(curr) || !double.IsFinite(vol))
            {
                prevObv = double.NaN;
            }
            else if (!double.IsNaN(prevObv))
            {
                if (curr > prevReal)
                    prevObv += vol;
                else if (curr < prevReal)
                    prevObv -= vol;
            }
            output[i] = prevObv;
            prevReal = curr;
        }

        return start;
    }

    // =========================================================================
    // Volatility Indicators
    // =========================================================================

    private static int ComputeTrange(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        ReadOnlySpan<double> high = inputs[0].Span;
        ReadOnlySpan<double> low = inputs[1].Span;
        ReadOnlySpan<double> close = inputs[2].Span;
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(high[..n], low[..n], close[..n]);
        return TaHelpers.TrueRangeCore(high[..n], low[..n], close[..n], start, doubleOutputs[0].Span);
    }

    private static int ComputeAtr(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        int period = (int)parameters[0];
        TaHelpers.ValidatePeriod(period, 1, 100_000);

        ReadOnlySpan<double> high = inputs[0].Span;
        ReadOnlySpan<double> low = inputs[1].Span;
        ReadOnlySpan<double> close = inputs[2].Span;
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(high[..n], low[..n], close[..n]);
        return ComputeAtrCore(high[..n], low[..n], close[..n], start, period, doubleOutputs[0].Span);
    }

    private static int ComputeNatr(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        int period = (int)parameters[0];
        TaHelpers.ValidatePeriod(period, 1, 100_000);

        ReadOnlySpan<double> high = inputs[0].Span;
        ReadOnlySpan<double> low = inputs[1].Span;
        ReadOnlySpan<double> close = inputs[2].Span;
        Span<double> output = doubleOutputs[0].Span;
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));

        int start = TaHelpers.FindFirstValid(high[..n], low[..n], close[..n]);
        int begIdx = ComputeAtrCore(high[..n], low[..n], close[..n], start, period, output);
        for (int i = begIdx; i < n; i++)
        {
            double c = close[i];
            double atr = output[i];
            if (!double.IsFinite(atr) || !double.IsFinite(c))
                output[i] = double.NaN;
            else
                output[i] = !TaHelpers.IsZero(c) ? (atr / c) * 100.0 : 0.0;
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

        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int begIdx = start + period;
        if (start >= n || begIdx >= n)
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
        if (!double.IsFinite(h) || !double.IsFinite(l) || !double.IsFinite(prevClose))
            return double.NaN;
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
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        RunHilbert(inputs[0].Span, HilbertMode.DcPeriod, doubleOutputs[0].Span, Span<double>.Empty, Span<int>.Empty);

    private static int ComputeHtDcPhase(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        RunHilbert(inputs[0].Span, HilbertMode.DcPhase, doubleOutputs[0].Span, Span<double>.Empty, Span<int>.Empty);

    private static int ComputeHtPhasor(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        RunHilbert(inputs[0].Span, HilbertMode.Phasor, doubleOutputs[0].Span, doubleOutputs[1].Span, Span<int>.Empty);

    private static int ComputeHtSine(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        RunHilbert(inputs[0].Span, HilbertMode.Sine, doubleOutputs[0].Span, doubleOutputs[1].Span, Span<int>.Empty);

    private static int ComputeHtTrendMode(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        RunHilbert(inputs[0].Span, HilbertMode.TrendMode, Span<double>.Empty, Span<double>.Empty, intOutputs[0].Span);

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

        if (start >= n || begIdx >= n)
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

        int wmaWarmup = mode is HilbertMode.DcPeriod or HilbertMode.Phasor ? 9 : 34;
        int trailingWmaIdx = 0;
        int today = 0;
        bool hasNonFinite = false;

        double tempReal = src[today++];
        if (!double.IsFinite(tempReal)) hasNonFinite = true;
        double periodWmaSub = tempReal;
        double periodWmaSum = tempReal;
        tempReal = src[today++];
        if (!double.IsFinite(tempReal)) hasNonFinite = true;
        periodWmaSub += tempReal;
        periodWmaSum += tempReal * 2.0;
        tempReal = src[today++];
        if (!double.IsFinite(tempReal)) hasNonFinite = true;
        periodWmaSub += tempReal;
        periodWmaSum += tempReal * 3.0;
        double trailingWmaValue = 0.0;

        for (int w = 0; w < wmaWarmup; w++)
        {
            tempReal = src[today++];
            if (!double.IsFinite(tempReal)) hasNonFinite = true;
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
            double todayValue = src[today];
            if (!double.IsFinite(todayValue)) hasNonFinite = true;
            if (hasNonFinite)
            {
                if (today >= lookback)
                {
                    if (!out0.IsEmpty) out0[start + today] = double.NaN;
                    if (!out1.IsEmpty) out1[start + today] = double.NaN;
                    if (!intOut.IsEmpty) intOut[start + today] = int.MinValue;
                }
                continue;
            }

            double adjustedPrevPeriod = (0.075 * period) + 0.54;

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

            if (!double.IsFinite(smoothPeriod))
            {
                hasNonFinite = true;
                if (today >= lookback)
                {
                    if (!out0.IsEmpty) out0[start + today] = double.NaN;
                    if (!out1.IsEmpty) out1[start + today] = double.NaN;
                    if (!intOut.IsEmpty) intOut[start + today] = int.MinValue;
                }
                continue;
            }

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
                    out0[start + today] = double.IsFinite(currentI1) ? currentI1 : double.NaN;
                    out1[start + today] = double.IsFinite(q1) ? q1 : double.NaN;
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
                    out0[start + today] = double.IsFinite(dcPhase) ? dcPhase : double.NaN;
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
                    intOut[start + today] = double.IsFinite(dcPhase) && double.IsFinite(trendline) ? trend : int.MinValue;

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

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryBetaReturnPair(
        double prevX, double currX, double prevY, double currY,
        out double x, out double y)
    {
        if (!double.IsFinite(prevX) || !double.IsFinite(currX) ||
            !double.IsFinite(prevY) || !double.IsFinite(currY))
        {
            x = 0.0;
            y = 0.0;
            return false;
        }
        x = !TaHelpers.IsZero(prevX) ? (currX - prevX) / prevX : 0.0;
        y = !TaHelpers.IsZero(prevY) ? (currY - prevY) / prevY : 0.0;
        return double.IsFinite(x) && double.IsFinite(y);
    }

    private static int ComputeBeta(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        int period = (int)parameters[0];
        TaHelpers.ValidatePeriod(period, 1, 100_000);

        ReadOnlySpan<double> in0 = inputs[0].Span;
        ReadOnlySpan<double> in1 = inputs[1].Span;
        Span<double> output = doubleOutputs[0].Span;
        int n = Math.Min(in0.Length, in1.Length);

        int start = TaHelpers.FindFirstValid(in0[..n], in1[..n]);
        int begIdx = start + period;
        if (start >= n || begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, begIdx);

        double sXX = 0.0, sXY = 0.0, sX = 0.0, sY = 0.0;
        int nanCount = 0;
        for (int i = start + 1; i < begIdx; i++)
        {
            if (TryBetaReturnPair(in0[i - 1], in0[i], in1[i - 1], in1[i], out double x, out double y))
            {
                sXX += x * x;
                sXY += x * y;
                sX += x;
                sY += y;
            }
            else
            {
                nanCount++;
            }
        }

        double p = period;
        int trailingIdx = start + 1;
        for (int i = begIdx; i < n; i++)
        {
            if (TryBetaReturnPair(in0[i - 1], in0[i], in1[i - 1], in1[i], out double x, out double y))
            {
                sXX += x * x;
                sXY += x * y;
                sX += x;
                sY += y;
            }
            else
            {
                nanCount++;
            }

            if (nanCount > 0)
            {
                output[i] = double.NaN;
            }
            else
            {
                double denom = (p * sXX) - (sX * sX);
                output[i] = double.IsNaN(denom)
                    ? double.NaN
                    : (!TaHelpers.IsZero(denom) ? ((p * sXY) - (sX * sY)) / denom : 0.0);
            }

            if (TryBetaReturnPair(in0[trailingIdx - 1], in0[trailingIdx], in1[trailingIdx - 1], in1[trailingIdx], out double tx, out double ty))
            {
                sXX -= tx * tx;
                sXY -= tx * ty;
                sX -= tx;
                sY -= ty;
            }
            else
            {
                nanCount--;
            }
            trailingIdx++;
        }

        return begIdx;
    }

    private static int ComputeCorrel(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        int period = (int)parameters[0];
        TaHelpers.ValidatePeriod(period, 1, 100_000);

        ReadOnlySpan<double> in0 = inputs[0].Span;
        ReadOnlySpan<double> in1 = inputs[1].Span;
        Span<double> output = doubleOutputs[0].Span;
        int n = Math.Min(in0.Length, in1.Length);

        int start = TaHelpers.FindFirstValid(in0[..n], in1[..n]);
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
                output[i] = double.IsFinite(in0[i]) && double.IsFinite(in1[i]) ? 0.0 : double.NaN;
            return start;
        }

        double sumX = 0.0, sumY = 0.0, sumX2 = 0.0, sumY2 = 0.0, sumXY = 0.0;
        int nanCount = 0;
        for (int i = start; i < begIdx; i++)
        {
            double x = in0[i];
            double y = in1[i];
            if (double.IsFinite(x) && double.IsFinite(y))
            {
                sumX += x;
                sumY += y;
                sumX2 += x * x;
                sumY2 += y * y;
                sumXY += x * y;
            }
            else
            {
                nanCount++;
            }
        }

        double p = period;
        int trailing = start;
        for (int i = begIdx; i < n; i++)
        {
            double x = in0[i];
            double y = in1[i];
            if (double.IsFinite(x) && double.IsFinite(y))
            {
                sumX += x;
                sumY += y;
                sumX2 += x * x;
                sumY2 += y * y;
                sumXY += x * y;
            }
            else
            {
                nanCount++;
            }

            if (nanCount > 0)
            {
                output[i] = double.NaN;
            }
            else
            {
                double varX = sumX2 - (sumX * sumX) / p;
                double varY = sumY2 - (sumY * sumY) / p;
                double denom = varX * varY;
                output[i] = double.IsNaN(denom)
                    ? double.NaN
                    : (varX > 0.0 && varY > 0.0 && denom >= TaHelpers.Epsilon
                        ? (sumXY - (sumX * sumY) / p) / Math.Sqrt(denom)
                        : 0.0);
            }

            double tx = in0[trailing];
            double ty = in1[trailing++];
            if (double.IsFinite(tx) && double.IsFinite(ty))
            {
                sumX -= tx;
                sumY -= ty;
                sumX2 -= tx * tx;
                sumY2 -= ty * ty;
                sumXY -= tx * ty;
            }
            else
            {
                nanCount--;
            }
        }

        return begIdx;
    }

    private static int ComputeLinearReg(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        ComputeLinearRegCore(inputs[0].Span, (int)parameters[0], doubleOutputs[0].Span, LinearRegMode.Value);

    private static int ComputeLinearRegAngle(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        ComputeLinearRegCore(inputs[0].Span, (int)parameters[0], doubleOutputs[0].Span, LinearRegMode.Angle);

    private static int ComputeLinearRegIntercept(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        ComputeLinearRegCore(inputs[0].Span, (int)parameters[0], doubleOutputs[0].Span, LinearRegMode.Intercept);

    private static int ComputeLinearRegSlope(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        ComputeLinearRegCore(inputs[0].Span, (int)parameters[0], doubleOutputs[0].Span, LinearRegMode.Slope);

    private static int ComputeTsf(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs) =>
        ComputeLinearRegCore(inputs[0].Span, (int)parameters[0], doubleOutputs[0].Span, LinearRegMode.Forecast);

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
        if (start >= n || begIdx >= n)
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
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        int period = (int)parameters[0];
        double nbDev = parameters[1];
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        TaHelpers.ValidateRange(nbDev, RealMin, RealMax, "nbdev");

        ReadOnlySpan<double> input = inputs[0].Span;
        Span<double> output = doubleOutputs[0].Span;
        int n = input.Length;

        int start = TaHelpers.FindFirstValid(input);
        int begIdx = TaHelpers.VarCore(input, start, period, output);
        for (int i = begIdx; i < n; i++)
        {
            double v = output[i];
            if (double.IsNaN(v))
                output[i] = double.NaN;
            else if (v >= TaHelpers.Epsilon)
                output[i] = nbDev == 1.0 ? Math.Sqrt(v) : Math.Sqrt(v) * nbDev;
            else
                output[i] = 0.0;
        }

        return begIdx;
    }

    private static int ComputeVar(
        ReadOnlySpan<ReadOnlyMemory<double>> inputs,
        ReadOnlySpan<double> parameters,
        ReadOnlySpan<Memory<double>> doubleOutputs,
        ReadOnlySpan<Memory<int>> intOutputs)
    {
        int period = (int)parameters[0];
        double nbDev = parameters[1];
        TaHelpers.ValidatePeriod(period, 1, 100_000);
        TaHelpers.ValidateRange(nbDev, RealMin, RealMax, "nbdev");

        ReadOnlySpan<double> input = inputs[0].Span;
        int start = TaHelpers.FindFirstValid(input);
        return TaHelpers.VarCore(input, start, period, doubleOutputs[0].Span);
    }
}
