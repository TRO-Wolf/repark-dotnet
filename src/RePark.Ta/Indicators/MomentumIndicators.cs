using System.Runtime.CompilerServices;

namespace RePark.Ta;

public static class MomentumIndicators
{
    private const string Group = "Momentum Indicators";

    private static readonly string[] RealIn = ["real"];
    private static readonly string[] HlIn = ["high", "low"];
    private static readonly string[] HlcIn = ["high", "low", "close"];
    private static readonly string[] OhlcIn = ["open", "high", "low", "close"];
    private static readonly string[] HlcvIn = ["high", "low", "close", "volume"];
    private static readonly string[] OcIn = ["open", "close"];

    private static readonly TaOutputField[] RealOut = [new("real", TaOutputKind.Double)];
    private static readonly TaOutputField[] AroonOut =
    [
        new("aroondown", TaOutputKind.Double),
        new("aroonup", TaOutputKind.Double),
    ];
    private static readonly TaOutputField[] MacdOut =
    [
        new("macd", TaOutputKind.Double),
        new("macdsignal", TaOutputKind.Double),
        new("macdhist", TaOutputKind.Double),
    ];
    private static readonly TaOutputField[] StochOut =
    [
        new("slowk", TaOutputKind.Double),
        new("slowd", TaOutputKind.Double),
    ];
    private static readonly TaOutputField[] StochFOut =
    [
        new("fastk", TaOutputKind.Double),
        new("fastd", TaOutputKind.Double),
    ];

    private static TaParamDef IntParam(string name, int def, int min = 2, int max = 100_000) =>
        new(name, TaParamKind.Int32, def, min, max);

    private static TaParamDef MaParam(string name, MAType def = MAType.Sma) =>
        new(name, TaParamKind.MAType, (int)def, 0, 8);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ValidateMaType(MAType maType, string name)
    {
        int value = (int)maType;
        if (value < 0 || value > 8)
            throw new ArgumentOutOfRangeException(name, $"Parameter '{name}' must be in [0, 8], got {value}.");
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsRecursiveMa(MAType maType) =>
        maType is not (MAType.Sma or MAType.Wma or MAType.Trima);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double TrueRange(double high, double low, double prevClose)
    {
        double tr = high - low;
        double v2 = Math.Abs(prevClose - high);
        if (v2 > tr) tr = v2;
        double v3 = Math.Abs(prevClose - low);
        if (v3 > tr) tr = v3;
        return tr;
    }

    public static void Register(List<TaFunctionDef> list)
    {
        list.Add(new("ADX", Group, HlcIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => Adx(inp[0], inp[1], inp[2], (int)p[0], dOut[0])));

        list.Add(new("ADXR", Group, HlcIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => Adxr(inp[0], inp[1], inp[2], (int)p[0], dOut[0])));

        list.Add(new("APO", Group, RealIn,
            [IntParam("fastperiod", 12, 2), IntParam("slowperiod", 26, 2), MaParam("matype")],
            RealOut,
            (inp, p, dOut, _) => Apo(inp[0], (int)p[0], (int)p[1], (MAType)(int)p[2], dOut[0])));

        list.Add(new("AROON", Group, HlIn, [IntParam("timeperiod", 14, 2)], AroonOut,
            (inp, p, dOut, _) => Aroon(inp[0], inp[1], (int)p[0], dOut[0], dOut[1])));

        list.Add(new("AROONOSC", Group, HlIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => AroonOsc(inp[0], inp[1], (int)p[0], dOut[0])));

        list.Add(new("BOP", Group, OhlcIn, [], RealOut,
            (inp, _, dOut, _) => Bop(inp[0], inp[1], inp[2], inp[3], dOut[0])));

        list.Add(new("CCI", Group, HlcIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => Cci(inp[0], inp[1], inp[2], (int)p[0], dOut[0])));

        list.Add(new("CMO", Group, RealIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => Cmo(inp[0], (int)p[0], dOut[0])));

        list.Add(new("DX", Group, HlcIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => Dx(inp[0], inp[1], inp[2], (int)p[0], dOut[0])));

        list.Add(new("IMI", Group, OcIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => Imi(inp[0], inp[1], (int)p[0], dOut[0])));

        list.Add(new("MACD", Group, RealIn,
            [IntParam("fastperiod", 12, 2), IntParam("slowperiod", 26, 2), IntParam("signalperiod", 9, 1)],
            MacdOut,
            (inp, p, dOut, _) => Macd(inp[0], (int)p[0], (int)p[1], (int)p[2], dOut[0], dOut[1], dOut[2])));

        list.Add(new("MACDEXT", Group, RealIn,
            [
                IntParam("fastperiod", 12, 2), MaParam("fastmatype"),
                IntParam("slowperiod", 26, 2), MaParam("slowmatype"),
                IntParam("signalperiod", 9, 1), MaParam("signalmatype"),
            ],
            MacdOut,
            (inp, p, dOut, _) => MacdExt(
                inp[0], (int)p[0], (MAType)(int)p[1], (int)p[2], (MAType)(int)p[3],
                (int)p[4], (MAType)(int)p[5], dOut[0], dOut[1], dOut[2])));

        list.Add(new("MACDFIX", Group, RealIn, [IntParam("signalperiod", 9, 1)], MacdOut,
            (inp, p, dOut, _) => MacdFix(inp[0], (int)p[0], dOut[0], dOut[1], dOut[2])));

        list.Add(new("MFI", Group, HlcvIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => Mfi(inp[0], inp[1], inp[2], inp[3], (int)p[0], dOut[0])));

        list.Add(new("MINUS_DI", Group, HlcIn, [IntParam("timeperiod", 14, 1)], RealOut,
            (inp, p, dOut, _) => MinusDi(inp[0], inp[1], inp[2], (int)p[0], dOut[0])));

        list.Add(new("MINUS_DM", Group, HlIn, [IntParam("timeperiod", 14, 1)], RealOut,
            (inp, p, dOut, _) => MinusDm(inp[0], inp[1], (int)p[0], dOut[0])));

        list.Add(new("MOM", Group, RealIn, [IntParam("timeperiod", 10, 1)], RealOut,
            (inp, p, dOut, _) => Mom(inp[0], (int)p[0], dOut[0])));

        list.Add(new("PLUS_DI", Group, HlcIn, [IntParam("timeperiod", 14, 1)], RealOut,
            (inp, p, dOut, _) => PlusDi(inp[0], inp[1], inp[2], (int)p[0], dOut[0])));

        list.Add(new("PLUS_DM", Group, HlIn, [IntParam("timeperiod", 14, 1)], RealOut,
            (inp, p, dOut, _) => PlusDm(inp[0], inp[1], (int)p[0], dOut[0])));

        list.Add(new("PPO", Group, RealIn,
            [IntParam("fastperiod", 12, 2), IntParam("slowperiod", 26, 2), MaParam("matype")],
            RealOut,
            (inp, p, dOut, _) => Ppo(inp[0], (int)p[0], (int)p[1], (MAType)(int)p[2], dOut[0])));

        list.Add(new("ROC", Group, RealIn, [IntParam("timeperiod", 10, 1)], RealOut,
            (inp, p, dOut, _) => Roc(inp[0], (int)p[0], dOut[0])));

        list.Add(new("ROCP", Group, RealIn, [IntParam("timeperiod", 10, 1)], RealOut,
            (inp, p, dOut, _) => RocP(inp[0], (int)p[0], dOut[0])));

        list.Add(new("ROCR", Group, RealIn, [IntParam("timeperiod", 10, 1)], RealOut,
            (inp, p, dOut, _) => RocR(inp[0], (int)p[0], dOut[0])));

        list.Add(new("ROCR100", Group, RealIn, [IntParam("timeperiod", 10, 1)], RealOut,
            (inp, p, dOut, _) => RocR100(inp[0], (int)p[0], dOut[0])));

        list.Add(new("RSI", Group, RealIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => Rsi(inp[0], (int)p[0], dOut[0])));

        list.Add(new("STOCH", Group, HlcIn,
            [
                IntParam("fastk_period", 5, 1),
                IntParam("slowk_period", 3, 1), MaParam("slowk_matype"),
                IntParam("slowd_period", 3, 1), MaParam("slowd_matype"),
            ],
            StochOut,
            (inp, p, dOut, _) => Stoch(
                inp[0], inp[1], inp[2], (int)p[0], (int)p[1], (MAType)(int)p[2],
                (int)p[3], (MAType)(int)p[4], dOut[0], dOut[1])));

        list.Add(new("STOCHF", Group, HlcIn,
            [IntParam("fastk_period", 5, 1), IntParam("fastd_period", 3, 1), MaParam("fastd_matype")],
            StochFOut,
            (inp, p, dOut, _) => StochF(
                inp[0], inp[1], inp[2], (int)p[0], (int)p[1], (MAType)(int)p[2], dOut[0], dOut[1])));

        list.Add(new("STOCHRSI", Group, RealIn,
            [
                IntParam("timeperiod", 14, 2),
                IntParam("fastk_period", 5, 1),
                IntParam("fastd_period", 3, 1),
                MaParam("fastd_matype"),
            ],
            StochFOut,
            (inp, p, dOut, _) => StochRsi(
                inp[0], (int)p[0], (int)p[1], (int)p[2], (MAType)(int)p[3], dOut[0], dOut[1])));

        list.Add(new("TRIX", Group, RealIn, [IntParam("timeperiod", 30, 1)], RealOut,
            (inp, p, dOut, _) => Trix(inp[0], (int)p[0], dOut[0])));

        list.Add(new("ULTOSC", Group, HlcIn,
            [IntParam("timeperiod1", 7, 1), IntParam("timeperiod2", 14, 1), IntParam("timeperiod3", 28, 1)],
            RealOut,
            (inp, p, dOut, _) => UltOsc(inp[0], inp[1], inp[2], (int)p[0], (int)p[1], (int)p[2], dOut[0])));

        list.Add(new("WILLR", Group, HlcIn, [IntParam("timeperiod", 14, 2)], RealOut,
            (inp, p, dOut, _) => WillR(inp[0], inp[1], inp[2], (int)p[0], dOut[0])));
    }

    public static int Adx(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int start = TaHelpers.FindFirstValid(high, low, close);
        return AdxCore(high, low, close, start, timeperiod, output);
    }

    private static int AdxCore(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int start, int period, Span<double> output)
    {
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int lookback = 2 * period - 1;
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + lookback;
        TaHelpers.FillNaN(output, begIdx);

        double prevHigh = high[start];
        double prevLow = low[start];
        double prevClose = close[start];
        double prevTR = 0.0;
        double prevPlusDM = 0.0;
        double prevMinusDM = 0.0;

        int firstSmoothed = start + period;
        for (int i = start + 1; i < firstSmoothed; i++)
        {
            double h = high[i], l = low[i];
            double diffP = h - prevHigh;
            double diffM = prevLow - l;
            if (diffM > 0.0 && diffP < diffM)
                prevMinusDM += diffM;
            else if (diffP > 0.0 && diffP > diffM)
                prevPlusDM += diffP;

            prevTR += TrueRange(h, l, prevClose);
            prevHigh = h;
            prevLow = l;
            prevClose = close[i];
        }

        double sumDX = 0.0;
        for (int i = firstSmoothed; i <= begIdx; i++)
        {
            double h = high[i], l = low[i];
            double diffP = h - prevHigh;
            double diffM = prevLow - l;
            prevMinusDM -= prevMinusDM / period;
            prevPlusDM -= prevPlusDM / period;
            if (diffM > 0.0 && diffP < diffM)
                prevMinusDM += diffM;
            else if (diffP > 0.0 && diffP > diffM)
                prevPlusDM += diffP;

            prevTR = prevTR - (prevTR / period) + TrueRange(h, l, prevClose);
            prevHigh = h;
            prevLow = l;
            prevClose = close[i];

            if (!TaHelpers.IsZero(prevTR))
            {
                double minusDI = 100.0 * (prevMinusDM / prevTR);
                double plusDI = 100.0 * (prevPlusDM / prevTR);
                double sum = minusDI + plusDI;
                if (!TaHelpers.IsZero(sum))
                    sumDX += 100.0 * (Math.Abs(minusDI - plusDI) / sum);
            }
        }

        double prevADX = sumDX / period;
        output[begIdx] = prevADX;

        for (int i = begIdx + 1; i < n; i++)
        {
            double h = high[i], l = low[i];
            double diffP = h - prevHigh;
            double diffM = prevLow - l;
            prevMinusDM -= prevMinusDM / period;
            prevPlusDM -= prevPlusDM / period;
            if (diffM > 0.0 && diffP < diffM)
                prevMinusDM += diffM;
            else if (diffP > 0.0 && diffP > diffM)
                prevPlusDM += diffP;

            prevTR = prevTR - (prevTR / period) + TrueRange(h, l, prevClose);
            prevHigh = h;
            prevLow = l;
            prevClose = close[i];

            if (!TaHelpers.IsZero(prevTR))
            {
                double minusDI = 100.0 * (prevMinusDM / prevTR);
                double plusDI = 100.0 * (prevPlusDM / prevTR);
                double sum = minusDI + plusDI;
                if (!TaHelpers.IsZero(sum))
                {
                    double dx = 100.0 * (Math.Abs(minusDI - plusDI) / sum);
                    prevADX = ((prevADX * (period - 1)) + dx) / period;
                }
            }
            output[i] = prevADX;
        }

        return begIdx;
    }

    public static int Adxr(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(high, low, close);
        int lookback = 3 * timeperiod - 2;
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        double[] adx = new double[n];
        AdxCore(high, low, close, start, timeperiod, adx);

        int begIdx = start + lookback;
        TaHelpers.FillNaN(output, begIdx);
        int offset = timeperiod - 1;
        for (int i = begIdx; i < n; i++)
            output[i] = (adx[i] + adx[i - offset]) / 2.0;

        return begIdx;
    }

    public static int Apo(ReadOnlySpan<double> input, int fastPeriod, int slowPeriod, MAType maType,
        Span<double> output) =>
        PriceOscillatorCore(input, fastPeriod, slowPeriod, maType, percentage: false, output);

    public static int Ppo(ReadOnlySpan<double> input, int fastPeriod, int slowPeriod, MAType maType,
        Span<double> output) =>
        PriceOscillatorCore(input, fastPeriod, slowPeriod, maType, percentage: true, output);

    private static int PriceOscillatorCore(ReadOnlySpan<double> input, int fastPeriod, int slowPeriod,
        MAType maType, bool percentage, Span<double> output)
    {
        TaHelpers.ValidatePeriod(fastPeriod, 2, 100_000, "fastperiod");
        TaHelpers.ValidatePeriod(slowPeriod, 2, 100_000, "slowperiod");
        ValidateMaType(maType, "matype");

        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        if (start >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        if (slowPeriod < fastPeriod)
            (fastPeriod, slowPeriod) = (slowPeriod, fastPeriod);

        double[] slowBuf = new double[n];
        int slowBeg = OverlapIndicators.MaCore(input, start, slowPeriod, maType, slowBuf);
        if (slowBeg >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        double[] fastBuf = new double[n];
        int fastBeg = OverlapIndicators.MaCore(input, start, fastPeriod, maType, fastBuf);
        if (fastBeg >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = Math.Max(slowBeg, fastBeg);
        if (fastBeg < begIdx && IsRecursiveMa(maType))
            OverlapIndicators.MaCore(input, start + (begIdx - fastBeg), fastPeriod, maType, fastBuf);
        if (slowBeg < begIdx && IsRecursiveMa(maType))
            OverlapIndicators.MaCore(input, start + (begIdx - slowBeg), slowPeriod, maType, slowBuf);

        TaHelpers.FillNaN(output, begIdx);
        if (percentage)
        {
            for (int i = begIdx; i < n; i++)
            {
                double s = slowBuf[i];
                output[i] = !TaHelpers.IsZero(s) ? ((fastBuf[i] - s) / s) * 100.0 : 0.0;
            }
        }
        else
        {
            for (int i = begIdx; i < n; i++)
                output[i] = fastBuf[i] - slowBuf[i];
        }

        return begIdx;
    }

    public static int Aroon(ReadOnlySpan<double> high, ReadOnlySpan<double> low, int timeperiod,
        Span<double> outAroonDown, Span<double> outAroonUp)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int n = Math.Min(high.Length, low.Length);
        int start = TaHelpers.FindFirstValid(high, low);
        if (start >= n || n - start <= timeperiod)
        {
            outAroonDown.Fill(double.NaN);
            outAroonUp.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(outAroonDown, begIdx);
        TaHelpers.FillNaN(outAroonUp, begIdx);

        double factor = 100.0 / timeperiod;
        int lowestIdx = -1, highestIdx = -1;
        double lowest = 0.0, highest = 0.0;

        for (int today = begIdx; today < n; today++)
        {
            int trailing = today - timeperiod;

            if (lowestIdx < trailing)
            {
                lowestIdx = trailing;
                lowest = low[trailing];
                for (int j = trailing + 1; j <= today; j++)
                {
                    double v = low[j];
                    if (v <= lowest)
                    {
                        lowestIdx = j;
                        lowest = v;
                    }
                }
            }
            else
            {
                double v = low[today];
                if (v <= lowest)
                {
                    lowestIdx = today;
                    lowest = v;
                }
            }

            if (highestIdx < trailing)
            {
                highestIdx = trailing;
                highest = high[trailing];
                for (int j = trailing + 1; j <= today; j++)
                {
                    double v = high[j];
                    if (v >= highest)
                    {
                        highestIdx = j;
                        highest = v;
                    }
                }
            }
            else
            {
                double v = high[today];
                if (v >= highest)
                {
                    highestIdx = today;
                    highest = v;
                }
            }

            outAroonDown[today] = factor * (timeperiod - (today - lowestIdx));
            outAroonUp[today] = factor * (timeperiod - (today - highestIdx));
        }

        return begIdx;
    }

    public static int AroonOsc(ReadOnlySpan<double> high, ReadOnlySpan<double> low, int timeperiod,
        Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int n = Math.Min(high.Length, low.Length);
        int start = TaHelpers.FindFirstValid(high, low);
        if (start >= n || n - start <= timeperiod)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(output, begIdx);

        double factor = 100.0 / timeperiod;
        int lowestIdx = -1, highestIdx = -1;
        double lowest = 0.0, highest = 0.0;

        for (int today = begIdx; today < n; today++)
        {
            int trailing = today - timeperiod;

            if (lowestIdx < trailing)
            {
                lowestIdx = trailing;
                lowest = low[trailing];
                for (int j = trailing + 1; j <= today; j++)
                {
                    double v = low[j];
                    if (v <= lowest)
                    {
                        lowestIdx = j;
                        lowest = v;
                    }
                }
            }
            else
            {
                double v = low[today];
                if (v <= lowest)
                {
                    lowestIdx = today;
                    lowest = v;
                }
            }

            if (highestIdx < trailing)
            {
                highestIdx = trailing;
                highest = high[trailing];
                for (int j = trailing + 1; j <= today; j++)
                {
                    double v = high[j];
                    if (v >= highest)
                    {
                        highestIdx = j;
                        highest = v;
                    }
                }
            }
            else
            {
                double v = high[today];
                if (v >= highest)
                {
                    highestIdx = today;
                    highest = v;
                }
            }

            output[today] = factor * (highestIdx - lowestIdx);
        }

        return begIdx;
    }

    public static int Bop(ReadOnlySpan<double> open, ReadOnlySpan<double> high,
        ReadOnlySpan<double> low, ReadOnlySpan<double> close, Span<double> output)
    {
        int n = Math.Min(Math.Min(open.Length, high.Length), Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(open, high, low, close);
        if (start >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, start);
        for (int i = start; i < n; i++)
        {
            double o = open[i], h = high[i], l = low[i], c = close[i];
            if (!double.IsFinite(o) || !double.IsFinite(h) || !double.IsFinite(l) || !double.IsFinite(c))
            {
                output[i] = double.NaN;
                continue;
            }
            double range = h - l;
            output[i] = range > 0.0 ? (c - o) / range : 0.0;
        }

        return start;
    }

    public static int Cci(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(high, low, close);
        int lookback = timeperiod - 1;
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + lookback;
        TaHelpers.FillNaN(output, begIdx);

        double[] circBuf = new double[timeperiod];
        int circIdx = 0;
        for (int i = start; i < begIdx; i++)
            circBuf[circIdx++] = (high[i] + low[i] + close[i]) / 3.0;

        for (int i = begIdx; i < n; i++)
        {
            double lastValue = (high[i] + low[i] + close[i]) / 3.0;
            circBuf[circIdx] = lastValue;

            double sum = 0.0;
            for (int j = 0; j < timeperiod; j++)
                sum += circBuf[j];
            double avg = sum / timeperiod;

            double sumAbsDev = 0.0;
            for (int j = 0; j < timeperiod; j++)
                sumAbsDev += Math.Abs(circBuf[j] - avg);

            double meanDev = sumAbsDev / timeperiod;
            double diff = lastValue - avg;
            output[i] = !TaHelpers.IsZero(meanDev) ? diff / (0.015 * meanDev) : 0.0;

            circIdx++;
            if (circIdx == timeperiod) circIdx = 0;
        }

        return begIdx;
    }

    public static int Cmo(ReadOnlySpan<double> input, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        if (start >= n || n - start <= timeperiod)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(output, begIdx);

        double prevGain = 0.0, prevLoss = 0.0;
        double prevValue = input[start];
        for (int i = start + 1; i <= begIdx; i++)
        {
            double curr = input[i];
            double delta = curr - prevValue;
            prevValue = curr;
            if (delta < 0.0) prevLoss -= delta;
            else prevGain += delta;
        }

        prevLoss /= timeperiod;
        prevGain /= timeperiod;

        double sum = prevGain + prevLoss;
        output[begIdx] = !TaHelpers.IsZero(sum) ? 100.0 * ((prevGain - prevLoss) / sum) : 0.0;

        for (int i = begIdx + 1; i < n; i++)
        {
            double curr = input[i];
            double delta = curr - prevValue;
            prevValue = curr;
            prevLoss *= timeperiod - 1;
            prevGain *= timeperiod - 1;
            if (delta < 0.0) prevLoss -= delta;
            else prevGain += delta;
            prevLoss /= timeperiod;
            prevGain /= timeperiod;

            sum = prevGain + prevLoss;
            output[i] = !TaHelpers.IsZero(sum) ? 100.0 * ((prevGain - prevLoss) / sum) : 0.0;
        }

        return begIdx;
    }

    public static int Dx(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(high, low, close);
        if (start >= n || n - start <= timeperiod)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(output, begIdx);

        double prevHigh = high[start];
        double prevLow = low[start];
        double prevClose = close[start];
        double prevTR = 0.0;
        double prevPlusDM = 0.0;
        double prevMinusDM = 0.0;

        for (int i = start + 1; i < begIdx; i++)
        {
            double h = high[i], l = low[i];
            double diffP = h - prevHigh;
            double diffM = prevLow - l;
            if (diffM > 0.0 && diffP < diffM)
                prevMinusDM += diffM;
            else if (diffP > 0.0 && diffP > diffM)
                prevPlusDM += diffP;

            prevTR += TrueRange(h, l, prevClose);
            prevHigh = h;
            prevLow = l;
            prevClose = close[i];
        }

        for (int i = begIdx; i < n; i++)
        {
            double h = high[i], l = low[i];
            double diffP = h - prevHigh;
            double diffM = prevLow - l;
            prevMinusDM -= prevMinusDM / timeperiod;
            prevPlusDM -= prevPlusDM / timeperiod;
            if (diffM > 0.0 && diffP < diffM)
                prevMinusDM += diffM;
            else if (diffP > 0.0 && diffP > diffM)
                prevPlusDM += diffP;

            prevTR = prevTR - (prevTR / timeperiod) + TrueRange(h, l, prevClose);
            prevHigh = h;
            prevLow = l;
            prevClose = close[i];

            if (!TaHelpers.IsZero(prevTR))
            {
                double minusDI = 100.0 * (prevMinusDM / prevTR);
                double plusDI = 100.0 * (prevPlusDM / prevTR);
                double sum = minusDI + plusDI;
                output[i] = !TaHelpers.IsZero(sum) ? 100.0 * (Math.Abs(minusDI - plusDI) / sum) : 0.0;
            }
            else
            {
                output[i] = 0.0;
            }
        }

        return begIdx;
    }

    public static int Imi(ReadOnlySpan<double> open, ReadOnlySpan<double> close, int timeperiod,
        Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int n = Math.Min(open.Length, close.Length);
        int start = TaHelpers.FindFirstValid(open, close);
        int lookback = timeperiod - 1;
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + lookback;
        TaHelpers.FillNaN(output, begIdx);

        double upSum = 0.0, dnSum = 0.0;
        for (int i = start; i < begIdx; i++)
        {
            double diff = close[i] - open[i];
            if (diff > 0.0) upSum += diff;
            else dnSum -= diff;
        }

        int trailing = start;
        for (int i = begIdx; i < n; i++)
        {
            double diff = close[i] - open[i];
            if (diff > 0.0) upSum += diff;
            else dnSum -= diff;

            double total = upSum + dnSum;
            output[i] = !TaHelpers.IsZero(total) ? 100.0 * (upSum / total) : 0.0;

            double old = close[trailing] - open[trailing];
            trailing++;
            if (old > 0.0) upSum -= old;
            else dnSum += old;
            if (upSum < 0.0) upSum = 0.0;
            if (dnSum < 0.0) dnSum = 0.0;
        }

        return begIdx;
    }

    public static int Macd(ReadOnlySpan<double> input, int fastPeriod, int slowPeriod, int signalPeriod,
        Span<double> outMacd, Span<double> outSignal, Span<double> outHist)
    {
        TaHelpers.ValidatePeriod(fastPeriod, 2, 100_000, "fastperiod");
        TaHelpers.ValidatePeriod(slowPeriod, 2, 100_000, "slowperiod");
        TaHelpers.ValidatePeriod(signalPeriod, 1, 100_000, "signalperiod");

        if (slowPeriod < fastPeriod)
            (fastPeriod, slowPeriod) = (slowPeriod, fastPeriod);

        return MacdCore(input, fastPeriod, TaHelpers.PerToK(fastPeriod),
            slowPeriod, TaHelpers.PerToK(slowPeriod), signalPeriod, outMacd, outSignal, outHist);
    }

    public static int MacdFix(ReadOnlySpan<double> input, int signalPeriod,
        Span<double> outMacd, Span<double> outSignal, Span<double> outHist)
    {
        TaHelpers.ValidatePeriod(signalPeriod, 1, 100_000, "signalperiod");
        return MacdCore(input, 12, 0.15, 26, 0.075, signalPeriod, outMacd, outSignal, outHist);
    }

    private static int MacdCore(ReadOnlySpan<double> input, int fastPeriod, double kFast,
        int slowPeriod, double kSlow, int signalPeriod,
        Span<double> outMacd, Span<double> outSignal, Span<double> outHist)
    {
        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        int lookbackTotal = (slowPeriod - 1) + (signalPeriod - 1);
        if (start >= n || n - start <= lookbackTotal)
        {
            outMacd.Fill(double.NaN);
            outSignal.Fill(double.NaN);
            outHist.Fill(double.NaN);
            return n;
        }

        int emaBeg = start + slowPeriod - 1;
        int begIdx = start + lookbackTotal;

        double[] slowBuf = new double[n];
        TaHelpers.EmaCore(input, start, slowPeriod, kSlow, slowBuf);

        double[] fastBuf = new double[n];
        TaHelpers.EmaCore(input, start + (slowPeriod - fastPeriod), fastPeriod, kFast, fastBuf);

        double[] macdTemp = new double[n];
        TaHelpers.FillNaN(macdTemp, emaBeg);
        for (int i = emaBeg; i < n; i++)
            macdTemp[i] = fastBuf[i] - slowBuf[i];

        if (signalPeriod == 1)
        {
            TaHelpers.FillNaN(outSignal, begIdx);
            macdTemp.AsSpan(begIdx, n - begIdx).CopyTo(outSignal[begIdx..n]);
        }
        else
        {
            TaHelpers.EmaCore(macdTemp, emaBeg, signalPeriod, TaHelpers.PerToK(signalPeriod), outSignal);
        }

        TaHelpers.FillNaN(outMacd, begIdx);
        TaHelpers.FillNaN(outHist, begIdx);
        for (int i = begIdx; i < n; i++)
        {
            outMacd[i] = macdTemp[i];
            outHist[i] = macdTemp[i] - outSignal[i];
        }

        return begIdx;
    }

    public static int MacdExt(ReadOnlySpan<double> input,
        int fastPeriod, MAType fastMaType,
        int slowPeriod, MAType slowMaType,
        int signalPeriod, MAType signalMaType,
        Span<double> outMacd, Span<double> outSignal, Span<double> outHist)
    {
        TaHelpers.ValidatePeriod(fastPeriod, 2, 100_000, "fastperiod");
        ValidateMaType(fastMaType, "fastmatype");
        TaHelpers.ValidatePeriod(slowPeriod, 2, 100_000, "slowperiod");
        ValidateMaType(slowMaType, "slowmatype");
        TaHelpers.ValidatePeriod(signalPeriod, 1, 100_000, "signalperiod");
        ValidateMaType(signalMaType, "signalmatype");

        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        if (start >= n)
        {
            outMacd.Fill(double.NaN);
            outSignal.Fill(double.NaN);
            outHist.Fill(double.NaN);
            return n;
        }

        if (slowPeriod < fastPeriod)
        {
            (fastPeriod, slowPeriod) = (slowPeriod, fastPeriod);
            (fastMaType, slowMaType) = (slowMaType, fastMaType);
        }

        double[] slowBuf = new double[n];
        int slowBeg = OverlapIndicators.MaCore(input, start, slowPeriod, slowMaType, slowBuf);
        if (slowBeg >= n)
        {
            outMacd.Fill(double.NaN);
            outSignal.Fill(double.NaN);
            outHist.Fill(double.NaN);
            return n;
        }

        double[] fastBuf = new double[n];
        int fastBeg = OverlapIndicators.MaCore(input, start, fastPeriod, fastMaType, fastBuf);
        if (fastBeg >= n)
        {
            outMacd.Fill(double.NaN);
            outSignal.Fill(double.NaN);
            outHist.Fill(double.NaN);
            return n;
        }

        int maBeg = Math.Max(slowBeg, fastBeg);
        if (fastBeg < maBeg && IsRecursiveMa(fastMaType))
            OverlapIndicators.MaCore(input, start + (maBeg - fastBeg), fastPeriod, fastMaType, fastBuf);
        if (slowBeg < maBeg && IsRecursiveMa(slowMaType))
            OverlapIndicators.MaCore(input, start + (maBeg - slowBeg), slowPeriod, slowMaType, slowBuf);

        double[] macdTemp = new double[n];
        TaHelpers.FillNaN(macdTemp, maBeg);
        for (int i = maBeg; i < n; i++)
            macdTemp[i] = fastBuf[i] - slowBuf[i];

        int begIdx = OverlapIndicators.MaCore(macdTemp, maBeg, signalPeriod, signalMaType, outSignal);
        if (begIdx >= n)
        {
            outMacd.Fill(double.NaN);
            outSignal.Fill(double.NaN);
            outHist.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(outMacd, begIdx);
        TaHelpers.FillNaN(outHist, begIdx);
        for (int i = begIdx; i < n; i++)
        {
            outMacd[i] = macdTemp[i];
            outHist[i] = macdTemp[i] - outSignal[i];
        }

        return begIdx;
    }

    public static int Mfi(ReadOnlySpan<double> high, ReadOnlySpan<double> low,
        ReadOnlySpan<double> close, ReadOnlySpan<double> volume, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int n = Math.Min(Math.Min(high.Length, low.Length), Math.Min(close.Length, volume.Length));
        int start = TaHelpers.FindFirstValid(high, low, close, volume);
        if (start >= n || n - start <= timeperiod)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(output, begIdx);

        double[] posBuf = new double[timeperiod];
        double[] negBuf = new double[timeperiod];
        double posSum = 0.0, negSum = 0.0;
        double prevTP = (high[start] + low[start] + close[start]) / 3.0;
        int mflowIdx = 0;

        for (int i = start + 1; i <= begIdx; i++)
        {
            double tp = (high[i] + low[i] + close[i]) / 3.0;
            double delta = tp - prevTP;
            prevTP = tp;
            double mf = tp * volume[i];
            if (delta < 0.0)
            {
                negBuf[mflowIdx] = mf;
                posBuf[mflowIdx] = 0.0;
                negSum += mf;
            }
            else if (delta > 0.0)
            {
                posBuf[mflowIdx] = mf;
                negBuf[mflowIdx] = 0.0;
                posSum += mf;
            }
            else
            {
                posBuf[mflowIdx] = 0.0;
                negBuf[mflowIdx] = 0.0;
            }

            mflowIdx++;
            if (mflowIdx == timeperiod) mflowIdx = 0;
        }

        double total = posSum + negSum;
        output[begIdx] = !TaHelpers.IsZero(total) ? 100.0 * (posSum / total) : 0.0;

        for (int i = begIdx + 1; i < n; i++)
        {
            posSum -= posBuf[mflowIdx];
            negSum -= negBuf[mflowIdx];
            if (posSum < 0.0) posSum = 0.0;
            if (negSum < 0.0) negSum = 0.0;

            double tp = (high[i] + low[i] + close[i]) / 3.0;
            double delta = tp - prevTP;
            prevTP = tp;
            double mf = tp * volume[i];
            if (delta < 0.0)
            {
                negBuf[mflowIdx] = mf;
                posBuf[mflowIdx] = 0.0;
                negSum += mf;
            }
            else if (delta > 0.0)
            {
                posBuf[mflowIdx] = mf;
                negBuf[mflowIdx] = 0.0;
                posSum += mf;
            }
            else
            {
                posBuf[mflowIdx] = 0.0;
                negBuf[mflowIdx] = 0.0;
            }

            mflowIdx++;
            if (mflowIdx == timeperiod) mflowIdx = 0;

            total = posSum + negSum;
            output[i] = !TaHelpers.IsZero(total) ? 100.0 * (posSum / total) : 0.0;
        }

        return begIdx;
    }

    public static int MinusDi(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int timeperiod, Span<double> output) =>
        DirectionalIndicatorCore(high, low, close, timeperiod, isPlus: false, output);

    public static int PlusDi(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int timeperiod, Span<double> output) =>
        DirectionalIndicatorCore(high, low, close, timeperiod, isPlus: true, output);

    private static int DirectionalIndicatorCore(ReadOnlySpan<double> high, ReadOnlySpan<double> low,
        ReadOnlySpan<double> close, int timeperiod, bool isPlus, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 1);
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(high, low, close);
        int lookback = timeperiod > 1 ? timeperiod : 1;
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + lookback;
        TaHelpers.FillNaN(output, begIdx);

        double prevHigh = high[start];
        double prevLow = low[start];
        double prevClose = close[start];

        if (timeperiod == 1)
        {
            for (int i = begIdx; i < n; i++)
            {
                double h = high[i], l = low[i];
                double diffP = h - prevHigh;
                double diffM = prevLow - l;
                double dm = isPlus
                    ? (diffP > 0.0 && diffP > diffM ? diffP : 0.0)
                    : (diffM > 0.0 && diffM > diffP ? diffM : 0.0);
                if (dm > 0.0)
                {
                    double tr = TrueRange(h, l, prevClose);
                    output[i] = !TaHelpers.IsZero(tr) ? dm / tr : 0.0;
                }
                else
                {
                    output[i] = 0.0;
                }
                prevHigh = h;
                prevLow = l;
                prevClose = close[i];
            }
            return begIdx;
        }

        double prevTR = 0.0, prevDM = 0.0;
        for (int i = start + 1; i < begIdx; i++)
        {
            double h = high[i], l = low[i];
            double diffP = h - prevHigh;
            double diffM = prevLow - l;
            if (isPlus)
            {
                if (diffP > 0.0 && diffP > diffM) prevDM += diffP;
            }
            else
            {
                if (diffM > 0.0 && diffM > diffP) prevDM += diffM;
            }

            prevTR += TrueRange(h, l, prevClose);
            prevHigh = h;
            prevLow = l;
            prevClose = close[i];
        }

        for (int i = begIdx; i < n; i++)
        {
            double h = high[i], l = low[i];
            double diffP = h - prevHigh;
            double diffM = prevLow - l;
            prevDM -= prevDM / timeperiod;
            if (isPlus)
            {
                if (diffP > 0.0 && diffP > diffM) prevDM += diffP;
            }
            else
            {
                if (diffM > 0.0 && diffM > diffP) prevDM += diffM;
            }

            prevTR = prevTR - (prevTR / timeperiod) + TrueRange(h, l, prevClose);
            prevHigh = h;
            prevLow = l;
            prevClose = close[i];

            output[i] = !TaHelpers.IsZero(prevTR) ? 100.0 * (prevDM / prevTR) : 0.0;
        }

        return begIdx;
    }

    public static int MinusDm(ReadOnlySpan<double> high, ReadOnlySpan<double> low, int timeperiod,
        Span<double> output) =>
        DirectionalMovementCore(high, low, timeperiod, isPlus: false, output);

    public static int PlusDm(ReadOnlySpan<double> high, ReadOnlySpan<double> low, int timeperiod,
        Span<double> output) =>
        DirectionalMovementCore(high, low, timeperiod, isPlus: true, output);

    private static int DirectionalMovementCore(ReadOnlySpan<double> high, ReadOnlySpan<double> low,
        int timeperiod, bool isPlus, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 1);
        int n = Math.Min(high.Length, low.Length);
        int start = TaHelpers.FindFirstValid(high, low);
        int lookback = timeperiod > 1 ? timeperiod - 1 : 1;
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + lookback;
        TaHelpers.FillNaN(output, begIdx);

        double prevHigh = high[start];
        double prevLow = low[start];

        if (timeperiod == 1)
        {
            for (int i = begIdx; i < n; i++)
            {
                double h = high[i], l = low[i];
                double diffP = h - prevHigh;
                double diffM = prevLow - l;
                output[i] = isPlus
                    ? (diffP > 0.0 && diffP > diffM ? diffP : 0.0)
                    : (diffM > 0.0 && diffM > diffP ? diffM : 0.0);
                prevHigh = h;
                prevLow = l;
            }
            return begIdx;
        }

        double prevDM = 0.0;
        for (int i = start + 1; i <= begIdx; i++)
        {
            double h = high[i], l = low[i];
            double diffP = h - prevHigh;
            double diffM = prevLow - l;
            if (isPlus)
            {
                if (diffP > 0.0 && diffP > diffM) prevDM += diffP;
            }
            else
            {
                if (diffM > 0.0 && diffM > diffP) prevDM += diffM;
            }
            prevHigh = h;
            prevLow = l;
        }

        output[begIdx] = prevDM;

        for (int i = begIdx + 1; i < n; i++)
        {
            double h = high[i], l = low[i];
            double diffP = h - prevHigh;
            double diffM = prevLow - l;
            prevDM -= prevDM / timeperiod;
            if (isPlus)
            {
                if (diffP > 0.0 && diffP > diffM) prevDM += diffP;
            }
            else
            {
                if (diffM > 0.0 && diffM > diffP) prevDM += diffM;
            }
            prevHigh = h;
            prevLow = l;
            output[i] = prevDM;
        }

        return begIdx;
    }

    public static int Mom(ReadOnlySpan<double> input, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 1);
        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        if (start >= n || n - start <= timeperiod)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(output, begIdx);
        for (int i = begIdx; i < n; i++)
            output[i] = input[i] - input[i - timeperiod];

        return begIdx;
    }

    public static int Roc(ReadOnlySpan<double> input, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 1);
        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        if (start >= n || n - start <= timeperiod)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(output, begIdx);
        for (int i = begIdx; i < n; i++)
        {
            double prev = input[i - timeperiod];
            output[i] = prev != 0.0 ? ((input[i] / prev) - 1.0) * 100.0 : 0.0;
        }

        return begIdx;
    }

    public static int RocP(ReadOnlySpan<double> input, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 1);
        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        if (start >= n || n - start <= timeperiod)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(output, begIdx);
        for (int i = begIdx; i < n; i++)
        {
            double prev = input[i - timeperiod];
            output[i] = prev != 0.0 ? (input[i] - prev) / prev : 0.0;
        }

        return begIdx;
    }

    public static int RocR(ReadOnlySpan<double> input, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 1);
        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        if (start >= n || n - start <= timeperiod)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(output, begIdx);
        for (int i = begIdx; i < n; i++)
        {
            double prev = input[i - timeperiod];
            output[i] = prev != 0.0 ? input[i] / prev : 0.0;
        }

        return begIdx;
    }

    public static int RocR100(ReadOnlySpan<double> input, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 1);
        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        if (start >= n || n - start <= timeperiod)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + timeperiod;
        TaHelpers.FillNaN(output, begIdx);
        for (int i = begIdx; i < n; i++)
        {
            double prev = input[i - timeperiod];
            output[i] = prev != 0.0 ? (input[i] / prev) * 100.0 : 0.0;
        }

        return begIdx;
    }

    public static int Rsi(ReadOnlySpan<double> input, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int start = TaHelpers.FindFirstValid(input);
        return RsiCore(input, start, timeperiod, output);
    }

    private static int RsiCore(ReadOnlySpan<double> input, int start, int period, Span<double> output)
    {
        int n = input.Length;
        if (start >= n || n - start <= period)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + period;
        TaHelpers.FillNaN(output, begIdx);

        double prevGain = 0.0, prevLoss = 0.0;
        double prevValue = input[start];
        for (int i = start + 1; i <= begIdx; i++)
        {
            double curr = input[i];
            double delta = curr - prevValue;
            prevValue = curr;
            if (delta < 0.0) prevLoss -= delta;
            else prevGain += delta;
        }

        prevLoss /= period;
        prevGain /= period;

        double sum = prevGain + prevLoss;
        output[begIdx] = !TaHelpers.IsZero(sum) ? 100.0 * (prevGain / sum) : 0.0;

        for (int i = begIdx + 1; i < n; i++)
        {
            double curr = input[i];
            double delta = curr - prevValue;
            prevValue = curr;
            prevLoss *= period - 1;
            prevGain *= period - 1;
            if (delta < 0.0) prevLoss -= delta;
            else prevGain += delta;
            prevLoss /= period;
            prevGain /= period;

            sum = prevGain + prevLoss;
            output[i] = !TaHelpers.IsZero(sum) ? 100.0 * (prevGain / sum) : 0.0;
        }

        return begIdx;
    }

    private static int FastKCore(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int start, int fastKPeriod, Span<double> output)
    {
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int lookback = fastKPeriod - 1;
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + lookback;
        TaHelpers.FillNaN(output, begIdx);

        int lowestIdx = -1, highestIdx = -1;
        double lowest = 0.0, highest = 0.0;

        for (int today = begIdx; today < n; today++)
        {
            int trailing = today - lookback;

            if (lowestIdx < trailing)
            {
                lowestIdx = trailing;
                lowest = low[trailing];
                for (int j = trailing + 1; j <= today; j++)
                {
                    double v = low[j];
                    if (v <= lowest)
                    {
                        lowestIdx = j;
                        lowest = v;
                    }
                }
            }
            else
            {
                double v = low[today];
                if (v <= lowest)
                {
                    lowestIdx = today;
                    lowest = v;
                }
            }

            if (highestIdx < trailing)
            {
                highestIdx = trailing;
                highest = high[trailing];
                for (int j = trailing + 1; j <= today; j++)
                {
                    double v = high[j];
                    if (v >= highest)
                    {
                        highestIdx = j;
                        highest = v;
                    }
                }
            }
            else
            {
                double v = high[today];
                if (v >= highest)
                {
                    highestIdx = today;
                    highest = v;
                }
            }

            double diff = (highest - lowest) / 100.0;
            output[today] = diff != 0.0 ? (close[today] - lowest) / diff : 0.0;
        }

        return begIdx;
    }

    public static int Stoch(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int fastKPeriod, int slowKPeriod, MAType slowKMaType, int slowDPeriod, MAType slowDMaType,
        Span<double> outSlowK, Span<double> outSlowD)
    {
        TaHelpers.ValidatePeriod(fastKPeriod, 1, 100_000, "fastk_period");
        TaHelpers.ValidatePeriod(slowKPeriod, 1, 100_000, "slowk_period");
        ValidateMaType(slowKMaType, "slowk_matype");
        TaHelpers.ValidatePeriod(slowDPeriod, 1, 100_000, "slowd_period");
        ValidateMaType(slowDMaType, "slowd_matype");

        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(high, low, close);
        if (start >= n || n - start <= fastKPeriod - 1)
        {
            outSlowK.Fill(double.NaN);
            outSlowD.Fill(double.NaN);
            return n;
        }

        double[] fastK = new double[n];
        int kBeg = FastKCore(high, low, close, start, fastKPeriod, fastK);
        if (kBeg >= n)
        {
            outSlowK.Fill(double.NaN);
            outSlowD.Fill(double.NaN);
            return n;
        }

        double[] slowK = new double[n];
        int slowKBeg = OverlapIndicators.MaCore(fastK, kBeg, slowKPeriod, slowKMaType, slowK);
        if (slowKBeg >= n)
        {
            outSlowK.Fill(double.NaN);
            outSlowD.Fill(double.NaN);
            return n;
        }

        int begIdx = OverlapIndicators.MaCore(slowK, slowKBeg, slowDPeriod, slowDMaType, outSlowD);
        if (begIdx >= n)
        {
            outSlowK.Fill(double.NaN);
            outSlowD.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(outSlowK, begIdx);
        slowK.AsSpan(begIdx, n - begIdx).CopyTo(outSlowK[begIdx..n]);
        return begIdx;
    }

    public static int StochF(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int fastKPeriod, int fastDPeriod, MAType fastDMaType,
        Span<double> outFastK, Span<double> outFastD)
    {
        TaHelpers.ValidatePeriod(fastKPeriod, 1, 100_000, "fastk_period");
        TaHelpers.ValidatePeriod(fastDPeriod, 1, 100_000, "fastd_period");
        ValidateMaType(fastDMaType, "fastd_matype");

        int start = TaHelpers.FindFirstValid(high, low, close);
        return StochFCore(high, low, close, start, fastKPeriod, fastDPeriod, fastDMaType, outFastK, outFastD);
    }

    private static int StochFCore(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int start, int fastKPeriod, int fastDPeriod, MAType fastDMaType,
        Span<double> outFastK, Span<double> outFastD)
    {
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        if (start >= n || n - start <= fastKPeriod - 1)
        {
            outFastK.Fill(double.NaN);
            outFastD.Fill(double.NaN);
            return n;
        }

        double[] fastK = new double[n];
        int kBeg = FastKCore(high, low, close, start, fastKPeriod, fastK);
        if (kBeg >= n)
        {
            outFastK.Fill(double.NaN);
            outFastD.Fill(double.NaN);
            return n;
        }

        int begIdx = OverlapIndicators.MaCore(fastK, kBeg, fastDPeriod, fastDMaType, outFastD);
        if (begIdx >= n)
        {
            outFastK.Fill(double.NaN);
            outFastD.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(outFastK, begIdx);
        fastK.AsSpan(begIdx, n - begIdx).CopyTo(outFastK[begIdx..n]);
        return begIdx;
    }

    public static int StochRsi(ReadOnlySpan<double> input, int timeperiod,
        int fastKPeriod, int fastDPeriod, MAType fastDMaType,
        Span<double> outFastK, Span<double> outFastD)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2, 100_000, "timeperiod");
        TaHelpers.ValidatePeriod(fastKPeriod, 1, 100_000, "fastk_period");
        TaHelpers.ValidatePeriod(fastDPeriod, 1, 100_000, "fastd_period");
        ValidateMaType(fastDMaType, "fastd_matype");

        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        if (start >= n || n - start <= timeperiod)
        {
            outFastK.Fill(double.NaN);
            outFastD.Fill(double.NaN);
            return n;
        }

        double[] rsi = new double[n];
        int rsiBeg = RsiCore(input, start, timeperiod, rsi);
        if (rsiBeg >= n)
        {
            outFastK.Fill(double.NaN);
            outFastD.Fill(double.NaN);
            return n;
        }

        return StochFCore(rsi, rsi, rsi, rsiBeg, fastKPeriod, fastDPeriod, fastDMaType, outFastK, outFastD);
    }

    public static int Trix(ReadOnlySpan<double> input, int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 1);
        int n = input.Length;
        int start = TaHelpers.FindFirstValid(input);
        int lookback = 3 * (timeperiod - 1) + 1;
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + lookback;
        if (timeperiod == 1)
        {
            TaHelpers.FillNaN(output, begIdx);
            for (int i = begIdx; i < n; i++)
            {
                double prev = input[i - 1];
                output[i] = prev != 0.0 ? ((input[i] / prev) - 1.0) * 100.0 : 0.0;
            }
            return begIdx;
        }

        double k = TaHelpers.PerToK(timeperiod);
        double[] bufA = new double[n];
        double[] bufB = new double[n];
        int beg1 = TaHelpers.EmaCore(input, start, timeperiod, k, bufA);
        int beg2 = TaHelpers.EmaCore(bufA, beg1, timeperiod, k, bufB);
        int beg3 = TaHelpers.EmaCore(bufB, beg2, timeperiod, k, bufA);

        int rocBeg = beg3 + 1;
        TaHelpers.FillNaN(output, rocBeg);
        for (int i = rocBeg; i < n; i++)
        {
            double prev = bufA[i - 1];
            output[i] = prev != 0.0 ? ((bufA[i] / prev) - 1.0) * 100.0 : 0.0;
        }

        return rocBeg;
    }

    public static int UltOsc(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int timeperiod1, int timeperiod2, int timeperiod3, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod1, 1, 100_000, "timeperiod1");
        TaHelpers.ValidatePeriod(timeperiod2, 1, 100_000, "timeperiod2");
        TaHelpers.ValidatePeriod(timeperiod3, 1, 100_000, "timeperiod3");

        int p1 = timeperiod1, p2 = timeperiod2, p3 = timeperiod3;
        if (p1 > p2) (p1, p2) = (p2, p1);
        if (p2 > p3) (p2, p3) = (p3, p2);
        if (p1 > p2) (p1, p2) = (p2, p1);

        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(high, low, close);
        if (start >= n || n - start <= p3)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + p3;
        TaHelpers.FillNaN(output, begIdx);

        double[] bp = new double[n];
        double[] tr = new double[n];
        for (int i = start + 1; i < n; i++)
        {
            double h = high[i], l = low[i], prevC = close[i - 1];
            double trueLow = l < prevC ? l : prevC;
            bp[i] = close[i] - trueLow;
            tr[i] = TrueRange(h, l, prevC);
        }

        double a1 = 0.0, b1 = 0.0;
        for (int i = begIdx - p1 + 1; i <= begIdx; i++)
        {
            a1 += bp[i];
            b1 += tr[i];
        }

        double a2 = 0.0, b2 = 0.0;
        for (int i = begIdx - p2 + 1; i <= begIdx; i++)
        {
            a2 += bp[i];
            b2 += tr[i];
        }

        double a3 = 0.0, b3 = 0.0;
        for (int i = begIdx - p3 + 1; i <= begIdx; i++)
        {
            a3 += bp[i];
            b3 += tr[i];
        }

        for (int i = begIdx; i < n; i++)
        {
            if (i > begIdx)
            {
                a1 += bp[i] - bp[i - p1];
                b1 += tr[i] - tr[i - p1];
                a2 += bp[i] - bp[i - p2];
                b2 += tr[i] - tr[i - p2];
                a3 += bp[i] - bp[i - p3];
                b3 += tr[i] - tr[i - p3];
            }

            double val = 0.0;
            if (!TaHelpers.IsZero(b1)) val += 4.0 * (a1 / b1);
            if (!TaHelpers.IsZero(b2)) val += 2.0 * (a2 / b2);
            if (!TaHelpers.IsZero(b3)) val += a3 / b3;
            output[i] = 100.0 * (val / 7.0);
        }

        return begIdx;
    }

    public static int WillR(ReadOnlySpan<double> high, ReadOnlySpan<double> low, ReadOnlySpan<double> close,
        int timeperiod, Span<double> output)
    {
        TaHelpers.ValidatePeriod(timeperiod, 2);
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        int start = TaHelpers.FindFirstValid(high, low, close);
        int lookback = timeperiod - 1;
        if (start >= n || n - start <= lookback)
        {
            output.Fill(double.NaN);
            return n;
        }

        int begIdx = start + lookback;
        TaHelpers.FillNaN(output, begIdx);

        int lowestIdx = -1, highestIdx = -1;
        double lowest = 0.0, highest = 0.0;

        for (int today = begIdx; today < n; today++)
        {
            int trailing = today - lookback;

            if (lowestIdx < trailing)
            {
                lowestIdx = trailing;
                lowest = low[trailing];
                for (int j = trailing + 1; j <= today; j++)
                {
                    double v = low[j];
                    if (v <= lowest)
                    {
                        lowestIdx = j;
                        lowest = v;
                    }
                }
            }
            else
            {
                double v = low[today];
                if (v <= lowest)
                {
                    lowestIdx = today;
                    lowest = v;
                }
            }

            if (highestIdx < trailing)
            {
                highestIdx = trailing;
                highest = high[trailing];
                for (int j = trailing + 1; j <= today; j++)
                {
                    double v = high[j];
                    if (v >= highest)
                    {
                        highestIdx = j;
                        highest = v;
                    }
                }
            }
            else
            {
                double v = high[today];
                if (v >= highest)
                {
                    highestIdx = today;
                    highest = v;
                }
            }

            double diff = (highest - lowest) / -100.0;
            output[today] = diff != 0.0 ? (highest - close[today]) / diff : 0.0;
        }

        return begIdx;
    }
}
