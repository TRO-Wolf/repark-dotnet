using RePark.Ta;
using Xunit;

namespace RePark.Ta.Tests;

public sealed class TaAuditParityTests
{
    private static (double[] O, double[] H, double[] L, double[] C, double[] V) SyntheticOhlcv(int n = 260)
    {
        var o = new double[n];
        var h = new double[n];
        var l = new double[n];
        var c = new double[n];
        var v = new double[n];
        double price = 100.0;
        for (int i = 0; i < n; i++)
        {
            double wave = Math.Sin(i * 0.17) * 2.5 + Math.Cos(i * 0.05) * 1.2 + 0.08;
            o[i] = price;
            c[i] = Math.Max(1.0, price + wave);
            h[i] = Math.Max(o[i], c[i]) + 0.8 + (i % 5) * 0.25;
            l[i] = Math.Max(0.5, Math.Min(o[i], c[i]) - 0.7 - (i % 4) * 0.2);
            v[i] = 1000.0 + (i % 13) * 250.0 + Math.Abs(wave) * 120.0;
            price = c[i];
        }
        return (o, h, l, c, v);
    }

    private static double[][] BuildInputs(TaFunctionDef def, double[] o, double[] h, double[] l, double[] c, double[] v)
    {
        var arr = new double[def.InputNames.Length][];
        for (int i = 0; i < def.InputNames.Length; i++)
        {
            arr[i] = def.InputNames[i] switch
            {
                "open" => o,
                "high" => h,
                "low" => l,
                "close" => c,
                "volume" => v,
                "periods" => Enumerable.Range(0, c.Length).Select(k => 5.0 + (k % 6)).ToArray(),
                "real1" => h,
                _ => def.Name is "ACOS" or "ASIN"
                    ? Enumerable.Range(0, c.Length).Select(k => Math.Sin(k * 0.1) * 0.8).ToArray()
                    : c
            };
        }
        return arr;
    }

    // Independent textbook reference for TA-Lib's 63-bar Hilbert transforms using the exact 3+34=37 WMA warmup.
    private static (double[] Trendline, double[] DcPhase, double[] Sine, double[] LeadSine, int[] TrendMode)
        ReferenceHilbert63(double[] input)
    {
        int n = input.Length;
        var trendlineOut = new double[n];
        var dcPhaseOut = new double[n];
        var sineOut = new double[n];
        var leadSineOut = new double[n];
        var trendModeOut = new int[n];
        Array.Fill(trendlineOut, double.NaN);
        Array.Fill(dcPhaseOut, double.NaN);
        Array.Fill(sineOut, double.NaN);
        Array.Fill(leadSineOut, double.NaN);

        int trailingWmaIdx = 0;
        int today = 0;
        double periodWmaSub = input[today];
        double periodWmaSum = input[today++];
        periodWmaSub += input[today];
        periodWmaSum += input[today++] * 2.0;
        periodWmaSub += input[today];
        periodWmaSum += input[today++] * 3.0;
        double trailingWmaValue = 0.0;

        for (int k = 0; k < 34; k++)
        {
            double p = input[today++];
            periodWmaSub += p - trailingWmaValue;
            periodWmaSum += p * 4.0;
            trailingWmaValue = input[trailingWmaIdx++];
            periodWmaSum -= periodWmaSub;
        }

        double[] detOdd = new double[3], detEven = new double[3];
        double[] q1Odd = new double[3], q1Even = new double[3];
        double[] jIOdd = new double[3], jIEven = new double[3];
        double[] jQOdd = new double[3], jQEven = new double[3];
        double pDetO = 0, pDetE = 0, pDetIO = 0, pDetIE = 0;
        double pQ1O = 0, pQ1E = 0, pQ1IO = 0, pQ1IE = 0;
        double pJIO = 0, pJIE = 0, pJIIO = 0, pJIIE = 0;
        double pJQO = 0, pJQE = 0, pJQIO = 0, pJQIE = 0;
        int hIdx = 0;
        double period = 0, smoothPeriod = 0, prevI2 = 0, prevQ2 = 0, re = 0, im = 0;
        double i1Odd2 = 0, i1Odd3 = 0, i1Even2 = 0, i1Even3 = 0;
        double[] smoothPrice = new double[50];
        int spIdx = 0;
        double dcPhase = 0, prevSine = 0, prevLeadSine = 0;
        double it1 = 0, it2 = 0, it3 = 0;
        int daysInTrend = 0;

        static double Step(double[] ring, int idx, ref double prev, ref double prevIn, double x, double adj)
        {
            double t = 0.0962 * x;
            double r = -ring[idx] + t - prev;
            ring[idx] = t;
            prev = 0.5769 * prevIn;
            r += prev;
            prevIn = x;
            return r * adj;
        }

        for (; today < n; today++)
        {
            double adj = 0.075 * period + 0.54;
            double tv = input[today];
            periodWmaSub += tv - trailingWmaValue;
            periodWmaSum += tv * 4.0;
            trailingWmaValue = input[trailingWmaIdx++];
            double sv = periodWmaSum * 0.1;
            periodWmaSum -= periodWmaSub;
            smoothPrice[spIdx] = sv;

            double i2, q2;
            if ((today & 1) == 0)
            {
                double d = Step(detEven, hIdx, ref pDetE, ref pDetIE, sv, adj);
                double q = Step(q1Even, hIdx, ref pQ1E, ref pQ1IE, d, adj);
                double ji = Step(jIEven, hIdx, ref pJIE, ref pJIIE, i1Even3, adj);
                double jq = Step(jQEven, hIdx, ref pJQE, ref pJQIE, q, adj);
                if (++hIdx == 3) hIdx = 0;
                q2 = 0.2 * (q + ji) + 0.8 * prevQ2;
                i2 = 0.2 * (i1Even3 - jq) + 0.8 * prevI2;
                i1Odd3 = i1Odd2;
                i1Odd2 = d;
            }
            else
            {
                double d = Step(detOdd, hIdx, ref pDetO, ref pDetIO, sv, adj);
                double q = Step(q1Odd, hIdx, ref pQ1O, ref pQ1IO, d, adj);
                double ji = Step(jIOdd, hIdx, ref pJIO, ref pJIIO, i1Odd3, adj);
                double jq = Step(jQOdd, hIdx, ref pJQO, ref pJQIO, q, adj);
                q2 = 0.2 * (q + ji) + 0.8 * prevQ2;
                i2 = 0.2 * (i1Odd3 - jq) + 0.8 * prevI2;
                i1Even3 = i1Even2;
                i1Even2 = d;
            }

            re = 0.2 * (i2 * prevI2 + q2 * prevQ2) + 0.8 * re;
            im = 0.2 * (i2 * prevQ2 - q2 * prevI2) + 0.8 * im;
            prevQ2 = q2;
            prevI2 = i2;

            double prevP = period;
            if (im != 0.0 && re != 0.0)
                period = 360.0 / (Math.Atan(im / re) * TaHelpers.Rad2Deg);
            if (period > 1.5 * prevP) period = 1.5 * prevP;
            if (period < 0.67 * prevP) period = 0.67 * prevP;
            period = Math.Clamp(period, 6.0, 50.0);
            period = 0.2 * period + 0.8 * prevP;
            smoothPeriod = 0.33 * period + 0.67 * smoothPeriod;

            double prevDcPhase = dcPhase;
            int dcPeriodInt = Math.Min((int)(smoothPeriod + 0.5), 50);
            double realPart = 0.0, imagPart = 0.0;
            int idx = spIdx;
            for (int i = 0; i < dcPeriodInt; i++)
            {
                double angle = i * (2.0 * Math.PI) / dcPeriodInt;
                realPart += Math.Sin(angle) * smoothPrice[idx];
                imagPart += Math.Cos(angle) * smoothPrice[idx];
                idx = idx == 0 ? 49 : idx - 1;
            }
            if (Math.Abs(imagPart) > 0.0)
                dcPhase = Math.Atan(realPart / imagPart) * TaHelpers.Rad2Deg;
            else if (Math.Abs(imagPart) <= 0.01)
                dcPhase += realPart < 0.0 ? -90.0 : (realPart > 0.0 ? 90.0 : 0.0);
            dcPhase += 90.0;
            if (smoothPeriod > 0.0) dcPhase += 360.0 / smoothPeriod;
            if (imagPart < 0.0) dcPhase += 180.0;
            if (dcPhase > 315.0) dcPhase -= 360.0;

            double sine = Math.Sin(dcPhase * TaHelpers.Deg2Rad);
            double leadSine = Math.Sin((dcPhase + 45.0) * TaHelpers.Deg2Rad);
            double tSum = 0.0;
            int tBars = Math.Min(dcPeriodInt, today + 1);
            for (int j = 0; j < tBars; j++) tSum += input[today - j];
            double iTrend = tBars > 0 ? tSum / tBars : 0.0;
            double tl = (4.0 * iTrend + 3.0 * it1 + 2.0 * it2 + it3) / 10.0;
            it3 = it2; it2 = it1; it1 = iTrend;

            int trend = 1;
            if ((sine > leadSine && prevSine <= prevLeadSine) || (sine < leadSine && prevSine >= prevLeadSine))
            {
                daysInTrend = 0;
                trend = 0;
            }
            daysInTrend++;
            if (daysInTrend < 0.5 * smoothPeriod) trend = 0;
            double pdiff = dcPhase - prevDcPhase;
            if (smoothPeriod != 0.0 && pdiff > 0.67 * 360.0 / smoothPeriod && pdiff < 1.5 * 360.0 / smoothPeriod)
                trend = 0;
            if (tl != 0.0 && Math.Abs((smoothPrice[spIdx] - tl) / tl) >= 0.015)
                trend = 1;
            prevSine = sine;
            prevLeadSine = leadSine;

            if (today >= 63)
            {
                trendlineOut[today] = tl;
                dcPhaseOut[today] = dcPhase;
                sineOut[today] = sine;
                leadSineOut[today] = leadSine;
                trendModeOut[today] = trend;
            }
            if (++spIdx == 50) spIdx = 0;
        }

        return (trendlineOut, dcPhaseOut, sineOut, leadSineOut, trendModeOut);
    }

    [Fact]
    public void Hilbert63BarIndicatorsMatchExact34BarWmaWarmupParity()
    {
        double[] series = Enumerable.Range(0, 180)
            .Select(i => 100.0 + 0.15 * i + 6.0 * Math.Sin(2.0 * Math.PI * i / 20.0) + 1.5 * Math.Cos(i * 0.31))
            .ToArray();

        var (refTl, refPhase, refSine, refLead, refMode) = ReferenceHilbert63(series);

        var tl = new double[series.Length];
        var phase = new double[series.Length];
        var sine = new double[series.Length];
        var lead = new double[series.Length];
        var mode = new int[series.Length];

        Assert.Equal(63, TaRegistry.Get("HT_TRENDLINE").Compute([series], [], [tl], []));
        Assert.Equal(63, TaRegistry.Get("HT_DCPHASE").Compute([series], [], [phase], []));
        Assert.Equal(63, TaRegistry.Get("HT_SINE").Compute([series], [], [sine, lead], []));
        Assert.Equal(63, TaRegistry.Get("HT_TRENDMODE").Compute([series], [], [], [mode]));

        for (int i = 63; i < series.Length; i++)
        {
            Assert.Equal(refTl[i], tl[i], 1e-10);
            Assert.Equal(refPhase[i], phase[i], 1e-10);
            Assert.Equal(refSine[i], sine[i], 1e-10);
            Assert.Equal(refLead[i], lead[i], 1e-10);
            Assert.Equal(refMode[i], mode[i]);
        }

        // Invariance property of the 3+34=37 WMA warmup: bar 10 has already left the 4-bar WMA
        // before the Hilbert loop starts at bar 37 (whereas a buggy 9-bar warmup starts Hilbert at bar 12).
        var perturbed = (double[])series.Clone();
        perturbed[10] += 50.0;
        var tlP = new double[series.Length];
        var phaseP = new double[series.Length];
        var sineP = new double[series.Length];
        var leadP = new double[series.Length];
        var modeP = new int[series.Length];

        TaRegistry.Get("HT_TRENDLINE").Compute([perturbed], [], [tlP], []);
        TaRegistry.Get("HT_DCPHASE").Compute([perturbed], [], [phaseP], []);
        TaRegistry.Get("HT_SINE").Compute([perturbed], [], [sineP, leadP], []);
        TaRegistry.Get("HT_TRENDMODE").Compute([perturbed], [], [], [modeP]);

        for (int i = 63; i < series.Length; i++)
        {
            Assert.Equal(tl[i], tlP[i], 1e-9);
            Assert.Equal(phase[i], phaseP[i], 1e-9);
            Assert.Equal(sine[i], sineP[i], 1e-9);
            Assert.Equal(lead[i], leadP[i], 1e-9);
            Assert.Equal(mode[i], modeP[i]);
        }
    }

    [Fact]
    public void IndependentReferenceFormulasHoldAcrossIndicatorGroups()
    {
        var (o, h, l, c, v) = SyntheticOhlcv(120);
        int n = c.Length;

        // VAR & STDDEV against direct definition ddof=0
        double[] varOut = new double[n], sdOut = new double[n];
        Assert.Equal(4, TaRegistry.Get("VAR").Compute([c], [5, 1.0], [varOut], []));
        Assert.Equal(4, TaRegistry.Get("STDDEV").Compute([c], [5, 2.5], [sdOut], []));
        for (int i = 4; i < n; i++)
        {
            double mean = c[(i - 4)..(i + 1)].Average();
            double expectedVar = c[(i - 4)..(i + 1)].Select(x => (x - mean) * (x - mean)).Average();
            Assert.Equal(expectedVar, varOut[i], 9);
            Assert.Equal(Math.Sqrt(expectedVar) * 2.5, sdOut[i], 9);
        }

        // CORREL against direct Pearson correlation
        double[] corOut = new double[n];
        Assert.Equal(9, TaRegistry.Get("CORREL").Compute([h, l], [10], [corOut], []));
        for (int i = 9; i < n; i++)
        {
            double mx = h[(i - 9)..(i + 1)].Average();
            double my = l[(i - 9)..(i + 1)].Average();
            double num = 0, dx2 = 0, dy2 = 0;
            for (int k = i - 9; k <= i; k++)
            {
                double dx = h[k] - mx, dy = l[k] - my;
                num += dx * dy; dx2 += dx * dx; dy2 += dy * dy;
            }
            Assert.Equal(num / Math.Sqrt(dx2 * dy2), corOut[i], 9);
        }

        // TRIMA (odd & even periods) against explicit triangular weights
        double[] trimaOdd = new double[n], trimaEven = new double[n];
        Assert.Equal(4, TaRegistry.Get("TRIMA").Compute([c], [5], [trimaOdd], []));
        Assert.Equal(5, TaRegistry.Get("TRIMA").Compute([c], [6], [trimaEven], []));
        for (int i = 5; i < n; i++)
        {
            double expOdd = (1 * c[i - 4] + 2 * c[i - 3] + 3 * c[i - 2] + 2 * c[i - 1] + 1 * c[i]) / 9.0;
            double expEven = (1 * c[i - 5] + 2 * c[i - 4] + 3 * c[i - 3] + 3 * c[i - 2] + 2 * c[i - 1] + 1 * c[i]) / 12.0;
            Assert.Equal(expOdd, trimaOdd[i], 10);
            Assert.Equal(expEven, trimaEven[i], 10);
        }

        // MIDPOINT & MIDPRICE against direct min/max
        double[] midp = new double[n], midpr = new double[n];
        Assert.Equal(6, TaRegistry.Get("MIDPOINT").Compute([c], [7], [midp], []));
        Assert.Equal(6, TaRegistry.Get("MIDPRICE").Compute([h, l], [7], [midpr], []));
        for (int i = 6; i < n; i++)
        {
            var cw = c[(i - 6)..(i + 1)];
            Assert.Equal((cw.Max() + cw.Min()) * 0.5, midp[i], 12);
            Assert.Equal((h[(i - 6)..(i + 1)].Max() + l[(i - 6)..(i + 1)].Min()) * 0.5, midpr[i], 12);
        }

        // WILLR & STOCHF against direct formula
        double[] willr = new double[n], fk = new double[n], fd = new double[n];
        Assert.Equal(6, TaRegistry.Get("WILLR").Compute([h, l, c], [7], [willr], []));
        Assert.Equal(8, TaRegistry.Get("STOCHF").Compute([h, l, c], [7, 3, 0], [fk, fd], []));
        for (int i = 8; i < n; i++)
        {
            double hh = h[(i - 6)..(i + 1)].Max();
            double ll = l[(i - 6)..(i + 1)].Min();
            Assert.Equal(-100.0 * (hh - c[i]) / (hh - ll), willr[i], 10);
            Assert.Equal(100.0 * (c[i] - ll) / (hh - ll), fk[i], 10);
        }

        // BOP epsilon threshold (L3): sub-epsilon range -> 0.0
        double[] bopOut = new double[3];
        double[] bo = [10.0, 10.0, 10.0];
        double[] bh = [10.0 + 1e-15, 12.0, 10.0];
        double[] bl = [10.0, 8.0, 10.0];
        double[] bc = [10.0 + 1e-15, 11.0, 10.0];
        Assert.Equal(0, TaRegistry.Get("BOP").Compute([bo, bh, bl, bc], [], [bopOut], []));
        Assert.Equal(0.0, bopOut[0], 12);
        Assert.Equal(0.25, bopOut[1], 12);
        Assert.Equal(0.0, bopOut[2], 12);

        // OBV & AD against direct accumulation
        double[] obv = new double[n], ad = new double[n];
        Assert.Equal(0, TaRegistry.Get("OBV").Compute([c, v], [], [obv], []));
        Assert.Equal(0, TaRegistry.Get("AD").Compute([h, l, c, v], [], [ad], []));
        double refObv = v[0], refAd = 0.0;
        for (int i = 0; i < n; i++)
        {
            if (i > 0)
            {
                if (c[i] > c[i - 1]) refObv += v[i];
                else if (c[i] < c[i - 1]) refObv -= v[i];
            }
            refAd += ((c[i] - l[i]) - (h[i] - c[i])) / (h[i] - l[i]) * v[i];
            Assert.Equal(refObv, obv[i], 9);
            Assert.Equal(refAd, ad[i], 9);
        }

        // AVGPRICE / MEDPRICE / TYPPRICE / WCLPRICE / AVGDEV
        double[] avgp = new double[n], medp = new double[n], typp = new double[n], wclp = new double[n], avgd = new double[n];
        TaRegistry.Get("AVGPRICE").Compute([o, h, l, c], [], [avgp], []);
        TaRegistry.Get("MEDPRICE").Compute([h, l], [], [medp], []);
        TaRegistry.Get("TYPPRICE").Compute([h, l, c], [], [typp], []);
        TaRegistry.Get("WCLPRICE").Compute([h, l, c], [], [wclp], []);
        Assert.Equal(4, TaRegistry.Get("AVGDEV").Compute([c], [5], [avgd], []));
        for (int i = 4; i < n; i++)
        {
            Assert.Equal((o[i] + h[i] + l[i] + c[i]) / 4.0, avgp[i], 12);
            Assert.Equal((h[i] + l[i]) / 2.0, medp[i], 12);
            Assert.Equal((h[i] + l[i] + c[i]) / 3.0, typp[i], 12);
            Assert.Equal((h[i] + l[i] + 2.0 * c[i]) / 4.0, wclp[i], 12);
            double m = c[(i - 4)..(i + 1)].Average();
            Assert.Equal(c[(i - 4)..(i + 1)].Select(x => Math.Abs(x - m)).Average(), avgd[i], 10);
        }
    }

    [Fact]
    public void InteriorNaNHandlingAndRecoveryAcrossAll161Indicators()
    {
        const int n = 240;
        const int nanBar = 90;
        var (o, h, l, c, v) = SyntheticOhlcv(n);
        var oNan = (double[])o.Clone();
        var hNan = (double[])h.Clone();
        var lNan = (double[])l.Clone();
        var cNan = (double[])c.Clone();
        var vNan = (double[])v.Clone();
        oNan[nanBar] = hNan[nanBar] = lNan[nanBar] = cNan[nanBar] = vNan[nanBar] = double.NaN;

        // Finite-window indicators that MUST recover cleanly once nanBar leaves their window.
        var finiteWindowRecovery = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "SMA", "WMA", "TRIMA", "KAMA", "BBANDS", "MIDPOINT", "MIDPRICE", "ACCBANDS", "MA", "MAVP",
            "AVGPRICE", "MEDPRICE", "TYPPRICE", "WCLPRICE", "AVGDEV",
            "APO", "PPO", "AROON", "AROONOSC", "BOP", "CCI", "IMI", "MACDEXT", "MFI",
            "MOM", "ROC", "ROCP", "ROCR", "ROCR100", "STOCH", "STOCHF", "ULTOSC", "WILLR",
            "TRANGE", "BETA", "CORREL", "LINEARREG", "LINEARREG_ANGLE", "LINEARREG_INTERCEPT",
            "LINEARREG_SLOPE", "STDDEV", "TSF", "VAR",
            "ADD", "DIV", "MAX", "MAXINDEX", "MIN", "MININDEX", "MINMAX", "MINMAXINDEX", "MULT", "SUB", "SUM",
            "ACOS", "ASIN", "ATAN", "CEIL", "COS", "COSH", "EXP", "FLOOR", "LN", "LOG10", "SIN", "SINH", "SQRT", "TAN", "TANH",
        };

        var recursiveIndicators = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
        {
            "EMA", "DEMA", "TEMA", "MAMA", "T3", "SAR", "SAREXT", "HT_TRENDLINE",
            "ADX", "ADXR", "CMO", "DX", "MACD", "MACDFIX", "MINUS_DI", "MINUS_DM", "PLUS_DI", "PLUS_DM",
            "RSI", "STOCHRSI", "TRIX",
            "AD", "ADOSC", "OBV", "ATR", "NATR",
            "HT_DCPERIOD", "HT_DCPHASE", "HT_PHASOR", "HT_SINE", "HT_TRENDMODE",
        };

        Assert.Equal(100, finiteWindowRecovery.Count + recursiveIndicators.Count);

        foreach (var def in TaRegistry.Functions.Values)
        {
            var parms = TaRegistry.ResolveParameters(def, []);
            int dCount = def.Outputs.Count(x => x.Kind == TaOutputKind.Double);
            int iCount = def.Outputs.Length - dCount;

            var cleanIn = BuildInputs(def, o, h, l, c, v);
            var nanIn = BuildInputs(def, oNan, hNan, lNan, cNan, vNan);
            if (def.Name is "ACOS" or "ASIN")
                nanIn[0][nanBar] = double.NaN;

            var cleanD = Enumerable.Range(0, dCount).Select(_ => new double[n]).ToArray();
            var cleanI = Enumerable.Range(0, iCount).Select(_ => new int[n]).ToArray();
            var nanD = Enumerable.Range(0, dCount).Select(_ => new double[n]).ToArray();
            var nanI = Enumerable.Range(0, iCount).Select(_ => new int[n]).ToArray();

            def.ComputeArrays(cleanIn, parms, cleanD, cleanI);
            def.ComputeArrays(nanIn, parms, nanD, nanI);

            if (def.Group == "Pattern Recognition")
            {
                // Non-finite bar must emit 0, never throw or poison subsequent bars.
                Assert.Equal(0, nanI[0][nanBar]);
                continue;
            }

            if (finiteWindowRecovery.Contains(def.Name))
            {
                foreach (var dOut in nanD)
                {
                    Assert.True(double.IsNaN(dOut[nanBar]), $"{def.Name} failed to emit NaN at nanBar");
                    // Well after max default window (<= 30 bars) exits, output MUST recover and match clean series!
                    for (int i = nanBar + 50; i < n; i++)
                    {
                        Assert.True(double.IsFinite(dOut[i]), $"{def.Name} failed to recover at index {i}");
                        if (def.Name != "KAMA") // KAMA re-seeds prevKama on recovery so value converges smoothly
                            Assert.Equal(cleanD[Array.IndexOf(nanD, dOut)][i], dOut[i], 7);
                    }
                }
                for (int k = 0; k < iCount; k++)
                {
                    Assert.Equal(int.MinValue, nanI[k][nanBar]);
                    for (int i = nanBar + 50; i < n; i++)
                        Assert.Equal(cleanI[k][i], nanI[k][i]);
                }
            }
            else
            {
                Assert.Contains(def.Name, recursiveIndicators);
                foreach (var dOut in nanD)
                {
                    Assert.True(double.IsNaN(dOut[nanBar]), $"{def.Name} failed to emit NaN at nanBar");
                    for (int i = nanBar; i < n; i++)
                        Assert.True(double.IsNaN(dOut[i]), $"{def.Name} emitted stale finite value {dOut[i]} at {i} after NaN");
                }
                for (int k = 0; k < iCount; k++)
                {
                    // HT_TRENDMODE emits int.MinValue sentinel when poisoned
                    for (int i = nanBar; i < n; i++)
                        Assert.Equal(int.MinValue, nanI[k][i]);
                }
            }
        }
    }

    [Fact]
    public void PeriodOneStatIndicatorsAndMonotonicDequeRecoverExactlyAfterInteriorNaN()
    {
        double[] x = [10.0, 20.0, double.NaN, 40.0, 50.0, 30.0, 60.0];
        double[] y = [2.0, 4.0, 6.0, 8.0, 10.0, 6.0, 12.0];
        double[] outD = new double[x.Length];
        int[] outI = new int[x.Length];

        // VAR(period=1) & CORREL(period=1) must emit NaN on non-finite bars, 0.0 on finite bars
        Assert.Equal(0, TaRegistry.Get("VAR").Compute([x], [1, 1.0], [outD], []));
        Assert.Equal(0.0, outD[0]);
        Assert.True(double.IsNaN(outD[2]));
        Assert.Equal(0.0, outD[3]);

        Assert.Equal(0, TaRegistry.Get("CORREL").Compute([x, y], [1], [outD], []));
        Assert.Equal(0.0, outD[0]);
        Assert.True(double.IsNaN(outD[2]));
        Assert.Equal(0.0, outD[3]);

        // MAX(3) & MAXINDEX(3): NaN at idx 2 invalidates windows [0..2], [1..3], [2..4], recovers at idx 5 ([3..5])
        Assert.Equal(2, TaRegistry.Get("MAX").Compute([x], [3], [outD], []));
        Assert.True(double.IsNaN(outD[2]));
        Assert.True(double.IsNaN(outD[3]));
        Assert.True(double.IsNaN(outD[4]));
        Assert.Equal(50.0, outD[5], 12);
        Assert.Equal(60.0, outD[6], 12);

        Assert.Equal(2, TaRegistry.Get("MAXINDEX").Compute([x], [3], [], [outI]));
        Assert.Equal(int.MinValue, outI[2]);
        Assert.Equal(int.MinValue, outI[3]);
        Assert.Equal(int.MinValue, outI[4]);
        Assert.Equal(4, outI[5]);
        Assert.Equal(6, outI[6]);

        // STDDEV(3) recovers after NaN exits at idx 5
        Assert.Equal(2, TaRegistry.Get("STDDEV").Compute([x], [3, 1.0], [outD], []));
        Assert.True(double.IsNaN(outD[2]));
        Assert.True(double.IsNaN(outD[3]));
        Assert.True(double.IsNaN(outD[4]));
        double mean5 = (40.0 + 50.0 + 30.0) / 3.0;
        double expectedSd5 = Math.Sqrt(((40 - mean5) * (40 - mean5) + (50 - mean5) * (50 - mean5) + (30 - mean5) * (30 - mean5)) / 3.0);
        Assert.Equal(expectedSd5, outD[5], 10);
    }

    [Fact]
    public void CandlestickPatternsRecoverCleanlyAfterInteriorNaN()
    {
        const int n = 45;
        var o = new double[n];
        var h = new double[n];
        var l = new double[n];
        var c = new double[n];
        for (int i = 0; i < n; i++)
        {
            double b = 100.0 + (i % 2 == 0 ? 0.5 : -0.5);
            o[i] = b;
            c[i] = b + (i % 2 == 0 ? 4.0 : -4.0);
            h[i] = Math.Max(o[i], c[i]) + 1.5;
            l[i] = Math.Min(o[i], c[i]) - 1.5;
        }
        // Bar 38: classic Doji; bar 35: bullish Marubozu; bar 40: bullish Engulfing
        o[35] = 100.0; c[35] = 112.0; h[35] = 112.0; l[35] = 100.0;
        o[38] = 100.0; c[38] = 100.0; h[38] = 105.0; l[38] = 95.0;
        o[39] = 102.0; c[39] = 100.0; h[39] = 103.0; l[39] = 99.5;
        o[40] = 99.0; c[40] = 104.0; h[40] = 105.0; l[40] = 98.5;

        // Inject interior NaN at bar 15 (leaves all 10-bar rolling windows by bar 26!)
        var oNan = (double[])o.Clone();
        var hNan = (double[])h.Clone();
        var lNan = (double[])l.Clone();
        var cNan = (double[])c.Clone();
        oNan[15] = hNan[15] = lNan[15] = cNan[15] = double.NaN;

        foreach (var def in TaRegistry.Functions.Values.Where(f => f.Group == "Pattern Recognition"))
        {
            var parms = TaRegistry.ResolveParameters(def, []);
            var cleanOut = new int[n];
            var nanOut = new int[n];
            def.Compute([o, h, l, c], parms, [], [cleanOut]);
            def.Compute([oNan, hNan, lNan, cNan], parms, [], [nanOut]);

            Assert.Equal(0, nanOut[15]);
            for (int i = 32; i < n; i++)
                Assert.Equal(cleanOut[i], nanOut[i]);
        }

        // Verify canonical signals actually fired after the interior NaN recovered!
        var dojiOut = new int[n];
        var marOut = new int[n];
        var engOut = new int[n];
        TaRegistry.Get("CDLDOJI").Compute([oNan, hNan, lNan, cNan], [], [], [dojiOut]);
        TaRegistry.Get("CDLMARUBOZU").Compute([oNan, hNan, lNan, cNan], [], [], [marOut]);
        TaRegistry.Get("CDLENGULFING").Compute([oNan, hNan, lNan, cNan], [], [], [engOut]);
        Assert.Equal(100, marOut[35]);
        Assert.Equal(100, dojiOut[38]);
        Assert.Equal(100, engOut[40]);

        // A NaN inside the 10-bar rolling average window (bar 32) must suppress Doji at bar 38 -> 0.
        var oNearNan = (double[])o.Clone();
        oNearNan[32] = double.NaN;
        var suppressedDoji = new int[n];
        TaRegistry.Get("CDLDOJI").Compute([oNearNan, h, l, c], [], [], [suppressedDoji]);
        Assert.Equal(0, suppressedDoji[38]);
    }

    [Fact]
    public void ParameterValidationAndUnequalInputLengthsAreEnforced()
    {
        var sma = TaRegistry.Get("SMA");
        var ma = TaRegistry.Get("MA");

        // Null / omitted uses default; explicit NaN or Infinity throws ArgumentOutOfRangeException
        Assert.Equal([30.0], TaRegistry.ResolveParameters(sma, []));
        Assert.Equal([30.0], TaRegistry.ResolveParameters(sma, [null]));
        Assert.Throws<ArgumentOutOfRangeException>(() => TaRegistry.ResolveParameters(sma, [double.NaN]));
        Assert.Throws<ArgumentOutOfRangeException>(() => TaRegistry.ResolveParameters(sma, [double.PositiveInfinity]));
        Assert.Throws<ArgumentOutOfRangeException>(() => TaRegistry.ResolveParameters(sma, [double.NegativeInfinity]));
        Assert.Throws<ArgumentOutOfRangeException>(() => TaRegistry.ResolveParameters(sma, [1]));
        Assert.Throws<ArgumentOutOfRangeException>(() => TaRegistry.ResolveParameters(sma, [5.5]));
        Assert.Throws<ArgumentOutOfRangeException>(() => TaRegistry.ResolveParameters(ma, [5, -1]));
        Assert.Throws<ArgumentOutOfRangeException>(() => TaRegistry.ResolveParameters(ma, [5, 9]));
        Assert.Throws<ArgumentException>(() => TaRegistry.ResolveParameters(sma, [5, 10]));

        // Unequal input lengths across all multi-input indicators must use Math.Min without throwing
        var (o, h, l, c, v) = SyntheticOhlcv(80);
        var shortArr = c[..40];
        foreach (var def in TaRegistry.Functions.Values.Where(f => f.InputNames.Length > 1))
        {
            var parms = TaRegistry.ResolveParameters(def, []);
            var inputs = BuildInputs(def, o, h, l, c, v);
            inputs[^1] = def.InputNames[^1] == "periods"
                ? Enumerable.Range(0, 40).Select(k => 5.0 + (k % 4)).ToArray()
                : shortArr;

            int dCount = def.Outputs.Count(x => x.Kind == TaOutputKind.Double);
            int iCount = def.Outputs.Length - dCount;
            var dOuts = Enumerable.Range(0, dCount).Select(_ => new double[80]).ToArray();
            var iOuts = Enumerable.Range(0, iCount).Select(_ => new int[80]).ToArray();

            int beg = def.ComputeArrays(inputs, parms, dOuts, iOuts);
            Assert.InRange(beg, 0, 40);
        }
    }
}
