using RePark.Ta;
using Xunit;

namespace RePark.Ta.Tests;

public sealed class TaIndicatorsTests
{
    private static (double[] O, double[] H, double[] L, double[] C, double[] V) SyntheticOhlcv(int n = 250)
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

    [Fact]
    public void RegistryContainsAll161TaLibIndicators()
    {
        Assert.Equal(161, TaRegistry.Functions.Count);
        Assert.Equal(61, TaRegistry.Functions.Values.Count(f => f.Group == "Pattern Recognition"));
        Assert.True(TaRegistry.TryGet("sma", out var sma));
        Assert.True(TaRegistry.TryGet("TA_SMA", out var taSma));
        Assert.Same(sma, taSma);
        Assert.True(TaRegistry.TryGet("CDLDOJI", out _));
        Assert.True(TaRegistry.TryGet("TA_CDLENGULFING", out _));
        Assert.False(TaRegistry.TryGet("NOT_A_REAL_INDICATOR", out _));
        Assert.Throws<ArgumentOutOfRangeException>(() => TaRegistry.ResolveParameters(sma, [1]));
    }

    [Fact]
    public void All100IndicatorsExecuteCleanlyAcrossEmptyShortNormalAndLeadingNaN()
    {
        var (o, h, l, c, v) = SyntheticOhlcv(260);
        double[] empty = [];
        var (os, hs, ls, cs, vs) = SyntheticOhlcv(5);

        // Leading NaN copy
        var oNan = (double[])o.Clone();
        var hNan = (double[])h.Clone();
        var lNan = (double[])l.Clone();
        var cNan = (double[])c.Clone();
        var vNan = (double[])v.Clone();
        for (int i = 0; i < 3; i++) oNan[i] = hNan[i] = lNan[i] = cNan[i] = vNan[i] = double.NaN;

        foreach (var def in TaRegistry.Functions.Values)
        {
            var parms = TaRegistry.ResolveParameters(def, []);
            int dCount = def.Outputs.Count(x => x.Kind == TaOutputKind.Double);
            int iCount = def.Outputs.Length - dCount;

            // Empty
            var emptyIn = BuildInputs(def, empty, empty, empty, empty, empty);
            var emptyD = Enumerable.Range(0, dCount).Select(_ => Array.Empty<double>()).ToArray();
            var emptyI = Enumerable.Range(0, iCount).Select(_ => Array.Empty<int>()).ToArray();
            Assert.Equal(0, def.ComputeArrays(emptyIn, parms, emptyD, emptyI));

            // Short (n=5)
            var shortIn = BuildInputs(def, os, hs, ls, cs, vs);
            var shortD = Enumerable.Range(0, dCount).Select(_ => new double[5]).ToArray();
            var shortI = Enumerable.Range(0, iCount).Select(_ => new int[5]).ToArray();
            int shortBeg = def.ComputeArrays(shortIn, parms, shortD, shortI);
            Assert.InRange(shortBeg, 0, 5);

            // Normal (n=260)
            var normIn = BuildInputs(def, o, h, l, c, v);
            var normD = Enumerable.Range(0, dCount).Select(_ => new double[260]).ToArray();
            var normI = Enumerable.Range(0, iCount).Select(_ => new int[260]).ToArray();
            int normBeg = def.ComputeArrays(normIn, parms, normD, normI);
            Assert.InRange(normBeg, 0, 259);
            foreach (var dOut in normD)
            {
                for (int i = 0; i < normBeg; i++) Assert.True(double.IsNaN(dOut[i]), $"{def.Name} prefix[{i}] should be NaN");
                for (int i = normBeg; i < 260; i++)
                    Assert.False(double.IsNaN(dOut[i]), $"{def.Name} output[{i}] unexpectedly NaN");
            }

            // Leading NaN (3 leading NaNs)
            var nanIn = BuildInputs(def, oNan, hNan, lNan, cNan, vNan);
            var nanD = Enumerable.Range(0, dCount).Select(_ => new double[260]).ToArray();
            var nanI = Enumerable.Range(0, iCount).Select(_ => new int[260]).ToArray();
            int nanBeg = def.ComputeArrays(nanIn, parms, nanD, nanI);
            Assert.InRange(nanBeg, 0, 259);
            if (normBeg > 0) Assert.True(nanBeg >= normBeg, $"{def.Name} leading NaN begIdx regression");
        }
    }

    [Fact]
    public void OverlapMovingAveragesMatchExactFormulas()
    {
        double[] ramp = Enumerable.Range(0, 40).Select(i => 10.0 + 2.0 * i).ToArray();
        double[] outBuf = new double[40];

        // SMA(5)
        int beg = TaRegistry.Get("SMA").Compute([ramp], [5], [outBuf], []);
        Assert.Equal(4, beg);
        Assert.Equal(14.0, outBuf[4], 12);
        Assert.Equal(16.0, outBuf[5], 12);

        // EMA(5) seeded with SMA(5)
        beg = TaRegistry.Get("EMA").Compute([ramp], [5], [outBuf], []);
        Assert.Equal(4, beg);
        Assert.Equal(14.0, outBuf[4], 12);
        Assert.Equal(14.0 + (20.0 - 14.0) * (2.0 / 6.0), outBuf[5], 12);

        // WMA(4)
        beg = TaRegistry.Get("WMA").Compute([ramp], [4], [outBuf], []);
        Assert.Equal(3, beg);
        double expectedWma3 = (1 * 10.0 + 2 * 12.0 + 3 * 14.0 + 4 * 16.0) / 10.0;
        Assert.Equal(expectedWma3, outBuf[3], 12);

        // DEMA & TEMA track a constant-slope linear ramp accurately after warmup
        beg = TaRegistry.Get("DEMA").Compute([ramp], [5], [outBuf], []);
        Assert.Equal(8, beg);
        Assert.InRange(Math.Abs(outBuf[39] - ramp[39]), 0.0, 1e-3);

        beg = TaRegistry.Get("TEMA").Compute([ramp], [5], [outBuf], []);
        Assert.Equal(12, beg);
        Assert.InRange(Math.Abs(outBuf[39] - ramp[39]), 0.0, 1e-4);

        // BBANDS symmetry
        double[] up = new double[40], mid = new double[40], dn = new double[40];
        beg = TaRegistry.Get("BBANDS").Compute([ramp], [5, 2.0, 2.0, 0], [up, mid, dn], []);
        Assert.Equal(4, beg);
        for (int i = beg; i < 40; i++)
        {
            Assert.Equal(up[i] - mid[i], mid[i] - dn[i], 10);
            Assert.True(up[i] > mid[i]);
        }
    }

    [Fact]
    public void MomentumAndVolatilityIdentitiesHoldExactly()
    {
        // RSI monotonic up -> 100, monotonic down -> 0
        double[] up = Enumerable.Range(0, 30).Select(i => 10.0 + i).ToArray();
        double[] dn = Enumerable.Range(0, 30).Select(i => 100.0 - i).ToArray();
        double[] outBuf = new double[30];

        int beg = TaRegistry.Get("RSI").Compute([up], [14], [outBuf], []);
        Assert.Equal(14, beg);
        Assert.Equal(100.0, outBuf[29], 10);

        beg = TaRegistry.Get("RSI").Compute([dn], [14], [outBuf], []);
        Assert.Equal(14, beg);
        Assert.Equal(0.0, outBuf[29], 10);

        // MACD: hist == macd - signal
        var (_, h, l, c, _) = SyntheticOhlcv(120);
        double[] macd = new double[120], sig = new double[120], hist = new double[120];
        beg = TaRegistry.Get("MACD").Compute([c], [12, 26, 9], [macd, sig, hist], []);
        Assert.Equal(33, beg);
        for (int i = beg; i < 120; i++)
            Assert.Equal(macd[i] - sig[i], hist[i], 12);

        // AROON & AROONOSC: aroonosc == aroonup - aroondown
        double[] adn = new double[120], aup = new double[120], aosc = new double[120];
        int b1 = TaRegistry.Get("AROON").Compute([h, l], [14], [adn, aup], []);
        int b2 = TaRegistry.Get("AROONOSC").Compute([h, l], [14], [aosc], []);
        Assert.Equal(14, b1);
        Assert.Equal(14, b2);
        for (int i = 14; i < 120; i++)
            Assert.Equal(aup[i] - adn[i], aosc[i], 12);

        // ATR & NATR: NATR == 100 * ATR / close
        double[] atr = new double[120], natr = new double[120];
        int ba = TaRegistry.Get("ATR").Compute([h, l, c], [14], [atr], []);
        int bn = TaRegistry.Get("NATR").Compute([h, l, c], [14], [natr], []);
        Assert.Equal(14, ba);
        Assert.Equal(14, bn);
        for (int i = 14; i < 120; i++)
            Assert.Equal(100.0 * atr[i] / c[i], natr[i], 10);
    }

    [Fact]
    public void StatisticLinearRegAndMathOperatorsMatchExactMath()
    {
        double[] line = Enumerable.Range(0, 30).Select(i => 5.0 + 3.0 * i).ToArray();
        double[] reg = new double[30], slope = new double[30], intercept = new double[30], angle = new double[30], tsf = new double[30];

        Assert.Equal(9, TaRegistry.Get("LINEARREG").Compute([line], [10], [reg], []));
        Assert.Equal(9, TaRegistry.Get("LINEARREG_SLOPE").Compute([line], [10], [slope], []));
        Assert.Equal(9, TaRegistry.Get("LINEARREG_INTERCEPT").Compute([line], [10], [intercept], []));
        Assert.Equal(9, TaRegistry.Get("LINEARREG_ANGLE").Compute([line], [10], [angle], []));
        Assert.Equal(9, TaRegistry.Get("TSF").Compute([line], [10], [tsf], []));

        for (int i = 9; i < 30; i++)
        {
            Assert.Equal(line[i], reg[i], 10);
            Assert.Equal(3.0, slope[i], 10);
            Assert.Equal(line[i - 9], intercept[i], 10);
            Assert.Equal(Math.Atan(3.0) * (180.0 / Math.PI), angle[i], 10);
            Assert.Equal(line[i] + 3.0, tsf[i], 10);
        }

        // CORREL on perfectly correlated & anti-correlated series
        double[] negLine = line.Select(x => -2.0 * x + 100.0).ToArray();
        double[] cor = new double[30];
        Assert.Equal(9, TaRegistry.Get("CORREL").Compute([line, negLine], [10], [cor], []));
        Assert.Equal(-1.0, cor[29], 10);

        // MINMAXINDEX on known peak/trough
        double[] vals = [10, 50, 20, 5, 40, 30];
        int[] minIdx = new int[6], maxIdx = new int[6];
        Assert.Equal(3, TaRegistry.Get("MINMAXINDEX").Compute([vals], [4], [], [minIdx, maxIdx]));
        Assert.Equal(3, minIdx[3]); // 5 at idx 3
        Assert.Equal(1, maxIdx[3]); // 50 at idx 1
        Assert.Equal(3, minIdx[5]); // 5 at idx 3 in [2..5]
        Assert.Equal(4, maxIdx[5]); // 40 at idx 4 in [2..5]
    }
}
