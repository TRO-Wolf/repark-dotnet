using RePark.Ta;
using Xunit;

namespace RePark.Ta.Tests;

public sealed class CandlestickPatternTests
{
    private static (double[] O, double[] H, double[] L, double[] C) BaseSeries(int n = 40)
    {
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
        return (o, h, l, c);
    }

    [Fact]
    public void All61CandlestickPatternsAreRegisteredAndEmitValidSignals()
    {
        var patterns = TaRegistry.Functions.Values.Where(f => f.Group == "Pattern Recognition").ToArray();
        Assert.Equal(61, patterns.Length);
        var (o, h, l, c) = BaseSeries(60);
        int[] validSignals = [-200, -100, -80, 0, 80, 100, 200];

        foreach (var def in patterns)
        {
            var parms = TaRegistry.ResolveParameters(def, []);
            Assert.Equal(["open", "high", "low", "close"], def.InputNames);
            Assert.Single(def.Outputs);
            Assert.Equal(TaOutputKind.Int32Signal, def.Outputs[0].Kind);

            // Empty
            int[] emptyOut = [];
            double[] empty = [];
            Assert.Equal(0, def.Compute([empty, empty, empty, empty], parms, [], [emptyOut]));

            // Normal
            var outBuf = new int[60];
            int beg = def.Compute([o, h, l, c], parms, [], [outBuf]);
            Assert.InRange(beg, 0, 60);
            for (int i = 0; i < beg; i++) Assert.Equal(0, outBuf[i]);
            for (int i = 0; i < 60; i++) Assert.Contains(outBuf[i], validSignals);
        }
    }

    [Fact]
    public void CanonicalCandlestickPatternsFireExactExpectedSignals()
    {
        // 1. Doji, Dragonfly Doji, Gravestone Doji
        {
            var (o, h, l, c) = BaseSeries(25);
            // Bar 20: classic Doji (open == close, long range)
            o[20] = 100.0; c[20] = 100.0; h[20] = 105.0; l[20] = 95.0;
            // Bar 21: Dragonfly Doji (open == close == high, long lower shadow)
            o[21] = 105.0; c[21] = 105.0; h[21] = 105.0; l[21] = 95.0;
            // Bar 22: Gravestone Doji (open == close == low, long upper shadow)
            o[22] = 95.0; c[22] = 95.0; h[22] = 105.0; l[22] = 95.0;

            var doji = new int[25];
            var dragon = new int[25];
            var grave = new int[25];
            TaRegistry.Get("CDLDOJI").Compute([o, h, l, c], [], [], [doji]);
            TaRegistry.Get("CDLDRAGONFLYDOJI").Compute([o, h, l, c], [], [], [dragon]);
            TaRegistry.Get("CDLGRAVESTONEDOJI").Compute([o, h, l, c], [], [], [grave]);
            Assert.Equal(100, doji[20]);
            Assert.Equal(100, dragon[21]);
            Assert.Equal(100, grave[22]);
        }

        // 2. Bullish & Bearish Engulfing
        {
            var (o, h, l, c) = BaseSeries(25);
            // Bullish engulfing at bar 15
            o[14] = 102.0; c[14] = 100.0; h[14] = 103.0; l[14] = 99.5;
            o[15] = 99.0; c[15] = 104.0; h[15] = 105.0; l[15] = 98.5;
            // Bearish engulfing at bar 20
            o[19] = 100.0; c[19] = 102.0; h[19] = 102.5; l[19] = 99.5;
            o[20] = 103.0; c[20] = 98.0; h[20] = 103.5; l[20] = 97.5;

            var eng = new int[25];
            TaRegistry.Get("CDLENGULFING").Compute([o, h, l, c], [], [], [eng]);
            Assert.Equal(100, eng[15]);
            Assert.Equal(-100, eng[20]);
        }

        // 3. Hammer
        {
            var (o, h, l, c) = BaseSeries(25);
            // Prior bar lower/at level, bar 18 has tiny body near high and long lower shadow
            o[17] = 104.0; c[17] = 100.0; h[17] = 104.5; l[17] = 99.5;
            o[18] = 99.0; c[18] = 100.0; h[18] = 100.1; l[18] = 92.0;

            var ham = new int[25];
            TaRegistry.Get("CDLHAMMER").Compute([o, h, l, c], [], [], [ham]);
            Assert.Equal(100, ham[18]);
        }

        // 4. Bullish & Bearish Marubozu
        {
            var (o, h, l, c) = BaseSeries(25);
            // Bar 18: Long white marubozu (no shadows)
            o[18] = 100.0; c[18] = 112.0; h[18] = 112.0; l[18] = 100.0;
            // Bar 20: Long black marubozu (no shadows)
            o[20] = 112.0; c[20] = 100.0; h[20] = 112.0; l[20] = 100.0;

            var mar = new int[25];
            TaRegistry.Get("CDLMARUBOZU").Compute([o, h, l, c], [], [], [mar]);
            Assert.Equal(100, mar[18]);
            Assert.Equal(-100, mar[20]);
        }

        // 5. Morning Star & Evening Star
        {
            var (o, h, l, c) = BaseSeries(30);
            // Morning Star at bar 18 (bar 16 long red, bar 17 small star gap down, bar 18 long green penetrating >30%)
            o[16] = 110.0; c[16] = 100.0; h[16] = 111.0; l[16] = 99.0;
            o[17] = 97.5; c[17] = 98.5; h[17] = 99.0; l[17] = 97.0;
            o[18] = 99.0; c[18] = 108.0; h[18] = 109.0; l[18] = 98.5;

            // Evening Star at bar 25 (bar 23 long green, bar 24 small star gap up, bar 25 long red penetrating >30%)
            o[23] = 100.0; c[23] = 110.0; h[23] = 111.0; l[23] = 99.0;
            o[24] = 112.0; c[24] = 113.0; h[24] = 113.5; l[24] = 111.5;
            o[25] = 111.5; c[25] = 102.0; h[25] = 112.0; l[25] = 101.0;

            var ms = new int[30];
            var es = new int[30];
            TaRegistry.Get("CDLMORNINGSTAR").Compute([o, h, l, c], [0.3], [], [ms]);
            TaRegistry.Get("CDLEVENINGSTAR").Compute([o, h, l, c], [0.3], [], [es]);
            Assert.Equal(100, ms[18]);
            Assert.Equal(-100, es[25]);
        }
    }
}
