using static RePark.Ta.CandleCore;
using static RePark.Ta.CandleSettingType;

namespace RePark.Ta;

public static class CandlestickPatternsB
{
    public static void Register(List<TaFunctionDef> list)
    {
        list.Add(DefPenetration("CDLEVENINGSTAR", 0.3, CdlEveningStar));
        list.Add(Def("CDLGAPSIDESIDEWHITE", CdlGapSideSideWhite));
        list.Add(Def("CDLGRAVESTONEDOJI", CdlGravestoneDoji));
        list.Add(Def("CDLHAMMER", CdlHammer));
        list.Add(Def("CDLHANGINGMAN", CdlHangingMan));
        list.Add(Def("CDLHARAMI", CdlHarami));
        list.Add(Def("CDLHARAMICROSS", CdlHaramiCross));
        list.Add(Def("CDLHIGHWAVE", CdlHighWave));
        list.Add(Def("CDLHIKKAKE", CdlHikkake));
        list.Add(Def("CDLHIKKAKEMOD", CdlHikkakeMod));
        list.Add(Def("CDLHOMINGPIGEON", CdlHomingPigeon));
        list.Add(Def("CDLIDENTICAL3CROWS", CdlIdentical3Crows));
        list.Add(Def("CDLINNECK", CdlInNeck));
        list.Add(Def("CDLINVERTEDHAMMER", CdlInvertedHammer));
        list.Add(Def("CDLKICKING", CdlKicking));
        list.Add(Def("CDLKICKINGBYLENGTH", CdlKickingByLength));
        list.Add(Def("CDLLADDERBOTTOM", CdlLadderBottom));
        list.Add(Def("CDLLONGLEGGEDDOJI", CdlLongLeggedDoji));
        list.Add(Def("CDLLONGLINE", CdlLongLine));
        list.Add(Def("CDLMARUBOZU", CdlMarubozu));
    }

    private static int CdlEveningStar(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c,
        double penetration, Span<int> output)
    {
        TaHelpers.ValidateRange(penetration, 0.0, 1e9, "penetration");
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyShort), AvgPeriod(BodyLong)) + 2;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrail = begIdx - 2 - AvgPeriod(BodyLong);
        int bodyShortTrail = begIdx - 1 - AvgPeriod(BodyShort);
        var bodyLongTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrail, begIdx - 2);
        var bodyShortTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyShortTrail, begIdx - 1);
        var bodyShortTotal2 = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyShortTrail + 1, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double rb2 = RealBody(o, c, i - 2);
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                rb2 > CandleAverage(BodyLong, bodyLongTotal, o, h, l, c, i - 2) &&
                CandleColor(o, c, i - 2) == 1 &&
                RealBody(o, c, i - 1) <= CandleAverage(BodyShort, bodyShortTotal, o, h, l, c, i - 1) &&
                RealBodyGapUp(o, c, i - 1, i - 2) &&
                RealBody(o, c, i) > CandleAverage(BodyShort, bodyShortTotal2, o, h, l, c, i) &&
                CandleColor(o, c, i) == -1 &&
                c[i] < c[i - 2] - rb2 * penetration)
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongTotal.Update(BodyLong, o, h, l, c, i - 2, bodyLongTrail);
            bodyShortTotal.Update(BodyShort, o, h, l, c, i - 1, bodyShortTrail);
            bodyShortTotal2.Update(BodyShort, o, h, l, c, i, bodyShortTrail + 1);
            bodyLongTrail++;
            bodyShortTrail++;
        }
        return begIdx;
    }

    private static int CdlGapSideSideWhite(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(Near), AvgPeriod(Equal)) + 2;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int nearTrail = begIdx - AvgPeriod(Near);
        int equalTrail = begIdx - AvgPeriod(Equal);
        var nearTotal = InitSafePeriodTotal(Near, o, h, l, c, nearTrail - 1, begIdx - 1);
        var equalTotal = InitSafePeriodTotal(Equal, o, h, l, c, equalTrail - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i))
            {
                bool gapUp = RealBodyGapUp(o, c, i - 1, i - 2) && RealBodyGapUp(o, c, i, i - 2);
                bool gapDown = RealBodyGapDown(o, c, i - 1, i - 2) && RealBodyGapDown(o, c, i, i - 2);
                double nearAvg = CandleAverage(Near, nearTotal, o, h, l, c, i - 1);
                double equalAvg = CandleAverage(Equal, equalTotal, o, h, l, c, i - 1);
                double rbPrev = RealBody(o, c, i - 1);
                double rbCurr = RealBody(o, c, i);

                if ((gapUp || gapDown) &&
                    CandleColor(o, c, i - 1) == 1 &&
                    CandleColor(o, c, i) == 1 &&
                    rbCurr >= rbPrev - nearAvg &&
                    rbCurr <= rbPrev + nearAvg &&
                    o[i] >= o[i - 1] - equalAvg &&
                    o[i] <= o[i - 1] + equalAvg)
                {
                    output[i] = gapUp ? 100 : -100;
                }
                else
                {
                    output[i] = 0;
                }
            }
            else
            {
                output[i] = 0;
            }

            nearTotal.Update(Near, o, h, l, c, i - 1, nearTrail - 1);
            equalTotal.Update(Equal, o, h, l, c, i - 1, equalTrail - 1);
            nearTrail++;
            equalTrail++;
        }
        return begIdx;
    }

    private static int CdlGravestoneDoji(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyDoji), AvgPeriod(ShadowVeryShort));
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyDojiTrail = begIdx - AvgPeriod(BodyDoji);
        int shadowVeryShortTrail = begIdx - AvgPeriod(ShadowVeryShort);
        var bodyDojiTotal = InitSafePeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrail, begIdx);
        var shadowVeryShortTotal = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrail, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double svsAvg = CandleAverage(ShadowVeryShort, shadowVeryShortTotal, o, h, l, c, i);
            if (IsBarFinite(o, h, l, c, i) &&
                RealBody(o, c, i) <= CandleAverage(BodyDoji, bodyDojiTotal, o, h, l, c, i) &&
                LowerShadow(o, l, c, i) < svsAvg &&
                UpperShadow(o, h, c, i) > svsAvg)
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyDojiTotal.Update(BodyDoji, o, h, l, c, i, bodyDojiTrail);
            shadowVeryShortTotal.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrail);
            bodyDojiTrail++;
            shadowVeryShortTrail++;
        }
        return begIdx;
    }

    private static int CdlHammer(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(Math.Max(Math.Max(AvgPeriod(BodyShort), AvgPeriod(ShadowLong)), AvgPeriod(ShadowVeryShort)), AvgPeriod(Near)) + 1;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyTrail = begIdx - AvgPeriod(BodyShort);
        int shadowVeryShortTrail = begIdx - AvgPeriod(ShadowVeryShort);
        int nearTrail = begIdx - 1 - AvgPeriod(Near);
        var bodyTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyTrail, begIdx);
        var shadowVeryShortTotal = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrail, begIdx);
        var nearTotal = InitSafePeriodTotal(Near, o, h, l, c, nearTrail, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                RealBody(o, c, i) < CandleAverage(BodyShort, bodyTotal, o, h, l, c, i) &&
                LowerShadow(o, l, c, i) > CandleAverage(ShadowLong, 0.0, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortTotal, o, h, l, c, i) &&
                Math.Min(c[i], o[i]) <= l[i - 1] + CandleAverage(Near, nearTotal, o, h, l, c, i - 1))
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyTotal.Update(BodyShort, o, h, l, c, i, bodyTrail);
            shadowVeryShortTotal.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrail);
            nearTotal.Update(Near, o, h, l, c, i - 1, nearTrail);
            bodyTrail++;
            shadowVeryShortTrail++;
            nearTrail++;
        }
        return begIdx;
    }

    private static int CdlHangingMan(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(Math.Max(Math.Max(AvgPeriod(BodyShort), AvgPeriod(ShadowLong)), AvgPeriod(ShadowVeryShort)), AvgPeriod(Near)) + 1;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyTrail = begIdx - AvgPeriod(BodyShort);
        int shadowVeryShortTrail = begIdx - AvgPeriod(ShadowVeryShort);
        int nearTrail = begIdx - 1 - AvgPeriod(Near);
        var bodyTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyTrail, begIdx);
        var shadowVeryShortTotal = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrail, begIdx);
        var nearTotal = InitSafePeriodTotal(Near, o, h, l, c, nearTrail, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                RealBody(o, c, i) < CandleAverage(BodyShort, bodyTotal, o, h, l, c, i) &&
                LowerShadow(o, l, c, i) > CandleAverage(ShadowLong, 0.0, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortTotal, o, h, l, c, i) &&
                Math.Min(c[i], o[i]) >= h[i - 1] - CandleAverage(Near, nearTotal, o, h, l, c, i - 1))
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            bodyTotal.Update(BodyShort, o, h, l, c, i, bodyTrail);
            shadowVeryShortTotal.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrail);
            nearTotal.Update(Near, o, h, l, c, i - 1, nearTrail);
            bodyTrail++;
            shadowVeryShortTrail++;
            nearTrail++;
        }
        return begIdx;
    }

    private static int CdlHarami(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output) =>
        CdlHaramiCore(o, h, l, c, BodyShort, output);

    private static int CdlHaramiCross(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output) =>
        CdlHaramiCore(o, h, l, c, BodyDoji, output);

    private static int CdlHaramiCore(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c,
        CandleSettingType secondType, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(secondType), AvgPeriod(BodyLong)) + 1;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrail = begIdx - 1 - AvgPeriod(BodyLong);
        int secondTrail = begIdx - AvgPeriod(secondType);
        var bodyLongTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrail, begIdx - 1);
        var secondTotal = InitSafePeriodTotal(secondType, o, h, l, c, secondTrail, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                RealBody(o, c, i - 1) > CandleAverage(BodyLong, bodyLongTotal, o, h, l, c, i - 1) &&
                RealBody(o, c, i) <= CandleAverage(secondType, secondTotal, o, h, l, c, i))
            {
                double maxCurr = Math.Max(c[i], o[i]);
                double minCurr = Math.Min(c[i], o[i]);
                double maxPrev = Math.Max(c[i - 1], o[i - 1]);
                double minPrev = Math.Min(c[i - 1], o[i - 1]);

                if (maxCurr < maxPrev && minCurr > minPrev)
                    output[i] = -CandleColor(o, c, i - 1) * 100;
                else if (maxCurr <= maxPrev && minCurr >= minPrev)
                    output[i] = -CandleColor(o, c, i - 1) * 80;
                else
                    output[i] = 0;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongTotal.Update(BodyLong, o, h, l, c, i - 1, bodyLongTrail);
            secondTotal.Update(secondType, o, h, l, c, i, secondTrail);
            bodyLongTrail++;
            secondTrail++;
        }
        return begIdx;
    }

    private static int CdlHighWave(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyShort), AvgPeriod(ShadowVeryLong));
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyTrail = begIdx - AvgPeriod(BodyShort);
        var bodyTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyTrail, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double shadowAvg = CandleAverage(ShadowVeryLong, 0.0, o, h, l, c, i);
            if (IsBarFinite(o, h, l, c, i) &&
                RealBody(o, c, i) < CandleAverage(BodyShort, bodyTotal, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) > shadowAvg &&
                LowerShadow(o, l, c, i) > shadowAvg)
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyTotal.Update(BodyShort, o, h, l, c, i, bodyTrail);
            bodyTrail++;
        }
        return begIdx;
    }

    private static int CdlHikkake(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int begIdx = first + 5;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int patternIdx = -1;
        int patternResult = 0;

        // Pre-scan the 3 bars preceding begIdx so pending confirmations carry into begIdx.
        for (int i = begIdx - 3; i < begIdx; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                h[i - 1] < h[i - 2] && l[i - 1] > l[i - 2] &&
                ((h[i] < h[i - 1] && l[i] < l[i - 1]) ||
                 (h[i] > h[i - 1] && l[i] > l[i - 1])))
            {
                patternResult = 100 * (h[i] < h[i - 1] ? 1 : -1);
                patternIdx = i;
            }
            else if (patternIdx >= 0 && i <= patternIdx + 3 &&
                     IsBarFinite(o, h, l, c, i) && IsBarFinite(o, h, l, c, patternIdx - 1) &&
                     ((patternResult > 0 && c[i] > h[patternIdx - 1]) ||
                      (patternResult < 0 && c[i] < l[patternIdx - 1])))
            {
                patternIdx = -1;
            }
        }

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                h[i - 1] < h[i - 2] && l[i - 1] > l[i - 2] &&
                ((h[i] < h[i - 1] && l[i] < l[i - 1]) ||
                 (h[i] > h[i - 1] && l[i] > l[i - 1])))
            {
                patternResult = 100 * (h[i] < h[i - 1] ? 1 : -1);
                patternIdx = i;
                output[i] = patternResult;
            }
            else if (patternIdx >= 0 && i <= patternIdx + 3 &&
                     IsBarFinite(o, h, l, c, i) && IsBarFinite(o, h, l, c, patternIdx - 1) &&
                     ((patternResult > 0 && c[i] > h[patternIdx - 1]) ||
                      (patternResult < 0 && c[i] < l[patternIdx - 1])))
            {
                output[i] = patternResult + 100 * (patternResult > 0 ? 1 : -1);
                patternIdx = -1;
            }
            else
            {
                output[i] = 0;
            }
        }
        return begIdx;
    }

    private static int CdlHikkakeMod(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int nearAvgPeriod = AvgPeriod(Near);
        int lookback = Math.Max(1, nearAvgPeriod) + 5;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int nearTrail = begIdx - 3 - nearAvgPeriod;
        var nearTotal = InitSafePeriodTotal(Near, o, h, l, c, nearTrail - 2, begIdx - 5);

        int patternIdx = -1;
        int patternResult = 0;

        for (int i = begIdx - 3; i < begIdx; i++)
        {
            double nearAvg = CandleAverage(Near, nearTotal, o, h, l, c, i - 2);
            if (AreBarsFinite(o, h, l, c, i - 3, i) &&
                h[i - 2] < h[i - 3] && l[i - 2] > l[i - 3] &&
                h[i - 1] < h[i - 2] && l[i - 1] > l[i - 2] &&
                ((h[i] < h[i - 1] && l[i] < l[i - 1] && c[i - 2] <= l[i - 2] + nearAvg) ||
                 (h[i] > h[i - 1] && l[i] > l[i - 1] && c[i - 2] >= h[i - 2] - nearAvg)))
            {
                patternResult = 100 * (h[i] < h[i - 1] ? 1 : -1);
                patternIdx = i;
            }
            else if (patternIdx >= 0 && i <= patternIdx + 3 &&
                     IsBarFinite(o, h, l, c, i) && IsBarFinite(o, h, l, c, patternIdx - 1) &&
                     ((patternResult > 0 && c[i] > h[patternIdx - 1]) ||
                      (patternResult < 0 && c[i] < l[patternIdx - 1])))
            {
                patternIdx = -1;
            }

            nearTotal.Update(Near, o, h, l, c, i - 2, nearTrail - 2);
            nearTrail++;
        }

        for (int i = begIdx; i < n; i++)
        {
            double nearAvg = CandleAverage(Near, nearTotal, o, h, l, c, i - 2);
            if (AreBarsFinite(o, h, l, c, i - 3, i) &&
                h[i - 2] < h[i - 3] && l[i - 2] > l[i - 3] &&
                h[i - 1] < h[i - 2] && l[i - 1] > l[i - 2] &&
                ((h[i] < h[i - 1] && l[i] < l[i - 1] && c[i - 2] <= l[i - 2] + nearAvg) ||
                 (h[i] > h[i - 1] && l[i] > l[i - 1] && c[i - 2] >= h[i - 2] - nearAvg)))
            {
                patternResult = 100 * (h[i] < h[i - 1] ? 1 : -1);
                patternIdx = i;
                output[i] = patternResult;
            }
            else if (patternIdx >= 0 && i <= patternIdx + 3 &&
                     IsBarFinite(o, h, l, c, i) && IsBarFinite(o, h, l, c, patternIdx - 1) &&
                     ((patternResult > 0 && c[i] > h[patternIdx - 1]) ||
                      (patternResult < 0 && c[i] < l[patternIdx - 1])))
            {
                output[i] = patternResult + 100 * (patternResult > 0 ? 1 : -1);
                patternIdx = -1;
            }
            else
            {
                output[i] = 0;
            }

            nearTotal.Update(Near, o, h, l, c, i - 2, nearTrail - 2);
            nearTrail++;
        }
        return begIdx;
    }

    private static int CdlHomingPigeon(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyShort), AvgPeriod(BodyLong)) + 1;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrail = begIdx - AvgPeriod(BodyLong);
        int bodyShortTrail = begIdx - AvgPeriod(BodyShort);
        var bodyLongTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrail - 1, begIdx - 1);
        var bodyShortTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyShortTrail, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                CandleColor(o, c, i - 1) == -1 &&
                CandleColor(o, c, i) == -1 &&
                RealBody(o, c, i - 1) > CandleAverage(BodyLong, bodyLongTotal, o, h, l, c, i - 1) &&
                RealBody(o, c, i) <= CandleAverage(BodyShort, bodyShortTotal, o, h, l, c, i) &&
                o[i] < o[i - 1] &&
                c[i] > c[i - 1])
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongTotal.Update(BodyLong, o, h, l, c, i - 1, bodyLongTrail - 1);
            bodyShortTotal.Update(BodyShort, o, h, l, c, i, bodyShortTrail);
            bodyLongTrail++;
            bodyShortTrail++;
        }
        return begIdx;
    }

    private static int CdlIdentical3Crows(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(ShadowVeryShort), AvgPeriod(Equal)) + 2;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int svsTrail = begIdx - AvgPeriod(ShadowVeryShort);
        int eqTrail = begIdx - AvgPeriod(Equal);
        var svs2 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, svsTrail - 2, begIdx - 2);
        var svs1 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, svsTrail - 1, begIdx - 1);
        var svs0 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, svsTrail, begIdx);
        var eq2 = InitSafePeriodTotal(Equal, o, h, l, c, eqTrail - 2, begIdx - 2);
        var eq1 = InitSafePeriodTotal(Equal, o, h, l, c, eqTrail - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            double eqAvg2 = CandleAverage(Equal, eq2, o, h, l, c, i - 2);
            double eqAvg1 = CandleAverage(Equal, eq1, o, h, l, c, i - 1);

            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                CandleColor(o, c, i - 2) == -1 &&
                LowerShadow(o, l, c, i - 2) < CandleAverage(ShadowVeryShort, svs2, o, h, l, c, i - 2) &&
                CandleColor(o, c, i - 1) == -1 &&
                LowerShadow(o, l, c, i - 1) < CandleAverage(ShadowVeryShort, svs1, o, h, l, c, i - 1) &&
                CandleColor(o, c, i) == -1 &&
                LowerShadow(o, l, c, i) < CandleAverage(ShadowVeryShort, svs0, o, h, l, c, i) &&
                c[i - 2] > c[i - 1] &&
                c[i - 1] > c[i] &&
                o[i - 1] <= c[i - 2] + eqAvg2 &&
                o[i - 1] >= c[i - 2] - eqAvg2 &&
                o[i] <= c[i - 1] + eqAvg1 &&
                o[i] >= c[i - 1] - eqAvg1)
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            svs2.Update(ShadowVeryShort, o, h, l, c, i - 2, svsTrail - 2);
            svs1.Update(ShadowVeryShort, o, h, l, c, i - 1, svsTrail - 1);
            svs0.Update(ShadowVeryShort, o, h, l, c, i, svsTrail);
            eq2.Update(Equal, o, h, l, c, i - 2, eqTrail - 2);
            eq1.Update(Equal, o, h, l, c, i - 1, eqTrail - 1);
            svsTrail++;
            eqTrail++;
        }
        return begIdx;
    }

    private static int CdlInNeck(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(Equal), AvgPeriod(BodyLong)) + 1;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int equalTrail = begIdx - AvgPeriod(Equal);
        int bodyLongTrail = begIdx - AvgPeriod(BodyLong);
        var equalTotal = InitSafePeriodTotal(Equal, o, h, l, c, equalTrail - 1, begIdx - 1);
        var bodyLongTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrail - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                CandleColor(o, c, i - 1) == -1 &&
                RealBody(o, c, i - 1) > CandleAverage(BodyLong, bodyLongTotal, o, h, l, c, i - 1) &&
                CandleColor(o, c, i) == 1 &&
                o[i] < l[i - 1] &&
                c[i] <= c[i - 1] + CandleAverage(Equal, equalTotal, o, h, l, c, i - 1) &&
                c[i] >= c[i - 1])
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            equalTotal.Update(Equal, o, h, l, c, i - 1, equalTrail - 1);
            bodyLongTotal.Update(BodyLong, o, h, l, c, i - 1, bodyLongTrail - 1);
            equalTrail++;
            bodyLongTrail++;
        }
        return begIdx;
    }

    private static int CdlInvertedHammer(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(Math.Max(AvgPeriod(BodyShort), AvgPeriod(ShadowLong)), AvgPeriod(ShadowVeryShort)) + 1;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyTrail = begIdx - AvgPeriod(BodyShort);
        int shadowVeryShortTrail = begIdx - AvgPeriod(ShadowVeryShort);
        var bodyTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyTrail, begIdx);
        var shadowVeryShortTotal = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrail, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                RealBody(o, c, i) < CandleAverage(BodyShort, bodyTotal, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) > CandleAverage(ShadowLong, 0.0, o, h, l, c, i) &&
                LowerShadow(o, l, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortTotal, o, h, l, c, i) &&
                RealBodyGapDown(o, c, i, i - 1))
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyTotal.Update(BodyShort, o, h, l, c, i, bodyTrail);
            shadowVeryShortTotal.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrail);
            bodyTrail++;
            shadowVeryShortTrail++;
        }
        return begIdx;
    }

    private static int CdlKicking(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output) =>
        CdlKickingCore(o, h, l, c, byLength: false, output);

    private static int CdlKickingByLength(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output) =>
        CdlKickingCore(o, h, l, c, byLength: true, output);

    private static int CdlKickingCore(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c,
        bool byLength, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(ShadowVeryShort), AvgPeriod(BodyLong)) + 1;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int svsTrail = begIdx - AvgPeriod(ShadowVeryShort);
        int blTrail = begIdx - AvgPeriod(BodyLong);
        var svs1 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, svsTrail - 1, begIdx - 1);
        var svs0 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, svsTrail, begIdx);
        var bl1 = InitSafePeriodTotal(BodyLong, o, h, l, c, blTrail - 1, begIdx - 1);
        var bl0 = InitSafePeriodTotal(BodyLong, o, h, l, c, blTrail, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i))
            {
                int prevColor = CandleColor(o, c, i - 1);
                int currColor = CandleColor(o, c, i);
                double svsAvg1 = CandleAverage(ShadowVeryShort, svs1, o, h, l, c, i - 1);
                double svsAvg0 = CandleAverage(ShadowVeryShort, svs0, o, h, l, c, i);

                if (prevColor == -currColor &&
                    RealBody(o, c, i - 1) > CandleAverage(BodyLong, bl1, o, h, l, c, i - 1) &&
                    UpperShadow(o, h, c, i - 1) < svsAvg1 &&
                    LowerShadow(o, l, c, i - 1) < svsAvg1 &&
                    RealBody(o, c, i) > CandleAverage(BodyLong, bl0, o, h, l, c, i) &&
                    UpperShadow(o, h, c, i) < svsAvg0 &&
                    LowerShadow(o, l, c, i) < svsAvg0 &&
                    ((prevColor == -1 && CandleGapUp(h, l, i, i - 1)) ||
                     (prevColor == 1 && CandleGapDown(h, l, i, i - 1))))
                {
                    output[i] = byLength
                        ? (RealBody(o, c, i) > RealBody(o, c, i - 1) ? currColor : prevColor) * 100
                        : currColor * 100;
                }
                else
                {
                    output[i] = 0;
                }
            }
            else
            {
                output[i] = 0;
            }

            svs1.Update(ShadowVeryShort, o, h, l, c, i - 1, svsTrail - 1);
            svs0.Update(ShadowVeryShort, o, h, l, c, i, svsTrail);
            bl1.Update(BodyLong, o, h, l, c, i - 1, blTrail - 1);
            bl0.Update(BodyLong, o, h, l, c, i, blTrail);
            svsTrail++;
            blTrail++;
        }
        return begIdx;
    }

    private static int CdlLadderBottom(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(ShadowVeryShort) + 4;
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int shadowVeryShortTrail = begIdx - AvgPeriod(ShadowVeryShort);
        var shadowVeryShortTotal = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrail - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 4, i) &&
                CandleColor(o, c, i - 4) == -1 &&
                CandleColor(o, c, i - 3) == -1 &&
                CandleColor(o, c, i - 2) == -1 &&
                o[i - 4] > o[i - 3] && o[i - 3] > o[i - 2] &&
                c[i - 4] > c[i - 3] && c[i - 3] > c[i - 2] &&
                CandleColor(o, c, i - 1) == -1 &&
                UpperShadow(o, h, c, i - 1) > CandleAverage(ShadowVeryShort, shadowVeryShortTotal, o, h, l, c, i - 1) &&
                CandleColor(o, c, i) == 1 &&
                o[i] > o[i - 1] &&
                c[i] > h[i - 1])
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            shadowVeryShortTotal.Update(ShadowVeryShort, o, h, l, c, i - 1, shadowVeryShortTrail - 1);
            shadowVeryShortTrail++;
        }
        return begIdx;
    }

    private static int CdlLongLeggedDoji(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyDoji), AvgPeriod(ShadowLong));
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyDojiTrail = begIdx - AvgPeriod(BodyDoji);
        var bodyDojiTotal = InitSafePeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrail, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double shadowAvg = CandleAverage(ShadowLong, 0.0, o, h, l, c, i);
            if (IsBarFinite(o, h, l, c, i) &&
                RealBody(o, c, i) <= CandleAverage(BodyDoji, bodyDojiTotal, o, h, l, c, i) &&
                (LowerShadow(o, l, c, i) > shadowAvg || UpperShadow(o, h, c, i) > shadowAvg))
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyDojiTotal.Update(BodyDoji, o, h, l, c, i, bodyDojiTrail);
            bodyDojiTrail++;
        }
        return begIdx;
    }

    private static int CdlLongLine(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyLong), AvgPeriod(ShadowShort));
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyTrail = begIdx - AvgPeriod(BodyLong);
        int shadowTrail = begIdx - AvgPeriod(ShadowShort);
        var bodyTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyTrail, begIdx);
        var shadowTotal = InitSafePeriodTotal(ShadowShort, o, h, l, c, shadowTrail, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double shadowAvg = CandleAverage(ShadowShort, shadowTotal, o, h, l, c, i);
            if (IsBarFinite(o, h, l, c, i) &&
                RealBody(o, c, i) > CandleAverage(BodyLong, bodyTotal, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) < shadowAvg &&
                LowerShadow(o, l, c, i) < shadowAvg)
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyTotal.Update(BodyLong, o, h, l, c, i, bodyTrail);
            shadowTotal.Update(ShadowShort, o, h, l, c, i, shadowTrail);
            bodyTrail++;
            shadowTrail++;
        }
        return begIdx;
    }

    private static int CdlMarubozu(
        ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyLong), AvgPeriod(ShadowVeryShort));
        int begIdx = first + lookback;
        if (begIdx >= n)
        {
            TaHelpers.FillZero(output, n);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrail = begIdx - AvgPeriod(BodyLong);
        int shadowVeryShortTrail = begIdx - AvgPeriod(ShadowVeryShort);
        var bodyLongTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrail, begIdx);
        var shadowVeryShortTotal = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrail, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double svsAvg = CandleAverage(ShadowVeryShort, shadowVeryShortTotal, o, h, l, c, i);
            if (IsBarFinite(o, h, l, c, i) &&
                RealBody(o, c, i) > CandleAverage(BodyLong, bodyLongTotal, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) < svsAvg &&
                LowerShadow(o, l, c, i) < svsAvg)
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongTotal.Update(BodyLong, o, h, l, c, i, bodyLongTrail);
            shadowVeryShortTotal.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrail);
            bodyLongTrail++;
            shadowVeryShortTrail++;
        }
        return begIdx;
    }
}
