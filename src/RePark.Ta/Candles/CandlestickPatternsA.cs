using static RePark.Ta.CandleCore;
using static RePark.Ta.CandleSettingType;

namespace RePark.Ta;

public static class CandlestickPatternsA
{
    public static void Register(List<TaFunctionDef> list)
    {
        list.Add(Def("CDL2CROWS", Cdl2Crows));
        list.Add(Def("CDL3BLACKCROWS", Cdl3BlackCrows));
        list.Add(Def("CDL3INSIDE", Cdl3Inside));
        list.Add(Def("CDL3LINESTRIKE", Cdl3LineStrike));
        list.Add(Def("CDL3OUTSIDE", Cdl3Outside));
        list.Add(Def("CDL3STARSINSOUTH", Cdl3StarsInSouth));
        list.Add(Def("CDL3WHITESOLDIERS", Cdl3WhiteSoldiers));
        list.Add(DefPenetration("CDLABANDONEDBABY", 0.3, CdlAbandonedBaby));
        list.Add(Def("CDLADVANCEBLOCK", CdlAdvanceBlock));
        list.Add(Def("CDLBELTHOLD", CdlBeltHold));
        list.Add(Def("CDLBREAKAWAY", CdlBreakaway));
        list.Add(Def("CDLCLOSINGMARUBOZU", CdlClosingMarubozu));
        list.Add(Def("CDLCONCEALBABYSWALL", CdlConcealBabySwall));
        list.Add(Def("CDLCOUNTERATTACK", CdlCounterAttack));
        list.Add(DefPenetration("CDLDARKCLOUDCOVER", 0.5, CdlDarkCloudCover));
        list.Add(Def("CDLDOJI", CdlDoji));
        list.Add(Def("CDLDOJISTAR", CdlDojiStar));
        list.Add(Def("CDLDRAGONFLYDOJI", CdlDragonflyDoji));
        list.Add(Def("CDLENGULFING", CdlEngulfing));
        list.Add(DefPenetration("CDLEVENINGDOJISTAR", 0.3, CdlEveningDojiStar));
    }

    // 1. Two Crows
    public static int Cdl2Crows(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(BodyLong) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - 2 - AvgPeriod(BodyLong);
        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 2);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                CandleColor(o, c, i - 2) == 1 &&
                RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
                CandleColor(o, c, i - 1) == -1 &&
                RealBodyGapUp(o, c, i - 1, i - 2) &&
                CandleColor(o, c, i) == -1 &&
                o[i] < o[i - 1] && o[i] > c[i - 1] &&
                c[i] > o[i - 2] && c[i] < c[i - 2])
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i - 2, bodyLongTrailingIdx);
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 2. Three Black Crows
    public static int Cdl3BlackCrows(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(ShadowVeryShort) + 3;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);
        var svsTot2 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 2, begIdx - 2);
        var svsTot1 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1, begIdx - 1);
        var svsTot0 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 3, i) &&
                CandleColor(o, c, i - 3) == 1 &&
                CandleColor(o, c, i - 2) == -1 &&
                LowerShadow(o, l, c, i - 2) < CandleAverage(ShadowVeryShort, svsTot2, o, h, l, c, i - 2) &&
                CandleColor(o, c, i - 1) == -1 &&
                LowerShadow(o, l, c, i - 1) < CandleAverage(ShadowVeryShort, svsTot1, o, h, l, c, i - 1) &&
                CandleColor(o, c, i) == -1 &&
                LowerShadow(o, l, c, i) < CandleAverage(ShadowVeryShort, svsTot0, o, h, l, c, i) &&
                o[i - 1] < o[i - 2] && o[i - 1] > c[i - 2] &&
                o[i] < o[i - 1] && o[i] > c[i - 1] &&
                h[i - 3] > c[i - 2] &&
                c[i - 2] > c[i - 1] &&
                c[i - 1] > c[i])
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            svsTot2.Update(ShadowVeryShort, o, h, l, c, i - 2, shadowVeryShortTrailingIdx - 2);
            svsTot1.Update(ShadowVeryShort, o, h, l, c, i - 1, shadowVeryShortTrailingIdx - 1);
            svsTot0.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrailingIdx);
            shadowVeryShortTrailingIdx++;
        }
        return begIdx;
    }

    // 3. Three Inside Up/Down
    public static int Cdl3Inside(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyShort), AvgPeriod(BodyLong)) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - 2 - AvgPeriod(BodyLong);
        int bodyShortTrailingIdx = begIdx - 1 - AvgPeriod(BodyShort);
        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 2);
        var bodyShortPeriodTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
                RealBody(o, c, i - 1) <= CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i - 1) &&
                Math.Max(c[i - 1], o[i - 1]) < Math.Max(c[i - 2], o[i - 2]) &&
                Math.Min(c[i - 1], o[i - 1]) > Math.Min(c[i - 2], o[i - 2]) &&
                ((CandleColor(o, c, i - 2) == 1 && CandleColor(o, c, i) == -1 && c[i] < o[i - 2]) ||
                 (CandleColor(o, c, i - 2) == -1 && CandleColor(o, c, i) == 1 && c[i] > o[i - 2])))
            {
                output[i] = -CandleColor(o, c, i - 2) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i - 2, bodyLongTrailingIdx);
            bodyShortPeriodTotal.Update(BodyShort, o, h, l, c, i - 1, bodyShortTrailingIdx);
            bodyLongTrailingIdx++;
            bodyShortTrailingIdx++;
        }
        return begIdx;
    }

    // 4. Three-Line Strike
    public static int Cdl3LineStrike(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(Near) + 3;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int nearTrailingIdx = begIdx - AvgPeriod(Near);
        var nearTot3 = InitSafePeriodTotal(Near, o, h, l, c, nearTrailingIdx - 3, begIdx - 3);
        var nearTot2 = InitSafePeriodTotal(Near, o, h, l, c, nearTrailingIdx - 2, begIdx - 2);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 3, i) &&
                CandleColor(o, c, i - 3) == CandleColor(o, c, i - 2) &&
                CandleColor(o, c, i - 2) == CandleColor(o, c, i - 1) &&
                CandleColor(o, c, i) == -CandleColor(o, c, i - 1) &&
                o[i - 2] >= Math.Min(o[i - 3], c[i - 3]) - CandleAverage(Near, nearTot3, o, h, l, c, i - 3) &&
                o[i - 2] <= Math.Max(o[i - 3], c[i - 3]) + CandleAverage(Near, nearTot3, o, h, l, c, i - 3) &&
                o[i - 1] >= Math.Min(o[i - 2], c[i - 2]) - CandleAverage(Near, nearTot2, o, h, l, c, i - 2) &&
                o[i - 1] <= Math.Max(o[i - 2], c[i - 2]) + CandleAverage(Near, nearTot2, o, h, l, c, i - 2) &&
                ((CandleColor(o, c, i - 1) == 1 &&
                  c[i - 1] > c[i - 2] && c[i - 2] > c[i - 3] &&
                  o[i] > c[i - 1] &&
                  c[i] < o[i - 3]) ||
                 (CandleColor(o, c, i - 1) == -1 &&
                  c[i - 1] < c[i - 2] && c[i - 2] < c[i - 3] &&
                  o[i] < c[i - 1] &&
                  c[i] > o[i - 3])))
            {
                output[i] = CandleColor(o, c, i - 1) * 100;
            }
            else
            {
                output[i] = 0;
            }

            nearTot3.Update(Near, o, h, l, c, i - 3, nearTrailingIdx - 3);
            nearTot2.Update(Near, o, h, l, c, i - 2, nearTrailingIdx - 2);
            nearTrailingIdx++;
        }
        return begIdx;
    }

    // 5. Three Outside Up/Down
    public static int Cdl3Outside(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int begIdx = first + 3;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                ((CandleColor(o, c, i - 1) == 1 && CandleColor(o, c, i - 2) == -1 &&
                  c[i - 1] > o[i - 2] && o[i - 1] < c[i - 2] &&
                  c[i] > c[i - 1]) ||
                 (CandleColor(o, c, i - 1) == -1 && CandleColor(o, c, i - 2) == 1 &&
                  o[i - 1] > c[i - 2] && c[i - 1] < o[i - 2] &&
                  c[i] < c[i - 1])))
            {
                output[i] = CandleColor(o, c, i - 1) * 100;
            }
            else
            {
                output[i] = 0;
            }
        }
        return begIdx;
    }

    // 6. Three Stars In The South
    public static int Cdl3StarsInSouth(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(
            Math.Max(AvgPeriod(ShadowVeryShort), AvgPeriod(ShadowLong)),
            Math.Max(AvgPeriod(BodyLong), AvgPeriod(BodyShort))) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);
        int shadowLongTrailingIdx = begIdx - AvgPeriod(ShadowLong);
        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);
        int bodyShortTrailingIdx = begIdx - AvgPeriod(BodyShort);

        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 2, begIdx - 2);
        var shadowLongPeriodTotal = InitSafePeriodTotal(ShadowLong, o, h, l, c, shadowLongTrailingIdx - 2, begIdx - 2);
        var svsTot1 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1, begIdx - 1);
        var svsTot0 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);
        var bodyShortPeriodTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                CandleColor(o, c, i - 2) == -1 &&
                CandleColor(o, c, i - 1) == -1 &&
                CandleColor(o, c, i) == -1 &&
                RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
                LowerShadow(o, l, c, i - 2) > CandleAverage(ShadowLong, shadowLongPeriodTotal, o, h, l, c, i - 2) &&
                RealBody(o, c, i - 1) < RealBody(o, c, i - 2) &&
                o[i - 1] > c[i - 2] && o[i - 1] <= h[i - 2] &&
                l[i - 1] < c[i - 2] &&
                l[i - 1] >= l[i - 2] &&
                LowerShadow(o, l, c, i - 1) > CandleAverage(ShadowVeryShort, svsTot1, o, h, l, c, i - 1) &&
                RealBody(o, c, i) < CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i) &&
                LowerShadow(o, l, c, i) < CandleAverage(ShadowVeryShort, svsTot0, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) < CandleAverage(ShadowVeryShort, svsTot0, o, h, l, c, i) &&
                l[i] > l[i - 1] && h[i] < h[i - 1])
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i - 2, bodyLongTrailingIdx - 2);
            shadowLongPeriodTotal.Update(ShadowLong, o, h, l, c, i - 2, shadowLongTrailingIdx - 2);
            svsTot1.Update(ShadowVeryShort, o, h, l, c, i - 1, shadowVeryShortTrailingIdx - 1);
            svsTot0.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrailingIdx);
            bodyShortPeriodTotal.Update(BodyShort, o, h, l, c, i, bodyShortTrailingIdx);
            bodyLongTrailingIdx++;
            shadowLongTrailingIdx++;
            shadowVeryShortTrailingIdx++;
            bodyShortTrailingIdx++;
        }
        return begIdx;
    }

    // 7. Three Advancing White Soldiers
    public static int Cdl3WhiteSoldiers(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(
            Math.Max(AvgPeriod(ShadowVeryShort), AvgPeriod(BodyShort)),
            Math.Max(AvgPeriod(Far), AvgPeriod(Near))) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);
        int nearTrailingIdx = begIdx - AvgPeriod(Near);
        int farTrailingIdx = begIdx - AvgPeriod(Far);
        int bodyShortTrailingIdx = begIdx - AvgPeriod(BodyShort);

        var svsTot2 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 2, begIdx - 2);
        var svsTot1 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1, begIdx - 1);
        var svsTot0 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);
        var nearTot2 = InitSafePeriodTotal(Near, o, h, l, c, nearTrailingIdx - 2, begIdx - 2);
        var nearTot1 = InitSafePeriodTotal(Near, o, h, l, c, nearTrailingIdx - 1, begIdx - 1);
        var farTot2 = InitSafePeriodTotal(Far, o, h, l, c, farTrailingIdx - 2, begIdx - 2);
        var farTot1 = InitSafePeriodTotal(Far, o, h, l, c, farTrailingIdx - 1, begIdx - 1);
        var bodyShortPeriodTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                CandleColor(o, c, i - 2) == 1 &&
                UpperShadow(o, h, c, i - 2) < CandleAverage(ShadowVeryShort, svsTot2, o, h, l, c, i - 2) &&
                CandleColor(o, c, i - 1) == 1 &&
                UpperShadow(o, h, c, i - 1) < CandleAverage(ShadowVeryShort, svsTot1, o, h, l, c, i - 1) &&
                CandleColor(o, c, i) == 1 &&
                UpperShadow(o, h, c, i) < CandleAverage(ShadowVeryShort, svsTot0, o, h, l, c, i) &&
                c[i] > c[i - 1] && c[i - 1] > c[i - 2] &&
                o[i - 1] > o[i - 2] &&
                o[i - 1] <= c[i - 2] + CandleAverage(Near, nearTot2, o, h, l, c, i - 2) &&
                o[i] > o[i - 1] &&
                o[i] <= c[i - 1] + CandleAverage(Near, nearTot1, o, h, l, c, i - 1) &&
                RealBody(o, c, i - 1) > RealBody(o, c, i - 2) - CandleAverage(Far, farTot2, o, h, l, c, i - 2) &&
                RealBody(o, c, i) > RealBody(o, c, i - 1) - CandleAverage(Far, farTot1, o, h, l, c, i - 1) &&
                RealBody(o, c, i) > CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i))
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            svsTot2.Update(ShadowVeryShort, o, h, l, c, i - 2, shadowVeryShortTrailingIdx - 2);
            svsTot1.Update(ShadowVeryShort, o, h, l, c, i - 1, shadowVeryShortTrailingIdx - 1);
            svsTot0.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrailingIdx);
            farTot2.Update(Far, o, h, l, c, i - 2, farTrailingIdx - 2);
            farTot1.Update(Far, o, h, l, c, i - 1, farTrailingIdx - 1);
            nearTot2.Update(Near, o, h, l, c, i - 2, nearTrailingIdx - 2);
            nearTot1.Update(Near, o, h, l, c, i - 1, nearTrailingIdx - 1);
            bodyShortPeriodTotal.Update(BodyShort, o, h, l, c, i, bodyShortTrailingIdx);
            shadowVeryShortTrailingIdx++;
            nearTrailingIdx++;
            farTrailingIdx++;
            bodyShortTrailingIdx++;
        }
        return begIdx;
    }

    // 8. Abandoned Baby
    public static int CdlAbandonedBaby(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        double penetration,
        Span<int> output)
    {
        TaHelpers.ValidateRange(penetration, 0.0, 1e9, "penetration");
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(Math.Max(AvgPeriod(BodyDoji), AvgPeriod(BodyLong)), AvgPeriod(BodyShort)) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - 2 - AvgPeriod(BodyLong);
        int bodyDojiTrailingIdx = begIdx - 1 - AvgPeriod(BodyDoji);
        int bodyShortTrailingIdx = begIdx - AvgPeriod(BodyShort);

        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 2);
        var bodyDojiPeriodTotal = InitSafePeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx - 1);
        var bodyShortPeriodTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
                RealBody(o, c, i - 1) <= CandleAverage(BodyDoji, bodyDojiPeriodTotal, o, h, l, c, i - 1) &&
                RealBody(o, c, i) > CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i) &&
                ((CandleColor(o, c, i - 2) == 1 &&
                  CandleColor(o, c, i) == -1 &&
                  c[i] < c[i - 2] - RealBody(o, c, i - 2) * penetration &&
                  CandleGapUp(h, l, i - 1, i - 2) &&
                  CandleGapDown(h, l, i, i - 1)) ||
                 (CandleColor(o, c, i - 2) == -1 &&
                  CandleColor(o, c, i) == 1 &&
                  c[i] > c[i - 2] + RealBody(o, c, i - 2) * penetration &&
                  CandleGapDown(h, l, i - 1, i - 2) &&
                  CandleGapUp(h, l, i, i - 1))))
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i - 2, bodyLongTrailingIdx);
            bodyDojiPeriodTotal.Update(BodyDoji, o, h, l, c, i - 1, bodyDojiTrailingIdx);
            bodyShortPeriodTotal.Update(BodyShort, o, h, l, c, i, bodyShortTrailingIdx);
            bodyLongTrailingIdx++;
            bodyDojiTrailingIdx++;
            bodyShortTrailingIdx++;
        }
        return begIdx;
    }

    // 9. Advance Block
    public static int CdlAdvanceBlock(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(
            Math.Max(
                Math.Max(AvgPeriod(ShadowLong), AvgPeriod(ShadowShort)),
                Math.Max(AvgPeriod(Far), AvgPeriod(Near))),
            AvgPeriod(BodyLong)) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int shadowShortTrailingIdx = begIdx - AvgPeriod(ShadowShort);
        int shadowLongTrailingIdx = begIdx - AvgPeriod(ShadowLong);
        int nearTrailingIdx = begIdx - AvgPeriod(Near);
        int farTrailingIdx = begIdx - AvgPeriod(Far);
        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);

        var ssTot2 = InitSafePeriodTotal(ShadowShort, o, h, l, c, shadowShortTrailingIdx - 2, begIdx - 2);
        var ssTot1 = InitSafePeriodTotal(ShadowShort, o, h, l, c, shadowShortTrailingIdx - 1, begIdx - 1);
        var ssTot0 = InitSafePeriodTotal(ShadowShort, o, h, l, c, shadowShortTrailingIdx, begIdx);
        var slTot0 = InitSafePeriodTotal(ShadowLong, o, h, l, c, shadowLongTrailingIdx, begIdx);
        var nearTot2 = InitSafePeriodTotal(Near, o, h, l, c, nearTrailingIdx - 2, begIdx - 2);
        var nearTot1 = InitSafePeriodTotal(Near, o, h, l, c, nearTrailingIdx - 1, begIdx - 1);
        var farTot2 = InitSafePeriodTotal(Far, o, h, l, c, farTrailingIdx - 2, begIdx - 2);
        var farTot1 = InitSafePeriodTotal(Far, o, h, l, c, farTrailingIdx - 1, begIdx - 1);
        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 2, begIdx - 2);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                CandleColor(o, c, i - 2) == 1 &&
                CandleColor(o, c, i - 1) == 1 &&
                CandleColor(o, c, i) == 1 &&
                c[i] > c[i - 1] && c[i - 1] > c[i - 2] &&
                o[i - 1] > o[i - 2] &&
                o[i - 1] <= c[i - 2] + CandleAverage(Near, nearTot2, o, h, l, c, i - 2) &&
                o[i] > o[i - 1] &&
                o[i] <= c[i - 1] + CandleAverage(Near, nearTot1, o, h, l, c, i - 1) &&
                RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
                UpperShadow(o, h, c, i - 2) < CandleAverage(ShadowShort, ssTot2, o, h, l, c, i - 2) &&
                ((RealBody(o, c, i - 1) < RealBody(o, c, i - 2) - CandleAverage(Far, farTot2, o, h, l, c, i - 2) &&
                  RealBody(o, c, i) < RealBody(o, c, i - 1) + CandleAverage(Near, nearTot1, o, h, l, c, i - 1)) ||
                 (RealBody(o, c, i) < RealBody(o, c, i - 1) - CandleAverage(Far, farTot1, o, h, l, c, i - 1)) ||
                 (RealBody(o, c, i) < RealBody(o, c, i - 1) &&
                  RealBody(o, c, i - 1) < RealBody(o, c, i - 2) &&
                  (UpperShadow(o, h, c, i) > CandleAverage(ShadowShort, ssTot0, o, h, l, c, i) ||
                   UpperShadow(o, h, c, i - 1) > CandleAverage(ShadowShort, ssTot1, o, h, l, c, i - 1))) ||
                 (RealBody(o, c, i) < RealBody(o, c, i - 1) &&
                  UpperShadow(o, h, c, i) > CandleAverage(ShadowLong, slTot0, o, h, l, c, i))))
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            ssTot2.Update(ShadowShort, o, h, l, c, i - 2, shadowShortTrailingIdx - 2);
            ssTot1.Update(ShadowShort, o, h, l, c, i - 1, shadowShortTrailingIdx - 1);
            ssTot0.Update(ShadowShort, o, h, l, c, i, shadowShortTrailingIdx);
            slTot0.Update(ShadowLong, o, h, l, c, i, shadowLongTrailingIdx);
            farTot2.Update(Far, o, h, l, c, i - 2, farTrailingIdx - 2);
            farTot1.Update(Far, o, h, l, c, i - 1, farTrailingIdx - 1);
            nearTot2.Update(Near, o, h, l, c, i - 2, nearTrailingIdx - 2);
            nearTot1.Update(Near, o, h, l, c, i - 1, nearTrailingIdx - 1);
            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i - 2, bodyLongTrailingIdx - 2);
            shadowShortTrailingIdx++;
            shadowLongTrailingIdx++;
            nearTrailingIdx++;
            farTrailingIdx++;
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 10. Belt-hold
    public static int CdlBeltHold(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyLong), AvgPeriod(ShadowVeryShort));
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);
        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);
        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx);
        var shadowVeryShortPeriodTotal = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (IsBarFinite(o, h, l, c, i) &&
                RealBody(o, c, i) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i) &&
                ((CandleColor(o, c, i) == 1 &&
                  LowerShadow(o, l, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i)) ||
                 (CandleColor(o, c, i) == -1 &&
                  UpperShadow(o, h, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i))))
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i, bodyLongTrailingIdx);
            shadowVeryShortPeriodTotal.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrailingIdx);
            bodyLongTrailingIdx++;
            shadowVeryShortTrailingIdx++;
        }
        return begIdx;
    }

    // 11. Breakaway
    public static int CdlBreakaway(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(BodyLong) + 4;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);
        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 4, begIdx - 4);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 4, i) &&
                RealBody(o, c, i - 4) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 4) &&
                CandleColor(o, c, i - 4) == CandleColor(o, c, i - 3) &&
                CandleColor(o, c, i - 3) == CandleColor(o, c, i - 1) &&
                CandleColor(o, c, i - 1) == -CandleColor(o, c, i) &&
                ((CandleColor(o, c, i - 4) == -1 &&
                  RealBodyGapDown(o, c, i - 3, i - 4) &&
                  h[i - 2] < h[i - 3] && l[i - 2] < l[i - 3] &&
                  h[i - 1] < h[i - 2] && l[i - 1] < l[i - 2] &&
                  c[i] > o[i - 3] && c[i] < c[i - 4]) ||
                 (CandleColor(o, c, i - 4) == 1 &&
                  RealBodyGapUp(o, c, i - 3, i - 4) &&
                  h[i - 2] > h[i - 3] && l[i - 2] > l[i - 3] &&
                  h[i - 1] > h[i - 2] && l[i - 1] > l[i - 2] &&
                  c[i] < o[i - 3] && c[i] > c[i - 4])))
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i - 4, bodyLongTrailingIdx - 4);
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 12. Closing Marubozu
    public static int CdlClosingMarubozu(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyLong), AvgPeriod(ShadowVeryShort));
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);
        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);
        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx);
        var shadowVeryShortPeriodTotal = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (IsBarFinite(o, h, l, c, i) &&
                RealBody(o, c, i) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i) &&
                ((CandleColor(o, c, i) == 1 &&
                  UpperShadow(o, h, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i)) ||
                 (CandleColor(o, c, i) == -1 &&
                  LowerShadow(o, l, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i))))
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i, bodyLongTrailingIdx);
            shadowVeryShortPeriodTotal.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrailingIdx);
            bodyLongTrailingIdx++;
            shadowVeryShortTrailingIdx++;
        }
        return begIdx;
    }

    // 13. Concealing Baby Swallow
    public static int CdlConcealBabySwall(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(ShadowVeryShort) + 3;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);
        var svsTot3 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 3, begIdx - 3);
        var svsTot2 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 2, begIdx - 2);
        var svsTot1 = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 3, i) &&
                CandleColor(o, c, i - 3) == -1 &&
                CandleColor(o, c, i - 2) == -1 &&
                CandleColor(o, c, i - 1) == -1 &&
                CandleColor(o, c, i) == -1 &&
                LowerShadow(o, l, c, i - 3) < CandleAverage(ShadowVeryShort, svsTot3, o, h, l, c, i - 3) &&
                UpperShadow(o, h, c, i - 3) < CandleAverage(ShadowVeryShort, svsTot3, o, h, l, c, i - 3) &&
                LowerShadow(o, l, c, i - 2) < CandleAverage(ShadowVeryShort, svsTot2, o, h, l, c, i - 2) &&
                UpperShadow(o, h, c, i - 2) < CandleAverage(ShadowVeryShort, svsTot2, o, h, l, c, i - 2) &&
                RealBodyGapDown(o, c, i - 1, i - 2) &&
                UpperShadow(o, h, c, i - 1) > CandleAverage(ShadowVeryShort, svsTot1, o, h, l, c, i - 1) &&
                h[i - 1] > c[i - 2] &&
                h[i] > h[i - 1] && l[i] < l[i - 1])
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            svsTot3.Update(ShadowVeryShort, o, h, l, c, i - 3, shadowVeryShortTrailingIdx - 3);
            svsTot2.Update(ShadowVeryShort, o, h, l, c, i - 2, shadowVeryShortTrailingIdx - 2);
            svsTot1.Update(ShadowVeryShort, o, h, l, c, i - 1, shadowVeryShortTrailingIdx - 1);
            shadowVeryShortTrailingIdx++;
        }
        return begIdx;
    }

    // 14. Counterattack
    public static int CdlCounterAttack(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(Equal), AvgPeriod(BodyLong)) + 1;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int equalTrailingIdx = begIdx - AvgPeriod(Equal);
        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);

        var equalPeriodTotal = InitSafePeriodTotal(Equal, o, h, l, c, equalTrailingIdx - 1, begIdx - 1);
        var bodyLongTot1 = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1, begIdx - 1);
        var bodyLongTot0 = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                CandleColor(o, c, i - 1) == -CandleColor(o, c, i) &&
                RealBody(o, c, i - 1) > CandleAverage(BodyLong, bodyLongTot1, o, h, l, c, i - 1) &&
                RealBody(o, c, i) > CandleAverage(BodyLong, bodyLongTot0, o, h, l, c, i) &&
                c[i] <= c[i - 1] + CandleAverage(Equal, equalPeriodTotal, o, h, l, c, i - 1) &&
                c[i] >= c[i - 1] - CandleAverage(Equal, equalPeriodTotal, o, h, l, c, i - 1))
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            equalPeriodTotal.Update(Equal, o, h, l, c, i - 1, equalTrailingIdx - 1);
            bodyLongTot1.Update(BodyLong, o, h, l, c, i - 1, bodyLongTrailingIdx - 1);
            bodyLongTot0.Update(BodyLong, o, h, l, c, i, bodyLongTrailingIdx);
            equalTrailingIdx++;
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 15. Dark Cloud Cover
    public static int CdlDarkCloudCover(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        double penetration,
        Span<int> output)
    {
        TaHelpers.ValidateRange(penetration, 0.0, 1e9, "penetration");
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(BodyLong) + 1;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);
        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                CandleColor(o, c, i - 1) == 1 &&
                RealBody(o, c, i - 1) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 1) &&
                CandleColor(o, c, i) == -1 &&
                o[i] > h[i - 1] &&
                c[i] > o[i - 1] &&
                c[i] < c[i - 1] - RealBody(o, c, i - 1) * penetration)
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i - 1, bodyLongTrailingIdx - 1);
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 16. Doji
    public static int CdlDoji(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(BodyDoji);
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyDojiTrailingIdx = begIdx - AvgPeriod(BodyDoji);
        var bodyDojiPeriodTotal = InitSafePeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            output[i] = IsBarFinite(o, h, l, c, i) &&
                RealBody(o, c, i) <= CandleAverage(BodyDoji, bodyDojiPeriodTotal, o, h, l, c, i)
                ? 100
                : 0;

            bodyDojiPeriodTotal.Update(BodyDoji, o, h, l, c, i, bodyDojiTrailingIdx);
            bodyDojiTrailingIdx++;
        }
        return begIdx;
    }

    // 17. Doji Star
    public static int CdlDojiStar(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyDoji), AvgPeriod(BodyLong)) + 1;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - 1 - AvgPeriod(BodyLong);
        int bodyDojiTrailingIdx = begIdx - AvgPeriod(BodyDoji);
        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 1);
        var bodyDojiPeriodTotal = InitSafePeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                RealBody(o, c, i - 1) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 1) &&
                RealBody(o, c, i) <= CandleAverage(BodyDoji, bodyDojiPeriodTotal, o, h, l, c, i) &&
                ((CandleColor(o, c, i - 1) == 1 && RealBodyGapUp(o, c, i, i - 1)) ||
                 (CandleColor(o, c, i - 1) == -1 && RealBodyGapDown(o, c, i, i - 1))))
            {
                output[i] = -CandleColor(o, c, i - 1) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i - 1, bodyLongTrailingIdx);
            bodyDojiPeriodTotal.Update(BodyDoji, o, h, l, c, i, bodyDojiTrailingIdx);
            bodyLongTrailingIdx++;
            bodyDojiTrailingIdx++;
        }
        return begIdx;
    }

    // 18. Dragonfly Doji
    public static int CdlDragonflyDoji(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyDoji), AvgPeriod(ShadowVeryShort));
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyDojiTrailingIdx = begIdx - AvgPeriod(BodyDoji);
        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);
        var bodyDojiPeriodTotal = InitSafePeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx);
        var shadowVeryShortPeriodTotal = InitSafePeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (IsBarFinite(o, h, l, c, i) &&
                RealBody(o, c, i) <= CandleAverage(BodyDoji, bodyDojiPeriodTotal, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i) &&
                LowerShadow(o, l, c, i) > CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i))
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyDojiPeriodTotal.Update(BodyDoji, o, h, l, c, i, bodyDojiTrailingIdx);
            shadowVeryShortPeriodTotal.Update(ShadowVeryShort, o, h, l, c, i, shadowVeryShortTrailingIdx);
            bodyDojiTrailingIdx++;
            shadowVeryShortTrailingIdx++;
        }
        return begIdx;
    }

    // 19. Engulfing Pattern
    public static int CdlEngulfing(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int begIdx = first + 2;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 1, i) &&
                ((CandleColor(o, c, i) == 1 && CandleColor(o, c, i - 1) == -1 &&
                  ((c[i] >= o[i - 1] && o[i] < c[i - 1]) ||
                   (c[i] > o[i - 1] && o[i] <= c[i - 1]))) ||
                 (CandleColor(o, c, i) == -1 && CandleColor(o, c, i - 1) == 1 &&
                  ((o[i] >= c[i - 1] && c[i] < o[i - 1]) ||
                   (o[i] > c[i - 1] && c[i] <= o[i - 1])))))
            {
                output[i] = o[i] != c[i - 1] && c[i] != o[i - 1]
                    ? CandleColor(o, c, i) * 100
                    : CandleColor(o, c, i) * 80;
            }
            else
            {
                output[i] = 0;
            }
        }
        return begIdx;
    }

    // 20. Evening Doji Star
    public static int CdlEveningDojiStar(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        double penetration,
        Span<int> output)
    {
        TaHelpers.ValidateRange(penetration, 0.0, 1e9, "penetration");
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(Math.Max(AvgPeriod(BodyDoji), AvgPeriod(BodyLong)), AvgPeriod(BodyShort)) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - 2 - AvgPeriod(BodyLong);
        int bodyDojiTrailingIdx = begIdx - 1 - AvgPeriod(BodyDoji);
        int bodyShortTrailingIdx = begIdx - AvgPeriod(BodyShort);

        var bodyLongPeriodTotal = InitSafePeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 2);
        var bodyDojiPeriodTotal = InitSafePeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx - 1);
        var bodyShortPeriodTotal = InitSafePeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (AreBarsFinite(o, h, l, c, i - 2, i) &&
                RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
                CandleColor(o, c, i - 2) == 1 &&
                RealBody(o, c, i - 1) <= CandleAverage(BodyDoji, bodyDojiPeriodTotal, o, h, l, c, i - 1) &&
                RealBodyGapUp(o, c, i - 1, i - 2) &&
                RealBody(o, c, i) > CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i) &&
                CandleColor(o, c, i) == -1 &&
                c[i] < c[i - 2] - RealBody(o, c, i - 2) * penetration)
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal.Update(BodyLong, o, h, l, c, i - 2, bodyLongTrailingIdx);
            bodyDojiPeriodTotal.Update(BodyDoji, o, h, l, c, i - 1, bodyDojiTrailingIdx);
            bodyShortPeriodTotal.Update(BodyShort, o, h, l, c, i, bodyShortTrailingIdx);
            bodyLongTrailingIdx++;
            bodyDojiTrailingIdx++;
            bodyShortTrailingIdx++;
        }
        return begIdx;
    }
}
