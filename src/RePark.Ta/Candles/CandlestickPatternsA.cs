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
        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 2);

        for (int i = begIdx; i < n; i++)
        {
            if (CandleColor(o, c, i - 2) == 1 &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 2)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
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
        double svsTot2 = 0.0, svsTot1 = 0.0, svsTot0 = 0.0;
        for (int j = shadowVeryShortTrailingIdx; j < begIdx; j++)
        {
            svsTot2 += CandleRange(ShadowVeryShort, o, h, l, c, j - 2);
            svsTot1 += CandleRange(ShadowVeryShort, o, h, l, c, j - 1);
            svsTot0 += CandleRange(ShadowVeryShort, o, h, l, c, j);
        }

        for (int i = begIdx; i < n; i++)
        {
            if (CandleColor(o, c, i - 3) == 1 &&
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

            svsTot2 += CandleRange(ShadowVeryShort, o, h, l, c, i - 2)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 2);
            svsTot1 += CandleRange(ShadowVeryShort, o, h, l, c, i - 1)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1);
            svsTot0 += CandleRange(ShadowVeryShort, o, h, l, c, i)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx);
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
        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 2);
        double bodyShortPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 2)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            bodyShortPeriodTotal += CandleRange(BodyShort, o, h, l, c, i - 1)
                                  - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx);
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
        double nearTot3 = 0.0, nearTot2 = 0.0;
        for (int j = nearTrailingIdx; j < begIdx; j++)
        {
            nearTot3 += CandleRange(Near, o, h, l, c, j - 3);
            nearTot2 += CandleRange(Near, o, h, l, c, j - 2);
        }

        for (int i = begIdx; i < n; i++)
        {
            if (CandleColor(o, c, i - 3) == CandleColor(o, c, i - 2) &&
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

            nearTot3 += CandleRange(Near, o, h, l, c, i - 3)
                      - CandleRange(Near, o, h, l, c, nearTrailingIdx - 3);
            nearTot2 += CandleRange(Near, o, h, l, c, i - 2)
                      - CandleRange(Near, o, h, l, c, nearTrailingIdx - 2);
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
            if ((CandleColor(o, c, i - 1) == 1 && CandleColor(o, c, i - 2) == -1 &&
                 c[i - 1] > o[i - 2] && o[i - 1] < c[i - 2] &&
                 c[i] > c[i - 1]) ||
                (CandleColor(o, c, i - 1) == -1 && CandleColor(o, c, i - 2) == 1 &&
                 o[i - 1] > c[i - 2] && c[i - 1] < o[i - 2] &&
                 c[i] < c[i - 1]))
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

        double bodyLongPeriodTotal = 0.0;
        for (int j = bodyLongTrailingIdx; j < begIdx; j++)
            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, j - 2);

        double shadowLongPeriodTotal = 0.0;
        for (int j = shadowLongTrailingIdx; j < begIdx; j++)
            shadowLongPeriodTotal += CandleRange(ShadowLong, o, h, l, c, j - 2);

        double svsTot1 = 0.0, svsTot0 = 0.0;
        for (int j = shadowVeryShortTrailingIdx; j < begIdx; j++)
        {
            svsTot1 += CandleRange(ShadowVeryShort, o, h, l, c, j - 1);
            svsTot0 += CandleRange(ShadowVeryShort, o, h, l, c, j);
        }

        double bodyShortPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (CandleColor(o, c, i - 2) == -1 &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 2)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 2);
            shadowLongPeriodTotal += CandleRange(ShadowLong, o, h, l, c, i - 2)
                                   - CandleRange(ShadowLong, o, h, l, c, shadowLongTrailingIdx - 2);
            svsTot1 += CandleRange(ShadowVeryShort, o, h, l, c, i - 1)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1);
            svsTot0 += CandleRange(ShadowVeryShort, o, h, l, c, i)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx);
            bodyShortPeriodTotal += CandleRange(BodyShort, o, h, l, c, i)
                                  - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx);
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

        double svsTot2 = 0.0, svsTot1 = 0.0, svsTot0 = 0.0;
        for (int j = shadowVeryShortTrailingIdx; j < begIdx; j++)
        {
            svsTot2 += CandleRange(ShadowVeryShort, o, h, l, c, j - 2);
            svsTot1 += CandleRange(ShadowVeryShort, o, h, l, c, j - 1);
            svsTot0 += CandleRange(ShadowVeryShort, o, h, l, c, j);
        }

        double nearTot2 = 0.0, nearTot1 = 0.0;
        for (int j = nearTrailingIdx; j < begIdx; j++)
        {
            nearTot2 += CandleRange(Near, o, h, l, c, j - 2);
            nearTot1 += CandleRange(Near, o, h, l, c, j - 1);
        }

        double farTot2 = 0.0, farTot1 = 0.0;
        for (int j = farTrailingIdx; j < begIdx; j++)
        {
            farTot2 += CandleRange(Far, o, h, l, c, j - 2);
            farTot1 += CandleRange(Far, o, h, l, c, j - 1);
        }

        double bodyShortPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (CandleColor(o, c, i - 2) == 1 &&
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

            svsTot2 += CandleRange(ShadowVeryShort, o, h, l, c, i - 2)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 2);
            svsTot1 += CandleRange(ShadowVeryShort, o, h, l, c, i - 1)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1);
            svsTot0 += CandleRange(ShadowVeryShort, o, h, l, c, i)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx);
            farTot2 += CandleRange(Far, o, h, l, c, i - 2) - CandleRange(Far, o, h, l, c, farTrailingIdx - 2);
            farTot1 += CandleRange(Far, o, h, l, c, i - 1) - CandleRange(Far, o, h, l, c, farTrailingIdx - 1);
            nearTot2 += CandleRange(Near, o, h, l, c, i - 2) - CandleRange(Near, o, h, l, c, nearTrailingIdx - 2);
            nearTot1 += CandleRange(Near, o, h, l, c, i - 1) - CandleRange(Near, o, h, l, c, nearTrailingIdx - 1);
            bodyShortPeriodTotal += CandleRange(BodyShort, o, h, l, c, i)
                                  - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx);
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

        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 2);
        double bodyDojiPeriodTotal = InitPeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx - 1);
        double bodyShortPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 2)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            bodyDojiPeriodTotal += CandleRange(BodyDoji, o, h, l, c, i - 1)
                                 - CandleRange(BodyDoji, o, h, l, c, bodyDojiTrailingIdx);
            bodyShortPeriodTotal += CandleRange(BodyShort, o, h, l, c, i)
                                  - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx);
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

        double ssTot2 = 0.0, ssTot1 = 0.0, ssTot0 = 0.0;
        for (int j = shadowShortTrailingIdx; j < begIdx; j++)
        {
            ssTot2 += CandleRange(ShadowShort, o, h, l, c, j - 2);
            ssTot1 += CandleRange(ShadowShort, o, h, l, c, j - 1);
            ssTot0 += CandleRange(ShadowShort, o, h, l, c, j);
        }

        double slTot0 = 0.0;
        for (int j = shadowLongTrailingIdx; j < begIdx; j++)
            slTot0 += CandleRange(ShadowLong, o, h, l, c, j);

        double nearTot2 = 0.0, nearTot1 = 0.0;
        for (int j = nearTrailingIdx; j < begIdx; j++)
        {
            nearTot2 += CandleRange(Near, o, h, l, c, j - 2);
            nearTot1 += CandleRange(Near, o, h, l, c, j - 1);
        }

        double farTot2 = 0.0, farTot1 = 0.0;
        for (int j = farTrailingIdx; j < begIdx; j++)
        {
            farTot2 += CandleRange(Far, o, h, l, c, j - 2);
            farTot1 += CandleRange(Far, o, h, l, c, j - 1);
        }

        double bodyLongPeriodTotal = 0.0;
        for (int j = bodyLongTrailingIdx; j < begIdx; j++)
            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, j - 2);

        for (int i = begIdx; i < n; i++)
        {
            if (CandleColor(o, c, i - 2) == 1 &&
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

            ssTot2 += CandleRange(ShadowShort, o, h, l, c, i - 2)
                    - CandleRange(ShadowShort, o, h, l, c, shadowShortTrailingIdx - 2);
            ssTot1 += CandleRange(ShadowShort, o, h, l, c, i - 1)
                    - CandleRange(ShadowShort, o, h, l, c, shadowShortTrailingIdx - 1);
            ssTot0 += CandleRange(ShadowShort, o, h, l, c, i)
                    - CandleRange(ShadowShort, o, h, l, c, shadowShortTrailingIdx);
            slTot0 += CandleRange(ShadowLong, o, h, l, c, i)
                    - CandleRange(ShadowLong, o, h, l, c, shadowLongTrailingIdx);
            farTot2 += CandleRange(Far, o, h, l, c, i - 2) - CandleRange(Far, o, h, l, c, farTrailingIdx - 2);
            farTot1 += CandleRange(Far, o, h, l, c, i - 1) - CandleRange(Far, o, h, l, c, farTrailingIdx - 1);
            nearTot2 += CandleRange(Near, o, h, l, c, i - 2) - CandleRange(Near, o, h, l, c, nearTrailingIdx - 2);
            nearTot1 += CandleRange(Near, o, h, l, c, i - 1) - CandleRange(Near, o, h, l, c, nearTrailingIdx - 1);
            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 2)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 2);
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
        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx);
        double shadowVeryShortPeriodTotal = InitPeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i) &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            shadowVeryShortPeriodTotal += CandleRange(ShadowVeryShort, o, h, l, c, i)
                                        - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx);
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
        double bodyLongPeriodTotal = 0.0;
        for (int j = bodyLongTrailingIdx; j < begIdx; j++)
            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, j - 4);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i - 4) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 4) &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 4)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 4);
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
        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx);
        double shadowVeryShortPeriodTotal = InitPeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i) &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            shadowVeryShortPeriodTotal += CandleRange(ShadowVeryShort, o, h, l, c, i)
                                        - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx);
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
        double svsTot3 = 0.0, svsTot2 = 0.0, svsTot1 = 0.0;
        for (int j = shadowVeryShortTrailingIdx; j < begIdx; j++)
        {
            svsTot3 += CandleRange(ShadowVeryShort, o, h, l, c, j - 3);
            svsTot2 += CandleRange(ShadowVeryShort, o, h, l, c, j - 2);
            svsTot1 += CandleRange(ShadowVeryShort, o, h, l, c, j - 1);
        }

        for (int i = begIdx; i < n; i++)
        {
            if (CandleColor(o, c, i - 3) == -1 &&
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

            svsTot3 += CandleRange(ShadowVeryShort, o, h, l, c, i - 3)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 3);
            svsTot2 += CandleRange(ShadowVeryShort, o, h, l, c, i - 2)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 2);
            svsTot1 += CandleRange(ShadowVeryShort, o, h, l, c, i - 1)
                     - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1);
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

        double equalPeriodTotal = 0.0;
        for (int j = equalTrailingIdx; j < begIdx; j++)
            equalPeriodTotal += CandleRange(Equal, o, h, l, c, j - 1);

        double bodyLongTot1 = 0.0, bodyLongTot0 = 0.0;
        for (int j = bodyLongTrailingIdx; j < begIdx; j++)
        {
            bodyLongTot1 += CandleRange(BodyLong, o, h, l, c, j - 1);
            bodyLongTot0 += CandleRange(BodyLong, o, h, l, c, j);
        }

        for (int i = begIdx; i < n; i++)
        {
            if (CandleColor(o, c, i - 1) == -CandleColor(o, c, i) &&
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

            equalPeriodTotal += CandleRange(Equal, o, h, l, c, i - 1)
                              - CandleRange(Equal, o, h, l, c, equalTrailingIdx - 1);
            bodyLongTot1 += CandleRange(BodyLong, o, h, l, c, i - 1)
                          - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1);
            bodyLongTot0 += CandleRange(BodyLong, o, h, l, c, i)
                          - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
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
        double bodyLongPeriodTotal = 0.0;
        for (int j = bodyLongTrailingIdx; j < begIdx; j++)
            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, j - 1);

        for (int i = begIdx; i < n; i++)
        {
            if (CandleColor(o, c, i - 1) == 1 &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 1)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1);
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
        double bodyDojiPeriodTotal = InitPeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            output[i] = RealBody(o, c, i) <= CandleAverage(BodyDoji, bodyDojiPeriodTotal, o, h, l, c, i)
                ? 100
                : 0;

            bodyDojiPeriodTotal += CandleRange(BodyDoji, o, h, l, c, i)
                                 - CandleRange(BodyDoji, o, h, l, c, bodyDojiTrailingIdx);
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
        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 1);
        double bodyDojiPeriodTotal = InitPeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i - 1) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 1) &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 1)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            bodyDojiPeriodTotal += CandleRange(BodyDoji, o, h, l, c, i)
                                 - CandleRange(BodyDoji, o, h, l, c, bodyDojiTrailingIdx);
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
        double bodyDojiPeriodTotal = InitPeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx);
        double shadowVeryShortPeriodTotal = InitPeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i) <= CandleAverage(BodyDoji, bodyDojiPeriodTotal, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i) &&
                LowerShadow(o, l, c, i) > CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i))
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyDojiPeriodTotal += CandleRange(BodyDoji, o, h, l, c, i)
                                 - CandleRange(BodyDoji, o, h, l, c, bodyDojiTrailingIdx);
            shadowVeryShortPeriodTotal += CandleRange(ShadowVeryShort, o, h, l, c, i)
                                        - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx);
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
            if ((CandleColor(o, c, i) == 1 && CandleColor(o, c, i - 1) == -1 &&
                 ((c[i] >= o[i - 1] && o[i] < c[i - 1]) ||
                  (c[i] > o[i - 1] && o[i] <= c[i - 1]))) ||
                (CandleColor(o, c, i) == -1 && CandleColor(o, c, i - 1) == 1 &&
                 ((o[i] >= c[i - 1] && c[i] < o[i - 1]) ||
                  (o[i] > c[i - 1] && c[i] <= o[i - 1]))))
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

        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 2);
        double bodyDojiPeriodTotal = InitPeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx - 1);
        double bodyShortPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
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

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 2)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            bodyDojiPeriodTotal += CandleRange(BodyDoji, o, h, l, c, i - 1)
                                 - CandleRange(BodyDoji, o, h, l, c, bodyDojiTrailingIdx);
            bodyShortPeriodTotal += CandleRange(BodyShort, o, h, l, c, i)
                                  - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx);
            bodyLongTrailingIdx++;
            bodyDojiTrailingIdx++;
            bodyShortTrailingIdx++;
        }
        return begIdx;
    }
}
