using static RePark.Ta.CandleCore;
using static RePark.Ta.CandleSettingType;

namespace RePark.Ta;

public static class CandlestickPatternsC
{
    public static void Register(List<TaFunctionDef> list)
    {
        list.Add(Def("CDLMATCHINGLOW", CdlMatchingLow));
        list.Add(DefPenetration("CDLMATHOLD", 0.5, CdlMatHold));
        list.Add(DefPenetration("CDLMORNINGDOJISTAR", 0.3, CdlMorningDojiStar));
        list.Add(DefPenetration("CDLMORNINGSTAR", 0.3, CdlMorningStar));
        list.Add(Def("CDLONNECK", CdlOnNeck));
        list.Add(Def("CDLPIERCING", CdlPiercing));
        list.Add(Def("CDLRICKSHAWMAN", CdlRickshawMan));
        list.Add(Def("CDLRISEFALL3METHODS", CdlRiseFall3Methods));
        list.Add(Def("CDLSEPARATINGLINES", CdlSeparatingLines));
        list.Add(Def("CDLSHOOTINGSTAR", CdlShootingStar));
        list.Add(Def("CDLSHORTLINE", CdlShortLine));
        list.Add(Def("CDLSPINNINGTOP", CdlSpinningTop));
        list.Add(Def("CDLSTALLEDPATTERN", CdlStalledPattern));
        list.Add(Def("CDLSTICKSANDWICH", CdlStickSandwich));
        list.Add(Def("CDLTAKURI", CdlTakuri));
        list.Add(Def("CDLTASUKIGAP", CdlTasukiGap));
        list.Add(Def("CDLTHRUSTING", CdlThrusting));
        list.Add(Def("CDLTRISTAR", CdlTriStar));
        list.Add(Def("CDLUNIQUE3RIVER", CdlUnique3River));
        list.Add(Def("CDLUPSIDEGAP2CROWS", CdlUpsideGap2Crows));
        list.Add(Def("CDLXSIDEGAP3METHODS", CdlXSideGap3Methods));
    }

    // 41. Matching Low
    public static int CdlMatchingLow(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(Equal) + 1;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int equalTrailingIdx = begIdx - AvgPeriod(Equal);
        double equalPeriodTotal = InitPeriodTotal(Equal, o, h, l, c, equalTrailingIdx - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            double equalAvg = CandleAverage(Equal, equalPeriodTotal, o, h, l, c, i - 1);
            if (CandleColor(o, c, i - 1) == -1 &&
                CandleColor(o, c, i) == -1 &&
                c[i] <= c[i - 1] + equalAvg &&
                c[i] >= c[i - 1] - equalAvg)
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            equalPeriodTotal += CandleRange(Equal, o, h, l, c, i - 1)
                              - CandleRange(Equal, o, h, l, c, equalTrailingIdx - 1);
            equalTrailingIdx++;
        }
        return begIdx;
    }

    // 42. Mat Hold
    public static int CdlMatHold(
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
        int lookback = Math.Max(AvgPeriod(BodyShort), AvgPeriod(BodyLong)) + 4;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyShortTrailingIdx = begIdx - AvgPeriod(BodyShort);
        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);

        double bodyTot4 = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 4, begIdx - 4);
        double bodyTot3 = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx - 3, begIdx - 3);
        double bodyTot2 = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx - 2, begIdx - 2);
        double bodyTot1 = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            double rb4 = RealBody(o, c, i - 4);
            double min2 = Math.Min(o[i - 2], c[i - 2]);
            double min1 = Math.Min(o[i - 1], c[i - 1]);
            double max2 = Math.Max(c[i - 2], o[i - 2]);
            double max1 = Math.Max(c[i - 1], o[i - 1]);
            double penFloor = c[i - 4] - rb4 * penetration;

            if (rb4 > CandleAverage(BodyLong, bodyTot4, o, h, l, c, i - 4) &&
                RealBody(o, c, i - 3) < CandleAverage(BodyShort, bodyTot3, o, h, l, c, i - 3) &&
                RealBody(o, c, i - 2) < CandleAverage(BodyShort, bodyTot2, o, h, l, c, i - 2) &&
                RealBody(o, c, i - 1) < CandleAverage(BodyShort, bodyTot1, o, h, l, c, i - 1) &&
                CandleColor(o, c, i - 4) == 1 &&
                CandleColor(o, c, i - 3) == -1 &&
                CandleColor(o, c, i) == 1 &&
                RealBodyGapUp(o, c, i - 3, i - 4) &&
                min2 < c[i - 4] &&
                min1 < c[i - 4] &&
                min2 > penFloor &&
                min1 > penFloor &&
                max2 < o[i - 3] &&
                max1 < max2 &&
                o[i] > c[i - 1] &&
                c[i] > Math.Max(Math.Max(h[i - 3], h[i - 2]), h[i - 1]))
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyTot4 += CandleRange(BodyLong, o, h, l, c, i - 4)
                      - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 4);
            bodyTot3 += CandleRange(BodyShort, o, h, l, c, i - 3)
                      - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx - 3);
            bodyTot2 += CandleRange(BodyShort, o, h, l, c, i - 2)
                      - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx - 2);
            bodyTot1 += CandleRange(BodyShort, o, h, l, c, i - 1)
                      - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx - 1);
            bodyShortTrailingIdx++;
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 43. Morning Doji Star
    public static int CdlMorningDojiStar(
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
                CandleColor(o, c, i - 2) == -1 &&
                RealBody(o, c, i - 1) <= CandleAverage(BodyDoji, bodyDojiPeriodTotal, o, h, l, c, i - 1) &&
                RealBodyGapDown(o, c, i - 1, i - 2) &&
                RealBody(o, c, i) > CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i) &&
                CandleColor(o, c, i) == 1 &&
                c[i] > c[i - 2] + RealBody(o, c, i - 2) * penetration)
            {
                output[i] = 100;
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

    // 44. Morning Star
    public static int CdlMorningStar(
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
        double bodyShortPeriodTotal2 = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx + 1, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
                CandleColor(o, c, i - 2) == -1 &&
                RealBody(o, c, i - 1) <= CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i - 1) &&
                RealBodyGapDown(o, c, i - 1, i - 2) &&
                RealBody(o, c, i) > CandleAverage(BodyShort, bodyShortPeriodTotal2, o, h, l, c, i) &&
                CandleColor(o, c, i) == 1 &&
                c[i] > c[i - 2] + RealBody(o, c, i - 2) * penetration)
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 2)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            bodyShortPeriodTotal += CandleRange(BodyShort, o, h, l, c, i - 1)
                                  - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx);
            bodyShortPeriodTotal2 += CandleRange(BodyShort, o, h, l, c, i)
                                   - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx + 1);
            bodyLongTrailingIdx++;
            bodyShortTrailingIdx++;
        }
        return begIdx;
    }

    // 45. On-Neck Pattern
    public static int CdlOnNeck(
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

        double equalPeriodTotal = InitPeriodTotal(Equal, o, h, l, c, equalTrailingIdx - 1, begIdx - 1);
        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            double equalAvg = CandleAverage(Equal, equalPeriodTotal, o, h, l, c, i - 1);
            if (CandleColor(o, c, i - 1) == -1 &&
                RealBody(o, c, i - 1) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 1) &&
                CandleColor(o, c, i) == 1 &&
                o[i] < l[i - 1] &&
                c[i] <= l[i - 1] + equalAvg &&
                c[i] >= l[i - 1] - equalAvg)
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            equalPeriodTotal += CandleRange(Equal, o, h, l, c, i - 1)
                              - CandleRange(Equal, o, h, l, c, equalTrailingIdx - 1);
            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 1)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1);
            equalTrailingIdx++;
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 46. Piercing Pattern
    public static int CdlPiercing(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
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
        double bodyLongTot1 = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1, begIdx - 1);
        double bodyLongTot0 = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double rb1 = RealBody(o, c, i - 1);
            if (CandleColor(o, c, i - 1) == -1 &&
                rb1 > CandleAverage(BodyLong, bodyLongTot1, o, h, l, c, i - 1) &&
                CandleColor(o, c, i) == 1 &&
                RealBody(o, c, i) > CandleAverage(BodyLong, bodyLongTot0, o, h, l, c, i) &&
                o[i] < l[i - 1] &&
                c[i] < o[i - 1] &&
                c[i] > c[i - 1] + rb1 * 0.5)
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongTot1 += CandleRange(BodyLong, o, h, l, c, i - 1)
                          - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1);
            bodyLongTot0 += CandleRange(BodyLong, o, h, l, c, i)
                          - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 47. Rickshaw Man
    public static int CdlRickshawMan(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(Math.Max(AvgPeriod(BodyDoji), AvgPeriod(ShadowLong)), AvgPeriod(Near));
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyDojiTrailingIdx = begIdx - AvgPeriod(BodyDoji);
        int nearTrailingIdx = begIdx - AvgPeriod(Near);

        double bodyDojiPeriodTotal = InitPeriodTotal(BodyDoji, o, h, l, c, bodyDojiTrailingIdx, begIdx);
        double nearPeriodTotal = InitPeriodTotal(Near, o, h, l, c, nearTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double mid = l[i] + HighLowRange(h, l, i) / 2.0;
            double nearAvg = CandleAverage(Near, nearPeriodTotal, o, h, l, c, i);
            double shadowLongAvg = CandleAverage(ShadowLong, 0.0, o, h, l, c, i);

            if (RealBody(o, c, i) <= CandleAverage(BodyDoji, bodyDojiPeriodTotal, o, h, l, c, i) &&
                LowerShadow(o, l, c, i) > shadowLongAvg &&
                UpperShadow(o, h, c, i) > shadowLongAvg &&
                Math.Min(o[i], c[i]) <= mid + nearAvg &&
                Math.Max(o[i], c[i]) >= mid - nearAvg)
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyDojiPeriodTotal += CandleRange(BodyDoji, o, h, l, c, i)
                                 - CandleRange(BodyDoji, o, h, l, c, bodyDojiTrailingIdx);
            nearPeriodTotal += CandleRange(Near, o, h, l, c, i)
                             - CandleRange(Near, o, h, l, c, nearTrailingIdx);
            bodyDojiTrailingIdx++;
            nearTrailingIdx++;
        }
        return begIdx;
    }

    // 48. Rising/Falling Three Methods
    public static int CdlRiseFall3Methods(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(BodyShort), AvgPeriod(BodyLong)) + 4;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyShortTrailingIdx = begIdx - AvgPeriod(BodyShort);
        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);

        double bodyTot4 = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 4, begIdx - 4);
        double bodyTot3 = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx - 3, begIdx - 3);
        double bodyTot2 = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx - 2, begIdx - 2);
        double bodyTot1 = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx - 1, begIdx - 1);
        double bodyTot0 = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            int color4 = CandleColor(o, c, i - 4);
            int color3 = CandleColor(o, c, i - 3);
            int color2 = CandleColor(o, c, i - 2);
            int color1 = CandleColor(o, c, i - 1);

            if (RealBody(o, c, i - 4) > CandleAverage(BodyLong, bodyTot4, o, h, l, c, i - 4) &&
                RealBody(o, c, i - 3) < CandleAverage(BodyShort, bodyTot3, o, h, l, c, i - 3) &&
                RealBody(o, c, i - 2) < CandleAverage(BodyShort, bodyTot2, o, h, l, c, i - 2) &&
                RealBody(o, c, i - 1) < CandleAverage(BodyShort, bodyTot1, o, h, l, c, i - 1) &&
                RealBody(o, c, i) > CandleAverage(BodyLong, bodyTot0, o, h, l, c, i) &&
                color4 == -color3 &&
                color3 == color2 &&
                color2 == color1 &&
                color1 == -CandleColor(o, c, i) &&
                Math.Min(o[i - 3], c[i - 3]) < h[i - 4] && Math.Max(o[i - 3], c[i - 3]) > l[i - 4] &&
                Math.Min(o[i - 2], c[i - 2]) < h[i - 4] && Math.Max(o[i - 2], c[i - 2]) > l[i - 4] &&
                Math.Min(o[i - 1], c[i - 1]) < h[i - 4] && Math.Max(o[i - 1], c[i - 1]) > l[i - 4] &&
                c[i - 2] * color4 < c[i - 3] * color4 &&
                c[i - 1] * color4 < c[i - 2] * color4 &&
                o[i] * color4 > c[i - 1] * color4 &&
                c[i] * color4 > c[i - 4] * color4)
            {
                output[i] = 100 * color4;
            }
            else
            {
                output[i] = 0;
            }

            bodyTot4 += CandleRange(BodyLong, o, h, l, c, i - 4)
                      - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 4);
            bodyTot3 += CandleRange(BodyShort, o, h, l, c, i - 3)
                      - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx - 3);
            bodyTot2 += CandleRange(BodyShort, o, h, l, c, i - 2)
                      - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx - 2);
            bodyTot1 += CandleRange(BodyShort, o, h, l, c, i - 1)
                      - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx - 1);
            bodyTot0 += CandleRange(BodyLong, o, h, l, c, i)
                      - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            bodyShortTrailingIdx++;
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 49. Separating Lines
    public static int CdlSeparatingLines(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(Math.Max(AvgPeriod(ShadowVeryShort), AvgPeriod(BodyLong)), AvgPeriod(Equal)) + 1;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);
        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);
        int equalTrailingIdx = begIdx - AvgPeriod(Equal);

        double shadowVeryShortPeriodTotal = InitPeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);
        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx);
        double equalPeriodTotal = InitPeriodTotal(Equal, o, h, l, c, equalTrailingIdx - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            int color = CandleColor(o, c, i);
            double equalAvg = CandleAverage(Equal, equalPeriodTotal, o, h, l, c, i - 1);
            double svsAvg = CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i);

            if (CandleColor(o, c, i - 1) == -color &&
                o[i] <= o[i - 1] + equalAvg &&
                o[i] >= o[i - 1] - equalAvg &&
                RealBody(o, c, i) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i) &&
                ((color == 1 && LowerShadow(o, l, c, i) < svsAvg) ||
                 (color == -1 && UpperShadow(o, h, c, i) < svsAvg)))
            {
                output[i] = color * 100;
            }
            else
            {
                output[i] = 0;
            }

            shadowVeryShortPeriodTotal += CandleRange(ShadowVeryShort, o, h, l, c, i)
                                        - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx);
            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            equalPeriodTotal += CandleRange(Equal, o, h, l, c, i - 1)
                              - CandleRange(Equal, o, h, l, c, equalTrailingIdx - 1);
            shadowVeryShortTrailingIdx++;
            bodyLongTrailingIdx++;
            equalTrailingIdx++;
        }
        return begIdx;
    }

    // 50. Shooting Star
    public static int CdlShootingStar(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(Math.Max(AvgPeriod(BodyShort), AvgPeriod(ShadowLong)), AvgPeriod(ShadowVeryShort)) + 1;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyTrailingIdx = begIdx - AvgPeriod(BodyShort);
        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);

        double bodyPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyTrailingIdx, begIdx);
        double shadowVeryShortPeriodTotal = InitPeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i) < CandleAverage(BodyShort, bodyPeriodTotal, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) > CandleAverage(ShadowLong, 0.0, o, h, l, c, i) &&
                LowerShadow(o, l, c, i) < CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i) &&
                RealBodyGapUp(o, c, i, i - 1))
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            bodyPeriodTotal += CandleRange(BodyShort, o, h, l, c, i)
                             - CandleRange(BodyShort, o, h, l, c, bodyTrailingIdx);
            shadowVeryShortPeriodTotal += CandleRange(ShadowVeryShort, o, h, l, c, i)
                                        - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx);
            bodyTrailingIdx++;
            shadowVeryShortTrailingIdx++;
        }
        return begIdx;
    }

    // 51. Short Line Candle
    public static int CdlShortLine(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(AvgPeriod(ShadowShort), AvgPeriod(BodyShort));
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyTrailingIdx = begIdx - AvgPeriod(BodyShort);
        int shadowTrailingIdx = begIdx - AvgPeriod(ShadowShort);

        double bodyPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyTrailingIdx, begIdx);
        double shadowPeriodTotal = InitPeriodTotal(ShadowShort, o, h, l, c, shadowTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double shadowShortAvg = CandleAverage(ShadowShort, shadowPeriodTotal, o, h, l, c, i);
            if (RealBody(o, c, i) < CandleAverage(BodyShort, bodyPeriodTotal, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) < shadowShortAvg &&
                LowerShadow(o, l, c, i) < shadowShortAvg)
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyPeriodTotal += CandleRange(BodyShort, o, h, l, c, i)
                             - CandleRange(BodyShort, o, h, l, c, bodyTrailingIdx);
            shadowPeriodTotal += CandleRange(ShadowShort, o, h, l, c, i)
                               - CandleRange(ShadowShort, o, h, l, c, shadowTrailingIdx);
            bodyTrailingIdx++;
            shadowTrailingIdx++;
        }
        return begIdx;
    }

    // 52. Spinning Top
    public static int CdlSpinningTop(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(BodyShort);
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyTrailingIdx = begIdx - AvgPeriod(BodyShort);
        double bodyPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            double rb = RealBody(o, c, i);
            if (rb < CandleAverage(BodyShort, bodyPeriodTotal, o, h, l, c, i) &&
                UpperShadow(o, h, c, i) > rb &&
                LowerShadow(o, l, c, i) > rb)
            {
                output[i] = CandleColor(o, c, i) * 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyPeriodTotal += CandleRange(BodyShort, o, h, l, c, i)
                             - CandleRange(BodyShort, o, h, l, c, bodyTrailingIdx);
            bodyTrailingIdx++;
        }
        return begIdx;
    }

    // 53. Stalled Pattern
    public static int CdlStalledPattern(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(
            Math.Max(AvgPeriod(BodyLong), AvgPeriod(BodyShort)),
            Math.Max(AvgPeriod(ShadowVeryShort), AvgPeriod(Near))) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyLongTrailingIdx = begIdx - AvgPeriod(BodyLong);
        int bodyShortTrailingIdx = begIdx - AvgPeriod(BodyShort);
        int shadowVeryShortTrailingIdx = begIdx - AvgPeriod(ShadowVeryShort);
        int nearTrailingIdx = begIdx - AvgPeriod(Near);

        double bodyLongTot2 = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 2, begIdx - 2);
        double bodyLongTot1 = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1, begIdx - 1);
        double bodyShortPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);
        double shadowVeryShortPeriodTotal = InitPeriodTotal(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1, begIdx - 1);
        double nearTot2 = InitPeriodTotal(Near, o, h, l, c, nearTrailingIdx - 2, begIdx - 2);
        double nearTot1 = InitPeriodTotal(Near, o, h, l, c, nearTrailingIdx - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            double rb0 = RealBody(o, c, i);
            if (CandleColor(o, c, i - 2) == 1 &&
                CandleColor(o, c, i - 1) == 1 &&
                CandleColor(o, c, i) == 1 &&
                c[i] > c[i - 1] && c[i - 1] > c[i - 2] &&
                RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongTot2, o, h, l, c, i - 2) &&
                RealBody(o, c, i - 1) > CandleAverage(BodyLong, bodyLongTot1, o, h, l, c, i - 1) &&
                UpperShadow(o, h, c, i - 1) < CandleAverage(ShadowVeryShort, shadowVeryShortPeriodTotal, o, h, l, c, i - 1) &&
                o[i - 1] > o[i - 2] &&
                o[i - 1] <= c[i - 2] + CandleAverage(Near, nearTot2, o, h, l, c, i - 2) &&
                rb0 < CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i) &&
                o[i] >= c[i - 1] - rb0 - CandleAverage(Near, nearTot1, o, h, l, c, i - 1))
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongTot2 += CandleRange(BodyLong, o, h, l, c, i - 2)
                          - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 2);
            bodyLongTot1 += CandleRange(BodyLong, o, h, l, c, i - 1)
                          - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1);
            nearTot2 += CandleRange(Near, o, h, l, c, i - 2)
                      - CandleRange(Near, o, h, l, c, nearTrailingIdx - 2);
            nearTot1 += CandleRange(Near, o, h, l, c, i - 1)
                      - CandleRange(Near, o, h, l, c, nearTrailingIdx - 1);
            bodyShortPeriodTotal += CandleRange(BodyShort, o, h, l, c, i)
                                  - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx);
            shadowVeryShortPeriodTotal += CandleRange(ShadowVeryShort, o, h, l, c, i - 1)
                                        - CandleRange(ShadowVeryShort, o, h, l, c, shadowVeryShortTrailingIdx - 1);
            bodyLongTrailingIdx++;
            bodyShortTrailingIdx++;
            shadowVeryShortTrailingIdx++;
            nearTrailingIdx++;
        }
        return begIdx;
    }

    // 54. Stick Sandwich
    public static int CdlStickSandwich(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(Equal) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int equalTrailingIdx = begIdx - AvgPeriod(Equal);
        double equalPeriodTotal = InitPeriodTotal(Equal, o, h, l, c, equalTrailingIdx - 2, begIdx - 2);

        for (int i = begIdx; i < n; i++)
        {
            double equalAvg = CandleAverage(Equal, equalPeriodTotal, o, h, l, c, i - 2);
            if (CandleColor(o, c, i - 2) == -1 &&
                CandleColor(o, c, i - 1) == 1 &&
                CandleColor(o, c, i) == -1 &&
                l[i - 1] > c[i - 2] &&
                c[i] <= c[i - 2] + equalAvg &&
                c[i] >= c[i - 2] - equalAvg)
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            equalPeriodTotal += CandleRange(Equal, o, h, l, c, i - 2)
                              - CandleRange(Equal, o, h, l, c, equalTrailingIdx - 2);
            equalTrailingIdx++;
        }
        return begIdx;
    }

    // 55. Takuri (Dragonfly Doji with very long lower shadow)
    public static int CdlTakuri(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = Math.Max(Math.Max(AvgPeriod(BodyDoji), AvgPeriod(ShadowVeryShort)), AvgPeriod(ShadowVeryLong));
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
                LowerShadow(o, l, c, i) > CandleAverage(ShadowVeryLong, 0.0, o, h, l, c, i))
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

    // 56. Tasuki Gap
    public static int CdlTasukiGap(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(Near) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int nearTrailingIdx = begIdx - AvgPeriod(Near);
        double nearPeriodTotal = InitPeriodTotal(Near, o, h, l, c, nearTrailingIdx - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            double nearAvg = CandleAverage(Near, nearPeriodTotal, o, h, l, c, i - 1);
            double bodyDiff = Math.Abs(RealBody(o, c, i - 1) - RealBody(o, c, i));

            if ((RealBodyGapUp(o, c, i - 1, i - 2) &&
                 CandleColor(o, c, i - 1) == 1 &&
                 CandleColor(o, c, i) == -1 &&
                 o[i] < c[i - 1] && o[i] > o[i - 1] &&
                 c[i] < o[i - 1] &&
                 c[i] > Math.Max(c[i - 2], o[i - 2]) &&
                 bodyDiff < nearAvg) ||
                (RealBodyGapDown(o, c, i - 1, i - 2) &&
                 CandleColor(o, c, i - 1) == -1 &&
                 CandleColor(o, c, i) == 1 &&
                 o[i] < o[i - 1] && o[i] > c[i - 1] &&
                 c[i] > o[i - 1] &&
                 c[i] < Math.Min(c[i - 2], o[i - 2]) &&
                 bodyDiff < nearAvg))
            {
                output[i] = CandleColor(o, c, i - 1) * 100;
            }
            else
            {
                output[i] = 0;
            }

            nearPeriodTotal += CandleRange(Near, o, h, l, c, i - 1)
                             - CandleRange(Near, o, h, l, c, nearTrailingIdx - 1);
            nearTrailingIdx++;
        }
        return begIdx;
    }

    // 57. Thrusting Pattern
    public static int CdlThrusting(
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

        double equalPeriodTotal = InitPeriodTotal(Equal, o, h, l, c, equalTrailingIdx - 1, begIdx - 1);
        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1, begIdx - 1);

        for (int i = begIdx; i < n; i++)
        {
            double rb1 = RealBody(o, c, i - 1);
            if (CandleColor(o, c, i - 1) == -1 &&
                rb1 > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 1) &&
                CandleColor(o, c, i) == 1 &&
                o[i] < l[i - 1] &&
                c[i] > c[i - 1] + CandleAverage(Equal, equalPeriodTotal, o, h, l, c, i - 1) &&
                c[i] <= c[i - 1] + rb1 * 0.5)
            {
                output[i] = -100;
            }
            else
            {
                output[i] = 0;
            }

            equalPeriodTotal += CandleRange(Equal, o, h, l, c, i - 1)
                              - CandleRange(Equal, o, h, l, c, equalTrailingIdx - 1);
            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 1)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx - 1);
            equalTrailingIdx++;
            bodyLongTrailingIdx++;
        }
        return begIdx;
    }

    // 58. Tristar Pattern
    public static int CdlTriStar(
        ReadOnlySpan<double> o,
        ReadOnlySpan<double> h,
        ReadOnlySpan<double> l,
        ReadOnlySpan<double> c,
        Span<int> output)
    {
        int n = Math.Min(Math.Min(o.Length, h.Length), Math.Min(l.Length, c.Length));
        int first = TaHelpers.FindFirstValid(o, h, l, c);
        int lookback = AvgPeriod(BodyDoji) + 2;
        int begIdx = first + lookback;
        if (first >= n || begIdx >= n)
        {
            output.Fill(0);
            return n;
        }
        TaHelpers.FillZero(output, begIdx);

        int bodyTrailingIdx = begIdx - 2 - AvgPeriod(BodyDoji);
        double bodyPeriodTotal = InitPeriodTotal(BodyDoji, o, h, l, c, bodyTrailingIdx, begIdx - 2);

        for (int i = begIdx; i < n; i++)
        {
            double dojiAvg = CandleAverage(BodyDoji, bodyPeriodTotal, o, h, l, c, i - 2);
            if (RealBody(o, c, i - 2) <= dojiAvg &&
                RealBody(o, c, i - 1) <= dojiAvg &&
                RealBody(o, c, i) <= dojiAvg)
            {
                int signal = 0;
                if (RealBodyGapUp(o, c, i - 1, i - 2) &&
                    Math.Max(o[i], c[i]) < Math.Max(o[i - 1], c[i - 1]))
                {
                    signal = -100;
                }
                if (RealBodyGapDown(o, c, i - 1, i - 2) &&
                    Math.Min(o[i], c[i]) > Math.Min(o[i - 1], c[i - 1]))
                {
                    signal = 100;
                }
                output[i] = signal;
            }
            else
            {
                output[i] = 0;
            }

            bodyPeriodTotal += CandleRange(BodyDoji, o, h, l, c, i - 2)
                             - CandleRange(BodyDoji, o, h, l, c, bodyTrailingIdx);
            bodyTrailingIdx++;
        }
        return begIdx;
    }

    // 59. Unique 3 River
    public static int CdlUnique3River(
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
        int bodyShortTrailingIdx = begIdx - AvgPeriod(BodyShort);

        double bodyLongPeriodTotal = InitPeriodTotal(BodyLong, o, h, l, c, bodyLongTrailingIdx, begIdx - 2);
        double bodyShortPeriodTotal = InitPeriodTotal(BodyShort, o, h, l, c, bodyShortTrailingIdx, begIdx);

        for (int i = begIdx; i < n; i++)
        {
            if (RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
                CandleColor(o, c, i - 2) == -1 &&
                CandleColor(o, c, i - 1) == -1 &&
                c[i - 1] > c[i - 2] && o[i - 1] <= o[i - 2] &&
                l[i - 1] < l[i - 2] &&
                RealBody(o, c, i) < CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i) &&
                CandleColor(o, c, i) == 1 &&
                o[i] > l[i - 1])
            {
                output[i] = 100;
            }
            else
            {
                output[i] = 0;
            }

            bodyLongPeriodTotal += CandleRange(BodyLong, o, h, l, c, i - 2)
                                 - CandleRange(BodyLong, o, h, l, c, bodyLongTrailingIdx);
            bodyShortPeriodTotal += CandleRange(BodyShort, o, h, l, c, i)
                                  - CandleRange(BodyShort, o, h, l, c, bodyShortTrailingIdx);
            bodyLongTrailingIdx++;
            bodyShortTrailingIdx++;
        }
        return begIdx;
    }

    // 60. Upside Gap Two Crows
    public static int CdlUpsideGap2Crows(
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
            if (CandleColor(o, c, i - 2) == 1 &&
                RealBody(o, c, i - 2) > CandleAverage(BodyLong, bodyLongPeriodTotal, o, h, l, c, i - 2) &&
                CandleColor(o, c, i - 1) == -1 &&
                RealBody(o, c, i - 1) <= CandleAverage(BodyShort, bodyShortPeriodTotal, o, h, l, c, i - 1) &&
                RealBodyGapUp(o, c, i - 1, i - 2) &&
                CandleColor(o, c, i) == -1 &&
                o[i] > o[i - 1] && c[i] < c[i - 1] &&
                c[i] > c[i - 2])
            {
                output[i] = -100;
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

    // 61. Upside/Downside Gap Three Methods
    public static int CdlXSideGap3Methods(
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
            int color2 = CandleColor(o, c, i - 2);
            if (color2 == CandleColor(o, c, i - 1) &&
                CandleColor(o, c, i - 1) == -CandleColor(o, c, i) &&
                o[i] < Math.Max(c[i - 1], o[i - 1]) &&
                o[i] > Math.Min(c[i - 1], o[i - 1]) &&
                c[i] < Math.Max(c[i - 2], o[i - 2]) &&
                c[i] > Math.Min(c[i - 2], o[i - 2]) &&
                ((color2 == 1 && RealBodyGapUp(o, c, i - 1, i - 2)) ||
                 (color2 == -1 && RealBodyGapDown(o, c, i - 1, i - 2))))
            {
                output[i] = color2 * 100;
            }
            else
            {
                output[i] = 0;
            }
        }
        return begIdx;
    }
}
