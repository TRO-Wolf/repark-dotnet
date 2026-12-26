using System.Runtime.CompilerServices;

namespace RePark.Ta;

public enum CandleRangeType
{
    RealBody,
    HighLow,
    Shadows,
}

public enum CandleSettingType
{
    BodyLong,
    BodyVeryLong,
    BodyShort,
    BodyDoji,
    ShadowLong,
    ShadowVeryLong,
    ShadowShort,
    ShadowVeryShort,
    Near,
    Far,
    Equal,
}

public readonly record struct CandleSetting(CandleRangeType RangeType, int AvgPeriod, double Factor);

public delegate int CandlePatternFn(
    ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, Span<int> output);

public delegate int CandlePatternPenetrationFn(
    ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c,
    double penetration, Span<int> output);

public static class CandleCore
{
    public static CandleSetting Setting(CandleSettingType type) => type switch
    {
        CandleSettingType.BodyLong => new(CandleRangeType.RealBody, 10, 1.0),
        CandleSettingType.BodyVeryLong => new(CandleRangeType.RealBody, 10, 3.0),
        CandleSettingType.BodyShort => new(CandleRangeType.RealBody, 10, 1.0),
        CandleSettingType.BodyDoji => new(CandleRangeType.HighLow, 10, 0.1),
        CandleSettingType.ShadowLong => new(CandleRangeType.RealBody, 0, 1.0),
        CandleSettingType.ShadowVeryLong => new(CandleRangeType.RealBody, 0, 2.0),
        CandleSettingType.ShadowShort => new(CandleRangeType.Shadows, 10, 1.0),
        CandleSettingType.ShadowVeryShort => new(CandleRangeType.HighLow, 10, 0.1),
        CandleSettingType.Near => new(CandleRangeType.HighLow, 5, 0.2),
        CandleSettingType.Far => new(CandleRangeType.HighLow, 5, 0.6),
        CandleSettingType.Equal => new(CandleRangeType.HighLow, 5, 0.05),
        _ => throw new ArgumentOutOfRangeException(nameof(type))
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int AvgPeriod(CandleSettingType type) => Setting(type).AvgPeriod;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static double RealBody(ReadOnlySpan<double> o, ReadOnlySpan<double> c, int i) => Math.Abs(c[i] - o[i]);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static double UpperShadow(ReadOnlySpan<double> o, ReadOnlySpan<double> h, ReadOnlySpan<double> c, int i) =>
        h[i] - (c[i] >= o[i] ? c[i] : o[i]);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static double LowerShadow(ReadOnlySpan<double> o, ReadOnlySpan<double> l, ReadOnlySpan<double> c, int i) =>
        (c[i] >= o[i] ? o[i] : c[i]) - l[i];

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static double HighLowRange(ReadOnlySpan<double> h, ReadOnlySpan<double> l, int i) => h[i] - l[i];

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static int CandleColor(ReadOnlySpan<double> o, ReadOnlySpan<double> c, int i) => c[i] >= o[i] ? 1 : -1;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static double CandleRange(CandleSettingType type, ReadOnlySpan<double> o, ReadOnlySpan<double> h,
        ReadOnlySpan<double> l, ReadOnlySpan<double> c, int i) => Setting(type).RangeType switch
    {
        CandleRangeType.RealBody => RealBody(o, c, i),
        CandleRangeType.HighLow => HighLowRange(h, l, i),
        CandleRangeType.Shadows => UpperShadow(o, h, c, i) + LowerShadow(o, l, c, i),
        _ => 0.0
    };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static double CandleAverage(CandleSettingType type, double periodTotal, ReadOnlySpan<double> o,
        ReadOnlySpan<double> h, ReadOnlySpan<double> l, ReadOnlySpan<double> c, int i)
    {
        var s = Setting(type);
        double avg = s.AvgPeriod == 0
            ? CandleRange(type, o, h, l, c, i)
            : periodTotal / s.AvgPeriod;
        double scaled = s.Factor * avg;
        return s.RangeType == CandleRangeType.Shadows ? scaled / 2.0 : scaled;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool RealBodyGapUp(ReadOnlySpan<double> o, ReadOnlySpan<double> c, int i2, int i1) =>
        Math.Min(o[i2], c[i2]) > Math.Max(o[i1], c[i1]);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool RealBodyGapDown(ReadOnlySpan<double> o, ReadOnlySpan<double> c, int i2, int i1) =>
        Math.Max(o[i2], c[i2]) < Math.Min(o[i1], c[i1]);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool CandleGapUp(ReadOnlySpan<double> h, ReadOnlySpan<double> l, int i2, int i1) =>
        l[i2] > h[i1];

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool CandleGapDown(ReadOnlySpan<double> h, ReadOnlySpan<double> l, int i2, int i1) =>
        h[i2] < l[i1];

    public static double InitPeriodTotal(CandleSettingType type, ReadOnlySpan<double> o, ReadOnlySpan<double> h,
        ReadOnlySpan<double> l, ReadOnlySpan<double> c, int trailingIdx, int startIdx)
    {
        double sum = 0.0;
        for (int i = trailingIdx; i < startIdx; i++)
            sum += CandleRange(type, o, h, l, c, i);
        return sum;
    }

    public static TaFunctionDef Def(string name, CandlePatternFn fn) =>
        new(
            name,
            "Pattern Recognition",
            ["open", "high", "low", "close"],
            [],
            [new TaOutputField("integer", TaOutputKind.Int32Signal)],
            (inputs, _, _, intOutputs) => fn(inputs[0], inputs[1], inputs[2], inputs[3], intOutputs[0]));

    public static TaFunctionDef DefPenetration(string name, double defaultPenetration, CandlePatternPenetrationFn fn) =>
        new(
            name,
            "Pattern Recognition",
            ["open", "high", "low", "close"],
            [new TaParamDef("penetration", TaParamKind.Double, defaultPenetration, 0.0, 1e9)],
            [new TaOutputField("integer", TaOutputKind.Int32Signal)],
            (inputs, parms, _, intOutputs) => fn(inputs[0], inputs[1], inputs[2], inputs[3], parms[0], intOutputs[0]));
}
