namespace RePark.Ta;

public static class PriceTransformIndicators
{
    public static int AvgPriceCore(
        ReadOnlySpan<double> open,
        ReadOnlySpan<double> high,
        ReadOnlySpan<double> low,
        ReadOnlySpan<double> close,
        Span<double> output)
    {
        int n = Math.Min(Math.Min(open.Length, high.Length), Math.Min(low.Length, close.Length));
        if (n == 0) return 0;

        int begIdx = n;
        for (int i = 0; i < n; i++)
        {
            double v = (open[i] + high[i] + low[i] + close[i]) / 4.0;
            output[i] = v;
            if (begIdx == n && double.IsFinite(v)) begIdx = i;
        }
        return begIdx;
    }

    public static int MedPriceCore(
        ReadOnlySpan<double> high,
        ReadOnlySpan<double> low,
        Span<double> output)
    {
        int n = Math.Min(high.Length, low.Length);
        if (n == 0) return 0;

        int begIdx = n;
        for (int i = 0; i < n; i++)
        {
            double v = (high[i] + low[i]) / 2.0;
            output[i] = v;
            if (begIdx == n && double.IsFinite(v)) begIdx = i;
        }
        return begIdx;
    }

    public static int TypPriceCore(
        ReadOnlySpan<double> high,
        ReadOnlySpan<double> low,
        ReadOnlySpan<double> close,
        Span<double> output)
    {
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        if (n == 0) return 0;

        int begIdx = n;
        for (int i = 0; i < n; i++)
        {
            double v = (high[i] + low[i] + close[i]) / 3.0;
            output[i] = v;
            if (begIdx == n && double.IsFinite(v)) begIdx = i;
        }
        return begIdx;
    }

    public static int WclPriceCore(
        ReadOnlySpan<double> high,
        ReadOnlySpan<double> low,
        ReadOnlySpan<double> close,
        Span<double> output)
    {
        int n = Math.Min(high.Length, Math.Min(low.Length, close.Length));
        if (n == 0) return 0;

        int begIdx = n;
        for (int i = 0; i < n; i++)
        {
            double v = (high[i] + low[i] + close[i] * 2.0) / 4.0;
            output[i] = v;
            if (begIdx == n && double.IsFinite(v)) begIdx = i;
        }
        return begIdx;
    }

    public static int AvgDevCore(ReadOnlySpan<double> input, int start, int period, Span<double> output)
    {
        TaHelpers.ValidatePeriod(period, 2, 100_000);
        int n = input.Length;
        int begIdx = start + period - 1;
        if (start >= n || begIdx >= n)
        {
            output.Fill(double.NaN);
            return n;
        }

        TaHelpers.FillNaN(output, begIdx);
        for (int i = begIdx; i < n; i++)
        {
            int windowStart = i - period + 1;
            double sum = 0.0;
            for (int j = windowStart; j <= i; j++)
                sum += input[j];

            double mean = sum / period;
            double dev = 0.0;
            for (int j = windowStart; j <= i; j++)
                dev += Math.Abs(input[j] - mean);

            output[i] = dev / period;
        }
        return begIdx;
    }

    public static void Register(List<TaFunctionDef> list)
    {
        const string priceGroup = "Price Transform";

        list.Add(new TaFunctionDef(
            "AVGPRICE",
            priceGroup,
            ["open", "high", "low", "close"],
            [],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, _, doubleOutputs, _) =>
                AvgPriceCore(inputs[0].Span, inputs[1].Span, inputs[2].Span, inputs[3].Span, doubleOutputs[0].Span)));

        list.Add(new TaFunctionDef(
            "MEDPRICE",
            priceGroup,
            ["high", "low"],
            [],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, _, doubleOutputs, _) =>
                MedPriceCore(inputs[0].Span, inputs[1].Span, doubleOutputs[0].Span)));

        list.Add(new TaFunctionDef(
            "TYPPRICE",
            priceGroup,
            ["high", "low", "close"],
            [],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, _, doubleOutputs, _) =>
                TypPriceCore(inputs[0].Span, inputs[1].Span, inputs[2].Span, doubleOutputs[0].Span)));

        list.Add(new TaFunctionDef(
            "WCLPRICE",
            priceGroup,
            ["high", "low", "close"],
            [],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, _, doubleOutputs, _) =>
                WclPriceCore(inputs[0].Span, inputs[1].Span, inputs[2].Span, doubleOutputs[0].Span)));

        list.Add(new TaFunctionDef(
            "AVGDEV",
            "Statistic Functions",
            ["real"],
            [new TaParamDef("timeperiod", TaParamKind.Int32, 14, 2, 100_000)],
            [new TaOutputField("real", TaOutputKind.Double)],
            (inputs, parameters, doubleOutputs, _) =>
            {
                double raw = parameters[0];
                TaHelpers.ValidateRange(raw, 2, 100_000, "timeperiod");
                int period = (int)raw;
                var real = inputs[0].Span;
                int start = TaHelpers.FindFirstValid(real);
                return AvgDevCore(real, start, period, doubleOutputs[0].Span);
            }));
    }
}
