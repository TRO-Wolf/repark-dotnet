using System.Collections.Frozen;

namespace RePark.Ta;

public static class TaRegistry
{
    private static readonly FrozenDictionary<string, TaFunctionDef> Registry = BuildRegistry();

    public static IReadOnlyDictionary<string, TaFunctionDef> Functions => Registry;

    public static IEnumerable<string> Names => Registry.Keys;

    public static bool TryGet(string name, out TaFunctionDef definition)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            definition = null!;
            return false;
        }
        string key = name.Trim().ToUpperInvariant();
        if (key.StartsWith("TA_", StringComparison.Ordinal))
            key = key[3..];
        return Registry.TryGetValue(key, out definition!);
    }

    public static TaFunctionDef Get(string name) =>
        TryGet(name, out var def) ? def : throw new ArgumentException($"Unknown TA-Lib indicator '{name}'.");

    public static double[] ResolveParameters(TaFunctionDef def, ReadOnlySpan<double?> supplied)
    {
        if (supplied.Length > def.Parameters.Length)
            throw new ArgumentException(
                $"TA-Lib indicator '{def.Name}' accepts at most {def.Parameters.Length} parameter(s), got {supplied.Length}.");
        var resolved = new double[def.Parameters.Length];
        for (int i = 0; i < def.Parameters.Length; i++)
        {
            var p = def.Parameters[i];
            double val;
            if (i < supplied.Length && supplied[i].HasValue)
            {
                val = supplied[i]!.Value;
                if (!double.IsFinite(val))
                    throw new ArgumentOutOfRangeException(p.Name,
                        $"Parameter '{p.Name}' of '{def.Name}' must be finite, got {val}.");
            }
            else
            {
                val = p.DefaultValue;
            }
            if (p.Kind is TaParamKind.Int32 or TaParamKind.MAType)
            {
                double rounded = Math.Truncate(val);
                if (val != rounded)
                    throw new ArgumentOutOfRangeException(p.Name, $"Parameter '{p.Name}' of '{def.Name}' must be an integer, got {val}.");
                val = rounded;
            }
            if (val < p.MinValue || val > p.MaxValue)
                throw new ArgumentOutOfRangeException(p.Name,
                    $"Parameter '{p.Name}' of '{def.Name}' must be in [{p.MinValue}, {p.MaxValue}], got {val}.");
            resolved[i] = val;
        }
        return resolved;
    }

    private static FrozenDictionary<string, TaFunctionDef> BuildRegistry()
    {
        var list = new List<TaFunctionDef>(168);
        OverlapIndicators.Register(list);
        PriceTransformIndicators.Register(list);
        MomentumIndicators.Register(list);
        VolatilityVolumeCycleStatIndicators.Register(list);
        MathIndicators.Register(list);
        CandlestickPatternsA.Register(list);
        CandlestickPatternsB.Register(list);
        CandlestickPatternsC.Register(list);
        var dict = new Dictionary<string, TaFunctionDef>(list.Count, StringComparer.OrdinalIgnoreCase);
        foreach (var def in list)
        {
            if (!dict.TryAdd(def.Name, def))
                throw new InvalidOperationException($"Duplicate TA-Lib registration '{def.Name}'.");
        }
        return dict.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);
    }
}
