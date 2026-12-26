namespace RePark.Ta;

public enum MAType
{
    Sma = 0,
    Ema = 1,
    Wma = 2,
    Dema = 3,
    Tema = 4,
    Trima = 5,
    Kama = 6,
    Mama = 7,
    T3 = 8,
}

public enum TaOutputKind
{
    Double,
    Int32Nullable,
    Int32Signal,
}

public enum TaParamKind
{
    Int32,
    Double,
    MAType,
}

public sealed record TaOutputField(string Name, TaOutputKind Kind);

public sealed record TaParamDef(
    string Name,
    TaParamKind Kind,
    double DefaultValue,
    double MinValue,
    double MaxValue);

public delegate int TaComputeDelegate(
    ReadOnlySpan<double[]> inputs,
    ReadOnlySpan<double> parameters,
    double[][] doubleOutputs,
    int[][] intOutputs);

public sealed record TaFunctionDef(
    string Name,
    string Group,
    string[] InputNames,
    TaParamDef[] Parameters,
    TaOutputField[] Outputs,
    TaComputeDelegate Compute)
{
    public bool IsMultiOutput => Outputs.Length > 1;
}
