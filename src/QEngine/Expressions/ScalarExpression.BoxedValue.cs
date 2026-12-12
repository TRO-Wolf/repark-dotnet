using Apache.Arrow;
using Expr = System.Linq.Expressions.Expression;

namespace QEngine;

internal sealed partial record ScalarExpression
{
    // The mutation binder supplies a guarded, target-typed body. Boxing happens only
    // for the selected action's output row, after native typed scalar evaluation.
    internal Func<RecordBatch, int, object?> CompileBoxedValue() =>
        Expr.Lambda<Func<RecordBatch, int, object?>>(Expr.Convert(Body, typeof(object)), Batch, Row).Compile();
}
