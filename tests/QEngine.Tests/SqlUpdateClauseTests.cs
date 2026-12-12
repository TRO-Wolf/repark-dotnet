using Xunit;

namespace QEngine.Tests;

public sealed class SqlUpdateClauseTests
{
    [Fact]
    public void SeparatesAssignmentsFromNestedCommasAndWhere()
    {
        var (items, filter) = SqlPlanner.ParseUpdateClause("a = b, b = a, c = coalesce(c, 'x, WHERE') WHERE id = 1");
        Assert.Equal(3, items.Count);
        Assert.Equal("a", items[0]!["name"]!.GetValue<string>());
        Assert.Equal("b", items[0]!["expr"]!["col"]!.GetValue<string>());
        Assert.Equal("a", items[1]!["expr"]!["col"]!.GetValue<string>());
        Assert.Equal("eq", filter["op"]!.GetValue<string>());
        Assert.True(SqlPlanner.ParseUpdateClause("a = 1").Predicate["lit"]!.GetValue<bool>());
    }

    [Theory]
    [InlineData("id = 1, id = 2")]
    [InlineData("id = 1,")]
    [InlineData("id = 1 WHERE")]
    [InlineData("id = 1 FROM other")]
    [InlineData("id = 1; DELETE FROM x")]
    [InlineData("id = 1 WHERE id = 0 LIMIT 1")]
    public void RejectsAmbiguousOrIncompleteClauses(string clause) =>
        Assert.Throws<FormatException>(() => SqlPlanner.ParseUpdateClause(clause));

    [Fact]
    public void BoundsAssignmentCountAndTextBeforeExecution()
    {
        string clause = string.Join(", ", Enumerable.Range(0, 128).Select(i => $"v{i} = 0"));
        Assert.Equal(128, SqlPlanner.ParseUpdateClause(clause).Assignments.Count);
        Assert.Throws<FormatException>(() => SqlPlanner.ParseUpdateClause(clause + ", more = 0"));
        Assert.Throws<FormatException>(() => SqlPlanner.ParseUpdateClause("a = 1" + new string(' ', 65532)));
    }
}
