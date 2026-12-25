using RePark.Iceberg;
using Xunit;

namespace RePark.Iceberg.Tests;

[Collection("Remote S3 settings")]
public sealed class ReParkEnvFallbackTests
{
    private const string PrimaryKey = "REPARK_TEST_FALLBACK_KEY";
    private const string LegacyKey = "QENGINE_TEST_FALLBACK_KEY";

    [Fact]
    public void PrefersReParkVarWhenBothAreSet()
    {
        string? priorPrimary = Environment.GetEnvironmentVariable(PrimaryKey);
        string? priorLegacy = Environment.GetEnvironmentVariable(LegacyKey);
        try
        {
            Environment.SetEnvironmentVariable(PrimaryKey, "repark-value");
            Environment.SetEnvironmentVariable(LegacyKey, "legacy-value");

            Assert.Equal("repark-value", ReParkEnv.Get(PrimaryKey));
        }
        finally
        {
            Environment.SetEnvironmentVariable(PrimaryKey, priorPrimary);
            Environment.SetEnvironmentVariable(LegacyKey, priorLegacy);
        }
    }

    [Fact]
    public void FallsBackToLegacyVarWhenReParkVarIsUnset()
    {
        string? priorPrimary = Environment.GetEnvironmentVariable(PrimaryKey);
        string? priorLegacy = Environment.GetEnvironmentVariable(LegacyKey);
        try
        {
            Environment.SetEnvironmentVariable(PrimaryKey, null);
            Environment.SetEnvironmentVariable(LegacyKey, "legacy-value");

            Assert.Equal("legacy-value", ReParkEnv.Get(PrimaryKey));
        }
        finally
        {
            Environment.SetEnvironmentVariable(PrimaryKey, priorPrimary);
            Environment.SetEnvironmentVariable(LegacyKey, priorLegacy);
        }
    }

    [Fact]
    public void ReturnsNullWhenNeitherVarIsSet()
    {
        string? priorPrimary = Environment.GetEnvironmentVariable(PrimaryKey);
        string? priorLegacy = Environment.GetEnvironmentVariable(LegacyKey);
        try
        {
            Environment.SetEnvironmentVariable(PrimaryKey, null);
            Environment.SetEnvironmentVariable(LegacyKey, null);

            Assert.Null(ReParkEnv.Get(PrimaryKey));
        }
        finally
        {
            Environment.SetEnvironmentVariable(PrimaryKey, priorPrimary);
            Environment.SetEnvironmentVariable(LegacyKey, priorLegacy);
        }
    }
}
