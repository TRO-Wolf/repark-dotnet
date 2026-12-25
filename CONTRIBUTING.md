# Contributing to RePark .NET

Start with the [source map](docs/architecture.md#source-map) and [build instructions](README.md#build-and-verify). The Python distribution is named `repark-dotnet` (import `repark_dotnet`), with C# solution `RePark.slnx` and CLI `RePark.Cli`. Use the SDK in `global.json`, Python 3.12, uv and JDK 21 for the Linux release checks and Spark comparisons.

## Make a change

1. Work on a branch and describe the observed behavior. For bug fixes, add a minimal regression test using generated inputs.
2. Keep planning, execution, Iceberg semantics and publication in C#. Use typed Python APIs for plan building, validation and transport. Preserve existing wire contracts or document a migration.
3. Check both successful and failed operations. For a query change, compare field types, nulls, ordering and duplicate counts. For a writer change, check retry identity and verify that an earlier snapshot remains readable.
4. Update the relevant guide, capability entry and examples. Keep implementation details and unsupported cases explicit.

## Verify locally

```bash
scripts/check_python.sh
dotnet restore RePark.slnx --locked-mode
dotnet test RePark.slnx -c Release --no-restore
```

For package changes run `scripts/verify_release.sh` on Linux x86-64. For Spark and Iceberg changes follow the [installed-wheel matrix](scripts/spark/README.md). The [CI guide](docs/ci.md) explains which checks run automatically. Larger benchmarks and endurance runs are opt-in. Record the input generator, versions, limits and command with performance claims.

## Open a pull request

Summarize the change, the user-visible impact and the tests you ran. Identify any skipped checks and compatibility risks. Use generated or openly licensed fixtures with documented provenance. Keep credentials, internal identifiers, customer data, local reports and build outputs out of Git and pull request logs. See [the security policy](SECURITY.md) for sensitive reports.
