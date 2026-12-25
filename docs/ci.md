# Release verification in GitHub Actions

Release verification uses standard Ubuntu runners and cancels superseded runs
for the same ref. [Workflow configuration](../.github/workflows/verify.yml)

| Event | Jobs |
| --- | --- |
| Pull request targeting `main` with code or configuration changes | Linux wheel verification, ordered merge recovery, a locked Spark Connect host build, and all integration profiles |
| Push to `main` with code or configuration changes | Linux wheel verification, ordered merge recovery, and all integration profiles |
| Manual **Run workflow** on a selected ref | Same jobs as a code push to `main` |
| Pull request confined to Markdown and `docs/` | The `required` check only |
| Push to a feature branch, or a push to `main` confined to Markdown and `docs/` | Skipped automatically |

The `required` job reports once for every pull request and fails when any other
job fails or is cancelled. Branch rules should require this check rather than
individual jobs, because a docs-only pull request skips the other jobs.

The wheel job runs Ruff, mypy, .NET tests, vulnerability audits, reproducible
wheel builds, and the installed-wheel Python tests. The [hosted Spark script](../scripts/spark/ci.sh)
runs the Classic 4.3 bridge (S2), batch API (S3), dual executors and Connect.
The full [local verifier](../scripts/verify_integrations.sh) also selects the S0
reference cases. A successful hosted run alone does not establish a full
Classic matrix pass. The remaining hosted integration jobs cover the Iceberg JDBC round trip
on Spark 4.1 with the Iceberg 1.12 connector, and Iceberg tests and recovery.
Apache Iceberg has no Spark 4.3 runtime yet, so the JDBC round trip stays on
Spark 4.1 until one ships.

## Runner disk and diagnostics

The integration supervisor checks available RAM and disk before launching monitored work.
The Iceberg profile runs its pytest suite, recovery soak and REST round trip even
after one fails, then lists every failed check, so one failure cannot hide another.

Standard hosted Linux runners have a 14 GB SSD. Hosted integration profiles
use generated fixtures and keep 4 GiB of disk headroom. Local and self-hosted
integration runs keep 10 GiB. All integration runs keep 4 GiB of RAM headroom.
[GitHub runner specifications](https://docs.github.com/en/actions/reference/runners/github-hosted-runners#standard-github-hosted-runners-for-public-repositories)

The integration jobs use a temporary uv cache for each command on the same
filesystem as the virtual environment. They remove the wheel archive after
installation and clean their scratch directory on exit. The Linux wheel job
has a separate, pruned cache keyed to its dependency inputs, saved from
`main` pushes.

The integration logs show free disk before and after setup. On failure, the
script prints filesystem usage and the size of its scratch directories. A
failed monitored gate also prints its report with the sampled free disk and
RAM.

For local runs, look in `artifacts/verification/ci-<profile>/` for the JSON
reports and sample timelines. Set `REPARK_VERIFICATION_DIR` (legacy
`QENGINE_VERIFICATION_DIR` is also accepted as a fallback) to a fresh
directory for a rerun. [Integration script](../scripts/spark/ci.sh)
