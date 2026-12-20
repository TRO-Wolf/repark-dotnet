# Release verification in GitHub Actions

Release verification uses standard Ubuntu runners and cancels superseded runs
for the same ref. [Workflow configuration](../.github/workflows/verify.yml)

| Event | Jobs |
| --- | --- |
| Pull request targeting `main` with code or configuration changes | Linux wheel verification, ordered merge recovery, and a locked Spark Connect host build |
| Push to `main` with code or configuration changes | Linux wheel verification, ordered merge recovery, and all three integration profiles |
| Manual **Run workflow** on a selected ref | Same jobs as a code push to `main` |
| Push to a feature branch, or a change confined to Markdown and `docs/` | Skipped automatically |

The wheel job runs Ruff, mypy, .NET tests, vulnerability audits, reproducible
wheel builds, and the installed-wheel Python tests. The full integration matrix
covers Spark 4.3 Classic, dual executors and Connect, the Iceberg JDBC round trip
on Spark 4.1 with the Iceberg 1.12 connector, and Iceberg tests and recovery.
Apache Iceberg has no Spark 4.3 runtime yet, so the JDBC round trip stays on
Spark 4.1 until one ships. Use manual dispatch when a change needs the full
matrix before merge.

## Runner disk and diagnostics

The integration supervisor checks available RAM and disk before launching monitored work.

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
reports and sample timelines. Set `QENGINE_VERIFICATION_DIR` to a fresh
directory for a rerun. [Integration script](../scripts/spark/ci.sh)
