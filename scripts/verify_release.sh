#!/usr/bin/env bash
# Release verification for Linux x86-64, Python 3.12 and JDK 21.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
if [[ -x "$root/.tools/dotnet/dotnet" ]]; then
    export PATH="$root/.tools/dotnet:$PATH"
fi
unset REPARK_CLI QENGINE_CLI PYTHONPATH
export SPARK_LOCAL_IP=127.0.0.1 DOTNET_NOLOGO=1
work=$(mktemp -d)
first_pid=
second_pid=
cleanup() {
    # A failed test must not leave a private build writing into deleted scratch space.
    if [[ -n "$first_pid" ]]; then wait "$first_pid" || true; fi
    if [[ -n "$second_pid" ]]; then wait "$second_pid" || true; fi
    rm -rf -- "$work"
}
trap cleanup EXIT
report=${REPARK_VERIFICATION_DIR:-${QENGINE_VERIFICATION_DIR:-"$root/artifacts/verification"}}
mkdir -p "$report"

dotnet restore RePark.slnx --locked-mode -p:NuGetAudit=true -p:NuGetAuditMode=all
dotnet build RePark.slnx -c Release --no-restore
uv venv --python 3.12 "$work/tooling"
tools_python="$work/tooling/bin/python"
uv pip install --python "$tools_python" build==1.6.1 pip-audit==2.10.1
# Publishing copies only sources into its own temporary tree. Start it while
# the native suites exercise the already-built Release binaries.
"$tools_python" scripts/build_wheel.py --out "$work/first" &
first_pid=$!

dotnet test tests/RePark.Iceberg.Tests -c Release --no-build --logger "trx;LogFileName=iceberg.trx" --results-directory "$report"
dotnet test tests/RePark.Ta.Tests -c Release --no-build --logger "trx;LogFileName=ta.trx" --results-directory "$report"
dotnet test tests/RePark.Tests -c Release --no-build --logger "trx;LogFileName=dotnet.trx" --results-directory "$report"
dotnet package list --project src/RePark.Cli/RePark.Cli.csproj --vulnerable --include-transitive --format json > "$report/nuget-audit.json"

"$work/tooling/bin/pip-audit" --disable-pip --require-hashes -r scripts/runtime-linux-py312.lock -f json > "$report/python-audit.json"
"$tools_python" -c 'import json,sys; r=json.load(open(sys.argv[1])); assert r.get("sources") and len(r["projects"]) == 1 and not r["projects"][0].get("frameworks") and not r.get("problems"), r' "$report/nuget-audit.json"

wait "$first_pid"
first_pid=
first=("$work"/first/*.whl)
name=$(basename "${first[0]}" .whl)
(cd "$work/first" && sha256sum --check "$name.sha256")
# Each build uses a private source copy. Overlap the independent rebuild with
# installing and exercising the first wheel on this runner.
"$tools_python" scripts/build_wheel.py --out "$work/second" &
second_pid=$!

uv venv --python 3.12 "$work/installed"
installed="$work/installed/bin/python"
uv pip install --python "$installed" --require-hashes -r scripts/runtime-linux-py312.lock
uv pip install --python "$installed" --no-deps "${first[0]}"
# Exercise the optional Polars conversion in the no-skips suite. Keep it out of the runtime lock.
uv pip install --python "$installed" pytest==9.2.0 pytest-xdist==3.8.0 pyspark==4.3.0 polars==2.2.0
uv pip check --python "$installed"
"$installed" scripts/iceberg/check_install.py
# Keep every module's fixtures and tests in one process, with at most two
# workers on the private Linux runner. Bound each worker's default native
# thread pools so test parallelism does not multiply the runner's CPU count.
env DOTNET_PROCESSOR_COUNT=1 OMP_NUM_THREADS=1 ARROW_IO_THREADS=1 \
    JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:+$JAVA_TOOL_OPTIONS }-XX:ActiveProcessorCount=1" \
    "$installed" -m pytest -q -n 2 --dist loadfile --max-worker-restart=0 tests --junitxml="$report/python.xml"
"$installed" examples/revenue_pipeline.py
wait "$second_pid"
second_pid=
(cd "$work/second" && sha256sum --check "$name.sha256")
cmp "$work/first/$name.sha256" "$work/second/$name.sha256"
"$installed" scripts/release_evidence.py "${first[0]}" "$work/second/$name.whl" "$report" src/RePark.Cli/packages.lock.json
mkdir -p dist
cp -- "$work/first/$name."{whl,sha256,cdx.json} dist/
