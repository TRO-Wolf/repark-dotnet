#!/usr/bin/env bash
# CI uses generated inputs. Live services are outside the test matrix.
set -euo pipefail
cd "$(dirname "$0")/../.."
profile=${1:?Specify spark43, iceberg-spark or ice}
case "$profile" in spark43|iceberg-spark|ice) ;; *) exit 2 ;; esac
unset QENGINE_CLI PYTHONPATH
export PYTHONNOUSERSITE=1 SPARK_LOCAL_IP=127.0.0.1 TZ=UTC JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=4
out="${QENGINE_VERIFICATION_DIR:-$PWD/artifacts/verification}/ci-$profile"
mkdir -p "$out"
scratch=$(mktemp -d)
cleanup() {
    local status=$?
    if (( status != 0 )); then
        printf '\nDisk use at failure (%s)\n' "$profile" >&2
        df -h -- . "$scratch" >&2 || true
        du -h --max-depth=1 -- "$scratch" >&2 || true
    fi
    rm -rf -- "$scratch"
}
trap cleanup EXIT
mkdir -p "$scratch/tmp"
export TMPDIR="$scratch/tmp" DOTNET_BUNDLE_EXTRACT_BASE_DIR="$scratch/bundles"
disk_reserve=$((10 << 30))
if [[ ${RUNNER_ENVIRONMENT:-} == github-hosted ]]; then
    # The standard hosted runner has a 14 GB SSD and this lane uses generated fixtures.
    disk_reserve=$((4 << 30))
    export UV_NO_CACHE=1 UV_LINK_MODE=hardlink
fi
printf 'Disk before setup (%s, reserve %s bytes)\n' "$profile" "$disk_reserve"
df -h -- . "$scratch"
uv venv --python 3.12 "$scratch/env"
py="$scratch/env/bin/python"
export PYSPARK_PYTHON="$py"
watch() {
    local report="$out/$1.json" status=0
    shift
    "$py" scripts/ci/watch_resources.py --report "$report" --disk-path . \
        --min-free-disk-bytes "$disk_reserve" -- "$@" || status=$?
    if (( status != 0 )) && [[ -f $report ]]; then
        cat -- "$report" >&2 || true
    fi
    return "$status"
}
# Independent checks all run, so one failure cannot hide another.
failed=()
check() {
    watch "$@" || failed+=("$1")
}
finish() {
    if (( ${#failed[@]} )); then
        printf '\nFailed checks (%s): %s\n' "$profile" "${failed[*]}" >&2
        exit 1
    fi
    exit 0
}

# Each integration job publishes once. Release Roslyn and idle MSBuild workers
# before ReadyToRun compilation reaches its peak on the hosted runner.
watch wheel env UseSharedCompilation=false MSBUILDDISABLENODEREUSE=1 \
    uv run --no-project --python 3.12 --with build==1.6.1 python scripts/build_wheel.py --out "$scratch/wheels"
wheel=("$scratch"/wheels/*.whl)
extras=""
if [[ $profile == ice ]]; then extras="[iceberg,glue]"; fi
watch dependencies uv pip install --python "$py" -r "scripts/spark/$profile-py312.lock" "${wheel[0]}$extras"
cp "$scratch"/wheels/*.sha256 "$out/"
rm -- "$scratch"/wheels/*.whl
uv pip check --python "$py"
"$py" scripts/iceberg/check_install.py
watch typing scripts/check_python.sh --profile "$profile" "$py"
printf 'Disk after setup (%s)\n' "$profile"
df -h -- . "$scratch"

if [[ $profile == ice ]]; then
    watch rest-dependencies uv pip install --python "$py" -r scripts/spark/ice-py312.lock 'moto[server]==5.2.6'
    "$py" scripts/iceberg/check_install.py
    check iceberg "$py" -m pytest -q scripts/iceberg scripts/ci --junitxml="$out/iceberg.xml"
    check recovery "$py" scripts/iceberg/recovery_soak.py --epochs 4
    check rest "$py" scripts/iceberg/rest_roundtrip.py
    finish
fi

if [[ $profile == iceberg-spark ]]; then
    # Apache Iceberg publishes no Spark 4.3 runtime yet, and the 4.0 and 4.1
    # runtimes fail on Spark 4.3. Keep the independent Java connector check on
    # the newest pair Iceberg supports until a 4.3 runtime ships.
    base=https://repo.maven.apache.org/maven2
    curl --fail --silent --show-error --retry 3 -o "$scratch/iceberg.jar" \
        "$base/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar"
    curl --fail --silent --show-error --retry 3 -o "$scratch/sqlite.jar" \
        "$base/org/xerial/sqlite-jdbc/3.49.1.0/sqlite-jdbc-3.49.1.0.jar"
    sha256sum -c - <<CHECKSUMS
3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82  $scratch/iceberg.jar
5c8609d2ca341deb8c6f71778974b5ba4995c7d32d7c7c89d9392a3e72c39291  $scratch/sqlite.jar
CHECKSUMS
    watch jdbc "$py" scripts/iceberg/spark_roundtrip.py --output "$out/jdbc" \
        --iceberg-jar "$scratch/iceberg.jar" --sqlite-jar "$scratch/sqlite.jar"
    exit 0
fi

watch classic "$py" scripts/spark/verify.py --profile spark43 --phase s2 --output "$out/classic"
watch batch "$py" scripts/spark/verify.py --profile spark43 --phase s3 --output "$out/batch"
watch dual "$py" scripts/spark/verify.py --profile spark43 --phase s2 \
    --spark-master 'local-cluster[2,1,512]' --output "$out/dual"
"$py" scripts/spark/prepare_connect.py
watch connect-restore dotnet restore src/QEngine.Connect --locked-mode
watch connect-build dotnet build src/QEngine.Connect -c Release --no-restore
watch connect "$py" scripts/spark/test_connect.py --dotnet "$(command -v dotnet)" \
    --server src/QEngine.Connect/bin/Release/net11.0/QEngine.Connect.dll "$out/connect"
