#!/usr/bin/env bash
# Run the installed QEngine wheel against the local Spark and Iceberg profiles.
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: scripts/verify_integrations.sh --output NEW_DIRECTORY

Run Spark 3.5 and 4.3 Classic, two Spark 3.5 executor JVMs, Spark Connect,
Iceberg catalog tests and the Spark 3.5 Iceberg JDBC round trip. Each Python
environment must already contain the same QEngine wheel and its lane dependencies.

Configure paths with INTEGRATION_ROOT, SPARK35_PYTHON, SPARK43_PYTHON,
ICEBERG_PYTHON, JAVA35_HOME, JAVA43_HOME, DOTNET, CONNECT_SERVER,
ICEBERG_JAR, SQLITE_JAR or WATCH_PYTHON.
EOF
}

die() {
    printf '%s\n' "$*" >&2
    exit 2
}

if [[ $# == 1 && $1 == --help ]]; then
    usage
    exit 0
fi
if [[ $# != 2 || $1 != --output || -z $2 ]]; then
    usage >&2
    exit 2
fi
[[ -z ${QENGINE_CLI:-} && -z ${PYTHONPATH:-} ]] ||
    die 'Unset QENGINE_CLI and PYTHONPATH to qualify the installed wheel.'
unset QENGINE_CLI PYTHONPATH
export PYTHONNOUSERSITE=1 SPARK_LOCAL_IP=127.0.0.1 TZ=UTC DOTNET_NOLOGO=1
export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:--XX:ActiveProcessorCount=4}"

[[ ! -e $2 && ! -L $2 ]] || die "Evidence directory already exists: $2"
output=$(realpath -m -- "$2")
root=$(cd -- "$(dirname -- "$0")/.." && pwd)
cd -- "$root"

integration_root=${INTEGRATION_ROOT:-"$root/.tools/integration"}
spark35=${SPARK35_PYTHON:-"$integration_root/spark35/bin/python"}
spark43=${SPARK43_PYTHON:-"$integration_root/spark43/bin/python"}
iceberg=${ICEBERG_PYTHON:-"$integration_root/ice/bin/python"}
java35=${JAVA35_HOME:-/usr/lib/jvm/zulu-17-amd64}
java43=${JAVA43_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}
dotnet=${DOTNET:-"$root/.tools/dotnet/dotnet"}
connect=${CONNECT_SERVER:-"$root/src/QEngine.Connect/bin/Release/net11.0/QEngine.Connect.dll"}
iceberg_jar=${ICEBERG_JAR:-"$integration_root/iceberg-spark-runtime-3.5_2.12-1.10.0.jar"}
sqlite_jar=${SQLITE_JAR:-"$integration_root/sqlite-jdbc.jar"}
watch_python=${WATCH_PYTHON:-python3}

[[ ! -e $output && ! -L $output ]] || die "Evidence directory already exists: $output"
for executable in "$spark35" "$spark43" "$iceberg" "$java35/bin/java" "$java43/bin/java" "$dotnet"; do
    [[ -x $executable ]] || die "Missing executable: $executable"
done
for input in "$connect" "$iceberg_jar" "$sqlite_jar"; do
    [[ -f $input ]] || die "Missing input: $input"
done
command -v -- "$watch_python" >/dev/null || die "Missing resource watcher interpreter: $watch_python"

wheel_identity() {
    "$1" -I - <<'PY'
from hashlib import sha256
from importlib.metadata import distribution
from importlib.util import find_spec
import json
import os
from pathlib import Path
import sys

assert sys.version_info[:2] == (3, 12), f"Python 3.12 required: {sys.executable}"
dist = distribution("qengine")
direct = json.loads(dist.read_text("direct_url.json") or "{}")
assert dist.read_text("WHEEL") and not direct.get("dir_info", {}).get("editable"), "Install a QEngine wheel"
package = Path(dist.locate_file("qengine")).resolve()
assert Path(sys.prefix).resolve() in package.parents, f"QEngine lies outside the Python environment: {package}"
assert Path(find_spec("qengine").origin).resolve() == package / "__init__.py", "QEngine resolves outside the wheel"
host = package / "_bin" / "QEngine.Cli"
assert host.is_file() and os.access(host, os.X_OK), f"Bundled QEngine host missing: {host}"
records = sorted(f"{file}={file.hash.mode}:{file.hash.value}" for file in dist.files or ()
                 if file.parts[0] == "qengine" and file.hash)
assert records, "Wheel package hashes are unavailable"
print(json.dumps({"version": dist.version, "package_record_sha256": sha256("\n".join(records).encode()).hexdigest(),
                  "native_host_sha256": sha256(host.read_bytes()).hexdigest()}, sort_keys=True))
PY
}

installed=$(wheel_identity "$spark35")
for interpreter in "$spark43" "$iceberg"; do
    [[ $(wheel_identity "$interpreter") == "$installed" ]] || die "QEngine wheel differs in $interpreter"
done

mkdir -p -- "$(dirname -- "$output")"
mkdir -- "$output"
mkdir -- "$output/resources" "$output/iceberg-catalog"
printf '%s\n' "$installed" > "$output/installed-wheel.json"
printf 'gate\tstatus\n' > "$output/status.tsv"

failed=0
gate() {
    local name=$1
    shift
    printf '\nRunning %s\n' "$name"
    if "$watch_python" scripts/ci/watch_resources.py \
        --report "$output/resources/$name.json" --disk-path "$output" -- "$@"; then
        printf '%s\tpassed\n' "$name" >> "$output/status.tsv"
    else
        printf '%s\tfailed\n' "$name" >> "$output/status.tsv"
        failed=1
    fi
}

gate spark35 env JAVA_HOME="$java35" PYSPARK_PYTHON="$spark35" "$spark35" scripts/spark/verify.py \
    --profile spark35 --output "$output/spark35"
gate spark43 env JAVA_HOME="$java43" PYSPARK_PYTHON="$spark43" "$spark43" scripts/spark/verify.py \
    --profile spark43 --output "$output/spark43"
gate spark35-dual env JAVA_HOME="$java35" PYSPARK_PYTHON="$spark35" "$spark35" scripts/spark/verify.py \
    --profile spark35 --phase s2 --spark-master 'local-cluster[2,1,512]' --output "$output/spark35-dual"
gate connect43 env -u JAVA_HOME "$spark43" scripts/spark/test_connect.py \
    --dotnet "$dotnet" --server "$connect" "$output/connect43"
gate iceberg-catalog env -u JAVA_HOME "$iceberg" -m pytest -q scripts/iceberg \
    --junitxml "$output/iceberg-catalog/junit.xml"
gate iceberg-jdbc env JAVA_HOME="$java35" PYSPARK_PYTHON="$spark35" "$spark35" scripts/iceberg/spark_roundtrip.py \
    --output "$output/iceberg-jdbc" --iceberg-jar "$iceberg_jar" --sqlite-jar "$sqlite_jar"

printf '\nEvidence: %s\n' "$output"
cat -- "$output/status.tsv"
exit "$failed"
