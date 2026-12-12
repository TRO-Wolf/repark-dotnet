#!/usr/bin/env bash
# Independent, bounded Java generation. No Spark session or Python is launched.
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(cd -- "$script_dir/../../.." && pwd)
output_dir=${1:-"$repo_dir/tests/fixtures/iceberg"}
cache_dir=${ICEBERG_FIXTURE_CACHE:-"${XDG_CACHE_HOME:-$HOME/.cache}/qengine-iceberg-fixtures"}
mkdir -p "$cache_dir"
build_dir=$(mktemp -d)
trap 'rm -rf -- "$build_dir"' EXIT
classpath=''
while read -r expected artifact; do
    jar_name=${artifact##*/}
    jar_path="$cache_dir/$jar_name"
    if [[ ! -f "$jar_path" ]]; then
        local_maven="$HOME/.m2/repository/$artifact"
        local_ivy="$HOME/.ivy2/jars/org.apache.iceberg_$jar_name"
        if [[ -f "$local_maven" ]]; then
            cp -- "$local_maven" "$jar_path"
        elif [[ -f "$local_ivy" ]]; then
            cp -- "$local_ivy" "$jar_path"
        else
            curl --fail --location --retry 2 "https://repo.maven.apache.org/maven2/$artifact" -o "$jar_path.part"
            mv -- "$jar_path.part" "$jar_path"
        fi
    fi
    actual=$(sha256sum "$jar_path")
    [[ ${actual%% *} == "$expected" ]] || { echo "Dependency checksum mismatch: $jar_path" >&2; exit 1; }
    classpath="${classpath:+$classpath:}$jar_path"
done < "$script_dir/dependencies.sha256"
df -h -- "$output_dir/.." >&2
javac -J-Xmx192m --release 11 -cp "$classpath" -d "$build_dir" "$script_dir/GenerateFixtures.java"
java -Xms32m -Xmx384m -XX:MaxDirectMemorySize=128m -XX:ActiveProcessorCount=2 \
    -cp "$build_dir:$classpath" GenerateFixtures "$output_dir" "${2:-}"
du -sh -- "$output_dir" >&2
