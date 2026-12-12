#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(cd -- "$script_dir/../../.." && pwd)
output_dir=${1:-"$repo_dir/tests/fixtures/iceberg"}
cache_dir=${ICEBERG_FIXTURE_CACHE:-"${XDG_CACHE_HOME:-$HOME/.cache}/qengine-iceberg-fixtures"}
build_dir=$(mktemp -d)
trap 'rm -rf -- "$build_dir"' EXIT
classpath=''
while read -r expected artifact; do
    jar_path="$cache_dir/${artifact##*/}"
    [[ -f "$jar_path" ]] || { echo "Run generate.sh first to populate the pinned dependency cache" >&2; exit 1; }
    actual=$(sha256sum "$jar_path")
    [[ ${actual%% *} == "$expected" ]] || { echo "Dependency checksum mismatch" >&2; exit 1; }
    classpath="${classpath:+$classpath:}$jar_path"
done < "$script_dir/dependencies.sha256"
javac -J-Xmx192m --release 11 -cp "$classpath" -d "$build_dir" "$script_dir/GenerateFixtures.java" "$script_dir/GeneratePartitionFixtures.java"
java -Xms32m -Xmx256m -XX:MaxDirectMemorySize=96m -XX:ActiveProcessorCount=2 \
    -cp "$build_dir:$classpath" GeneratePartitionFixtures "$output_dir" "${2:-}"
