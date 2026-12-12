#!/usr/bin/env bash
# Run local data tests with no network interface except loopback. Fail closed
# when Linux user/network namespaces are unavailable. Install dependencies first.
set -euo pipefail
if (( $# == 0 )); then
    echo "Usage: $0 command [arguments ...]" >&2
    exit 2
fi
umask 077
home=$(mktemp -d)
trap 'rm -rf -- "$home"' EXIT
env -i PATH="$PATH" HOME="$home" TMPDIR="${TMPDIR:-/tmp}" LANG=C.UTF-8 \
    DOTNET_PROCESSOR_COUNT="${DOTNET_PROCESSOR_COUNT:-5}" POLARS_MAX_THREADS="${POLARS_MAX_THREADS:-5}" \
    DOTNET_NOLOGO=1 DOTNET_CLI_TELEMETRY_OPTOUT=1 AWS_EC2_METADATA_DISABLED=true PYTHONDONTWRITEBYTECODE=1 SPARK_LOCAL_IP=127.0.0.1 \
    unshare -Urn bash -euc '
        ip link set lo up
        [[ $(ip -o link show | cut -d: -f2) == " lo" ]]
        echo "Offline data test: $(ip -o link show | cut -d: -f2), $(readlink /proc/self/ns/net)" >&2
        exec "$@"
    ' offline "$@"
