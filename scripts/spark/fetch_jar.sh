#!/usr/bin/env bash
# Fetch a pinned Maven Central artifact: fetch_jar.sh DEST MAVEN_PATH SHA256
#
# A copy in REPARK_JAR_CACHE is used when its SHA-256 matches. Otherwise each
# mirror in REPARK_MAVEN_MIRRORS is tried in turn. Every copy is checked
# against the pinned digest before use, so a mirror cannot change the bytes.
set -euo pipefail
dest=${1:?Specify the destination}
path=${2:?Specify the Maven path}
sha=${3:?Specify the SHA-256}
name=${path##*/}
cache=${REPARK_JAR_CACHE:-${QENGINE_JAR_CACHE:-}}
read -r -a mirrors <<<"${REPARK_MAVEN_MIRRORS:-${QENGINE_MAVEN_MIRRORS:-https://repo.maven.apache.org/maven2 https://maven-central.storage-download.googleapis.com/maven2}}"

matches() {
    [[ -f $1 ]] && sha256sum --check --status - <<<"$sha  $1"
}

if [[ -n $cache ]] && matches "$cache/$name"; then
    cp -- "$cache/$name" "$dest"
    exit 0
fi

part="$dest.part"
trap 'rm -f -- "$part"' EXIT
for mirror in "${mirrors[@]}"; do
    # Maven Central answers shared runner addresses with HTTP 429 under load.
    # curl retries that with exponential backoff before the next mirror.
    if curl --fail --silent --show-error --location --retry 5 -o "$part" "$mirror/$path" && matches "$part"; then
        mv -- "$part" "$dest"
        if [[ -n $cache ]]; then
            mkdir -p -- "$cache"
            cp -- "$dest" "$cache/$name"
        fi
        exit 0
    fi
    printf 'No verified %s from %s\n' "$name" "$mirror" >&2
done
exit 1
