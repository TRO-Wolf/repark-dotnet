#!/usr/bin/env bash
# Use identical isolated tools locally and in CI. The integration jobs also
# check library annotations against the dependencies of each runtime profile.
set -euo pipefail
cd "$(dirname "$0")/.."
unset PYTHONPATH MYPYPATH
ruff=(uvx --python 3.12 ruff@0.17.6)
mypy=(uvx --python 3.12 --with pytest==9.2.0 mypy@2.4.1 --config-file mypy.ini)
if [[ $# -ne 0 ]]; then
    if [[ $# -ne 3 || $1 != --profile ]]; then
        echo "Usage: $0 [--profile spark43|iceberg-spark|ice /path/to/python]" >&2
        exit 2
    fi
    case "$2" in
        spark43) helpers=(scripts/spark) ;;
        # Check the JDBC oracle against real PySpark types, including the native mutation comparisons.
        iceberg-spark) helpers=(scripts/iceberg/spark_roundtrip.py scripts/iceberg/_sql_merge.py) ;;
        ice) helpers=(scripts/iceberg scripts/ci) ;;
        *) echo "Unknown type-check profile: $2" >&2; exit 2 ;;
    esac
    exec "${mypy[@]}" --no-warn-unused-configs --python-executable "$3" python "${helpers[@]}"
fi

"${ruff[@]}" check .
"${ruff[@]}" format --check .
"${mypy[@]}"
# Consumers can install the library on Python 3.10. Tooling targets 3.12.
"${mypy[@]}" --python-version 3.10 --no-warn-unused-configs python
