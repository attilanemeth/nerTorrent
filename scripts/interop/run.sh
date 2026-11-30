#!/bin/sh
set -eu

script_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
python=${PYTHON:-python3}
if ! command -v "$python" >/dev/null 2>&1; then
    echo "Python 3.10+ required. On macOS: brew install python" >&2
    exit 1
fi
exec "$python" -B -u "$script_dir/interop.py" "$@"
