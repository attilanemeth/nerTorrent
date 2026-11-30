#!/bin/sh
set -eu

script_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
python=${PYTHON:-python3}
if ! "$python" -B -c 'import sys; sys.exit(sys.version_info < (3, 10))'; then
    echo 'Python 3.10+ is required. Set PYTHON to the interpreter with libtorrent 2.1.3.' >&2
    exit 1
fi
exec "$python" -B "$script_dir/compare.py" "$@"
