#!/usr/bin/env bash
# Produce the contender bundle on an AL2023 aarch64 host (CodeBuild or local
# Docker). Downloads the freethreaded CPython 3.14 standalone build, installs
# runtime deps into it, and refreshes the vendored archiver from src/.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
PY_URL="https://github.com/astral-sh/python-build-standalone/releases/download/20260602/cpython-3.14.5%2B20260602-aarch64-unknown-linux-gnu-freethreaded-install_only_stripped.tar.gz"

# Stage on the same filesystem as $HERE so the final move is a same-device
# rename. Extracting under /tmp and mv'ing into a Docker bind mount triggers a
# cross-device copy that fails when merging into pre-existing dirs.
PBS="$HERE/.pbs"
rm -rf "$HERE/runtime" "$PBS" && mkdir -p "$PBS"
curl -fsSL "$PY_URL" -o "$PBS/py.tgz"
tar -xzf "$PBS/py.tgz" -C "$PBS"
mv "$PBS/python" "$HERE/runtime"
rm -rf "$PBS"

# No pip deps: the contender uses the stdlib raw S3 client (archiver.raw_s3),
# so the bundle is interpreter + our vendored code only -- no boto3. This is the
# memory win that lets the no-GIL build fit 512 MB at useful concurrency.

if [ -d "$HERE/../../../src/archiver" ]; then
  rm -rf "$HERE/archiver"
  cp -R "$HERE/../../../src/archiver" "$HERE/archiver"
fi

find "$HERE/runtime" "$HERE/archiver" -name '__pycache__' -type d -prune -exec rm -rf {} + 2>/dev/null || true
du -sh "$HERE/runtime"
echo "bundle ready at $HERE"
