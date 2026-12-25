#!/usr/bin/env bash
# Builds the page dagrobs serves (go/cmd/dagrobs/page, committed: `go build` needs no node).
#
#   web/build.sh          # generate the readers, type-check, bundle
#   web/build.sh check    # the same, and fail if what is committed is not what comes out
#
# Tools: web/node_modules (npm install), or NODE_MODULES=/another/one.
set -euo pipefail
cd "$(dirname "$0")"
DAGR_REPO="${DAGR_REPO:-$HOME/dev/RethinkingDagr}"
BIN="${NODE_MODULES:-$PWD/node_modules}/.bin"
[ -x "$BIN/esbuild" ] || BIN="$DAGR_REPO/targets/typescript/node_modules/.bin"
OUT=../go/cmd/dagrobs/page
if [ -d "$DAGR_REPO/dagr" ]; then
  PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$DAGR_REPO" python3 -m dagr.cli build --schema page_schema.py
else
  dagr build --schema page_schema.py
fi
"$BIN/tsc" -p .
"$BIN/esbuild" src/app.ts --bundle --minify --format=iife --target=es2022 --outfile="$OUT/app.js" --log-level=warning
cp src/index.html src/style.css "$OUT/"
[ "${1:-}" != check ] || git diff --exit-code --stat -- "$OUT"
