#!/bin/sh
# The checks that need a real Spark, which tools/check.sh cannot do: recording it and replaying it without it, and folders of Delta that both write and read.
# usage: tools/check-with-spark.sh [python [servers.json]]   (after tools/check.sh, which builds ferrorod; see CONTRIBUTING.md)
set -e
cd "$(dirname "$0")/.."
PYTHON=$(command -v "${1:-python3}"); servers=${2:-tests/servers.example.json}
[ -x build/ferrorod ] || { echo "build/ferrorod is not there: run tools/check.sh first"; exit 2; }
export PYTHON PYSPARK_PYTHON="$PYTHON" TZ=UTC
out=$(mktemp -d); trap 'rm -rf "$out"' EXIT
limit=${CHECK_SECONDS:-300}
run() { name=$1; shift; { perl -e 'alarm shift; exec @ARGV' "$limit" "$PYTHON" "$@" >"$out/$name.txt" 2>"$out/$name.err" || echo "$name" >>"$out/bad"; } & }
run order tests/order.py "$servers" "$out/order"
run folders tests/folders.py "$servers"
run replay tests/replay.py "$servers" "$out/replay" tests/from_issues.json
wait
for n in order folders replay; do cut -c1-300 "$out/$n.txt" | tail -20; done
if [ -s "$out/bad" ]; then for n in $(cat "$out/bad"); do echo "FAILED: $n"; tail -15 "$out/$n.err" | cut -c1-300; done; exit 1; fi
