#!/bin/sh
# Every check that needs no JVM: what real Spark answered is in the files beside the tests. The others are in tools/check-with-spark.sh.
# usage: tools/check.sh [python]   (a Python with tests/requirements.txt)
set -e
cd "$(dirname "$0")/.."; here=$PWD; py=${1:-python3}
out=$(mktemp -d); trap 'rm -rf "$out"' EXIT
"$py" tests/fields.py
blood check --all-errors </dev/null
# No function may get more tangled than it is on main. https://github.com/anveld-dev/bandage
if command -v bandage >/dev/null; then bandage audit --base origin/main --fail-on warn; else echo "bandage is not installed: not looked at how tangled the code is"; fi
blood test </dev/null
blood build ferrorod.main --release --lto full -o build/ferrorod </dev/null
printf '{"ours": ["sh", "-c", "exec %s/build/ferrorod $PORT"]}' "$here" >"$out/servers.json"
# The recorded answers are from a Spark with ten cores.
export FERROROD_CORES=10 TZ=UTC PYSPARK_PYTHON="$(command -v "$py")"
# A rented computer with few cores needs longer than a desk.
limit=${CHECK_SECONDS:-300}
run() { name=$1; shift; { perl -e 'alarm shift; exec @ARGV' "$limit" "$@" >"$out/$name.txt" 2>"$out/$name.err" || { [ $? = 142 ] && echo "$name was stopped after $limit s" >>"$out/$name.err"; echo "$name" >>"$out/bad"; }; } & }
run many "$py" tests/many.py "$here/build/ferrorod \$PORT" 40
run frames "$py" tests/frames.py "$out/servers.json"
run frames-old "$py" tests/frames.py "$out/servers.json" --old
run stories-old "$py" tests/stories.py "$out/servers.json" --old
run stories "$py" tests/stories.py "$out/servers.json"
run classic "$py" tests/classic.py "$out/servers.json"
run sets "$py" tests/sets.py "$out/servers.json"
run kinds "$py" tests/kinds.py "$out/servers.json"
run hostile "$py" -W ignore tests/hostile.py "$here/build/ferrorod"
run errors "$py" -W ignore tests/errors.py "$out/servers.json"
run long build/ferrorod run "$py" -W ignore tests/long.py
run ends "$py" tests/ends.py "$here/build/ferrorod"
run support build/ferrorod run "$py" tests/support.py
run dead build/ferrorod run "$py" -W error tests/dead.py
run suite build/ferrorod run "$py" -m pytest -q -p no:cacheprovider -W error tests/suite
wait
for n in many frames frames-old stories stories-old classic sets kinds errors hostile long ends support dead suite; do grep -A2 '^WRONG' "$out/$n.txt" | cut -c1-600 || true; tail -1 "$out/$n.txt"; done
if [ -s "$out/bad" ]; then for n in $(cat "$out/bad"); do echo "FAILED: $n"; tail -15 "$out/$n.err" | cut -c1-300; done; exit 1; fi
