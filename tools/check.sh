#!/bin/sh
# Every check that needs no JVM: what real Spark answered is in the files beside the tests. The others are in tools/check-with-spark.sh.
# usage: tools/check.sh [python]   (a Python with tests/requirements.txt)
set -e
cd "$(dirname "$0")/.."; here=$PWD; py=${1:-python3}
out=$(mktemp -d); trap 'rm -rf "$out"' EXIT
"$py" tests/fields.py
"$py" tests/ways.py
# What is in spec/ is proved, and what its model answers is what Spark answered. Without Lean they say that they looked at nothing.
"$py" tests/spec.py
"$py" tests/referee.py
"$py" tests/tasks.py
"$py" tests/files.py
(cd tests && "$py" lines.py)
"$py" tools/notices.py --check
"$py" measure/measure.py --check
blood check --all-errors </dev/null
# No function may get more tangled than it is on main. https://github.com/anveld-dev/bandage
if command -v bandage >/dev/null; then bandage audit --base origin/main --fail-on warn || { echo "FAILED: bandage"; exit 1; }; else echo "bandage is not installed: not looked at how tangled the code is"; fi
blood test </dev/null
tools/build.sh build/ferrorod --lto full
# A report of a mistake has to say which build it is about.
case "$(build/ferrorod --version)" in *"$(git rev-parse --short=10 HEAD)"*) ;; *) echo "FAILED: --version does not say the commit"; exit 1;; esac
printf '{"ours": ["sh", "-c", "exec %s/build/ferrorod $PORT"]}' "$here" >"$out/servers.json"
# The recorded answers are from a Spark with ten cores.
export FERROROD_CORES=10 TZ=UTC PYSPARK_PYTHON="$(command -v "$py")"
# A rented computer with few cores needs longer than a desk.
limit=${CHECK_SECONDS:-300}
# Written down first; tools/parts.py starts them.
quoted() { for a; do printf " '%s'" "$(printf %s "$a" | sed "s/'/'\\\\''/g")"; done; }
run() { name=$1; shift; printf '%s\t%s\n' "$name" "$(quoted "$@")" >>"$out/list"; }
run many "$py" tests/many.py "$here/build/ferrorod \$PORT" 40
# The long ones first, so that no core waits for them at the end.
run suite build/ferrorod run "$py" -m pytest -q -p no:cacheprovider -W error tests/suite
# Looking must not change what is looked at.
run suite-told env FERROROD_TIES="$out/suite-told.jsonl" build/ferrorod run "$py" -m pytest -q -p no:cacheprovider -W error tests/suite
run frames "$py" tests/frames.py "$out/servers.json"
run frames-old "$py" tests/frames.py "$out/servers.json" --old
run stories-old "$py" tests/stories.py "$out/servers.json" --old
run stories "$py" tests/stories.py "$out/servers.json"
# The answer does not depend on the way: the same questions as if every table were large, and as if none were. See docs/paths.md.
for way in large small; do for n in frames stories; do run "$n-$way" env FERROROD_PATHS=$way "$py" tests/$n.py "$out/servers.json"; done; done
for way in default large small; do run "referee-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/referee.py ours; done
for way in default large small; do run "tasks-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/tasks.py ours; done
for way in default large small; do run "agree-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/agree.py ours; done
for way in default large small; do run "marks-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/marks.py ours; done
for way in large small; do run "sums-$way" env FERROROD_PATHS=$way build/ferrorod run "$py" -m pytest -q -p no:cacheprovider -W error tests/suite/test_lost_sums.py; done
for way in default large small; do for n in 10 1; do run "stored-$n-$way" env FERROROD_CORES=$n FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/stored.py $n; done; done
for way in default large small; do for n in 10 1; do run "disk-$n-$way" env FERROROD_CORES=$n FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/disk.py $n; done; done
for n in 10 1; do run "sides-$n" env FERROROD_TIES_FAIL=rows FERROROD_CORES=$n build/ferrorod run "$py" -W ignore tests/sides.py $n; done
run snapshots-classic env FERROROD_CORES=2 build/ferrorod run "$py" -W ignore tests/snapshots.py classic
run snapshots-connect env FERROROD_CORES=2 "$py" -W ignore tests/snapshots.py connect "$here/build/ferrorod"
run places env FERROROD_CORES=4 build/ferrorod run "$py" -W ignore tests/places.py 4
run sums build/ferrorod run "$py" -W ignore tests/places.py 10
run classic "$py" tests/classic.py "$out/servers.json"
run sets "$py" tests/sets.py "$out/servers.json"
run kinds "$py" tests/kinds.py "$out/servers.json"
run rounds "$py" -W ignore tests/rounds.py "$out/servers.json"
for way in default large small; do run "ties-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) "$py" -W ignore tests/ties.py "$out/servers.json"; done
# What was answered stays answered: see tests/readers.py --keep.
for way in default large; do run "readers-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/readers.py $way; done
# With one core and one partition, as most suites run, and with ten and two hundred.
run nested-one build/ferrorod run "$py" -W ignore tests/nested.py 'local[1]' 1
run nested-many build/ferrorod run "$py" -W ignore tests/nested.py 'local[10]' 200
# What Spark looks at before the sides of a join meet, and which of two zeros it asks with.
for way in default large; do
  run "unmet-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/unmet.py ours
  run "zeros-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/zeros.py ours
  run "walls-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/walls.py ours
  run "empties-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/empties.py ours
  run "upper-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/upper.py ours
  run "joins-$way" env FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/joins.py ours
  run "unmet-told-$way" env FERROROD_TIES_FAIL=1 FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/unmet.py told
done
run empties-told env FERROROD_TIES_FAIL=1 build/ferrorod run "$py" -W ignore tests/empties.py told
run joins-told env FERROROD_TIES_FAIL=1 build/ferrorod run "$py" -W ignore tests/joins.py told
# What the question leaves open is told: each answer that is not the one of Spark is among these.
for way in default large small; do for n in joins:luck luck:ours; do
  run "${n%:*}-luck-$way" env FERROROD_TIES="$out/${n%:*}-luck-$way.jsonl" FERROROD_TIES_LUCK=1 FERROROD_PATHS=$(echo $way | sed s/default//) build/ferrorod run "$py" -W ignore tests/${n%:*}.py ${n#*:}
done; done
run report "$py" -W ignore tests/report.py "$here/build/ferrorod"
# What changes with another order was reported.
run shuffle "$py" -W ignore tests/shuffle.py "$here/build/ferrorod"
run asks build/ferrorod run "$py" -W ignore tests/asks.py
run verdicts build/ferrorod run "$py" -W ignore tests/verdicts.py 2 4
run stops build/ferrorod run "$py" -W ignore tests/stops.py
# Views over views: what Spark answered, and the same answer as from one query.
run programs env FERROROD="$here/build/ferrorod" "$py" tests/programs.py recorded
for n in "1 0 120" "2 120 250"; do set -- $n; run "programs-$1" env FERROROD="$here/build/ferrorod" "$py" tests/programs.py $n; done
run settings build/ferrorod run "$py" -W ignore tests/settings.py
run hostile "$py" -W ignore tests/hostile.py "$here/build/ferrorod"
run errors "$py" -W ignore tests/errors.py "$out/servers.json"
run long build/ferrorod run "$py" -W ignore tests/long.py
run ends "$py" tests/ends.py "$here/build/ferrorod"
run memory "$py" -W ignore tests/memory.py "$here/build/ferrorod"
run rest "$py" -W ignore tests/rest.py "$here/build/ferrorod"
# Why assertDataFrameEqual failed, against all ways to pair small tables.
run stars build/ferrorod run "$py" -W ignore tests/stars.py
run rows build/ferrorod run "$py" -W ignore tests/rows.py
run holds build/ferrorod run "$py" -W ignore tests/holds.py
run by-name build/ferrorod run "$py" -W error tests/by_name.py
run by-name-connect env SPARK_API_MODE=connect build/ferrorod run "$py" -W error tests/by_name.py
run holds-connect env HOLDS_CONNECT=1 build/ferrorod run "$py" -W ignore tests/holds.py
run holds-large env FERROROD_PATHS=large build/ferrorod run "$py" -W ignore tests/holds.py 120
run support build/ferrorod run "$py" tests/support.py
run wheel "$py" tests/wheel.py build/ferrorod
run dead build/ferrorod run "$py" -W error tests/dead.py
mkdir "$out/own"; run together env TMPDIR="$out/own" build/ferrorod run "$py" -W ignore tests/together.py
run databricks env FERROROD_DIALECT=databricks FERROROD_CATALOGS=dev build/ferrorod run "$py" -m pytest -q -p no:cacheprovider -W error tests/databricks
"$py" tools/parts.py "$out" "$limit"
for n in programs programs-1 programs-2 many frames frames-old frames-large frames-small stories stories-old stories-large stories-small referee-default referee-large referee-small tasks-default tasks-large tasks-small agree-default agree-large agree-small marks-default marks-large marks-small snapshots-classic snapshots-connect sums-large sums-small places sums classic sets kinds rounds ties-default ties-large ties-small readers-default readers-large nested-one nested-many empties-default empties-large upper-default upper-large joins-default joins-large joins-told empties-told unmet-default unmet-large unmet-told-default unmet-told-large zeros-default zeros-large report asks settings stops errors hostile long ends memory rest rows holds holds-connect by-name by-name-connect support wheel dead together suite suite-told databricks; do grep -A2 '^WRONG' "$out/$n.txt" | cut -c1-600 || true; tail -1 "$out/$n.txt"; done
if [ -s "$out/bad" ]; then for n in $(cat "$out/bad"); do echo "FAILED: $n"; grep -hE "^(FAILED|ERROR|WRONG|E  )" "$out/$n.txt" | head -20 | cut -c1-600; echo "the last that $n said:"; tail -3 "$out/$n.txt" | cut -c1-300; tail -15 "$out/$n.err" | cut -c1-300; done; exit 1; fi
# Last and alone, since it measures.
build/ferrorod run "$py" -W ignore tests/grows.py || { echo "FAILED: grows"; exit 1; }
