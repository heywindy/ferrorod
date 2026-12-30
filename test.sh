#!/bin/sh
# Builds and runs every check that needs no rival: unit tests, sessions side by side, and recording and replaying a real Spark.
# usage: test.sh python servers.json questions.json book-folder
set -e
cd "$(dirname "$0")"; here=$PWD
export PATH="$HOME/.blood/bin:$PATH"
"$1" tests/fields.py
blood check --all-errors </dev/null
blood test </dev/null
blood build ferrorod.main --release -o build/ferrorod </dev/null
export TZ=UTC
run() { perl -e 'alarm 90; exec @ARGV' "$@" 2>/dev/null; }
run "$1" tests/many.py "$here/build/ferrorod \$PORT" 40 & many=$!
run "$1" tests/order.py "$2" "$4-order" & order=$!
run "$1" tests/frames.py "$2" >"$4-frames.txt" & frames=$!
run "$1" tests/stories.py "$2" >"$4-stories.txt" & stories=$!
run "$1" tests/folders.py "$2" >"$4-folders.txt" 2>/dev/null & folders=$!
run "$1" tests/classic.py "$2" >"$4-classic.txt" & classic=$!
run "$here/build/ferrorod" run "$1" -m pytest -q -p no:cacheprovider tests/suite >"$4-suite.txt" & suite=$!
run "$1" tests/replay.py "$2" "$4" "$3" >"$4.txt" & replay=$!
bad=0; wait $many || bad=1; wait $frames || bad=1; wait $order || bad=1; wait $stories || bad=1; wait $folders || bad=1; wait $classic || bad=1; wait $suite || bad=1; wait $replay || bad=1
cut -c1-300 "$4-frames.txt" | tail -30
cut -c1-300 "$4-stories.txt" | tail -20
cut -c1-300 "$4-folders.txt" | tail -20
cut -c1-300 "$4-classic.txt" | tail -20
cut -c1-300 "$4-suite.txt" | tail -20
cut -c1-300 "$4.txt" | tail -40
exit $bad
