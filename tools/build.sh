#!/bin/sh
# Builds ferrorod so that `ferrorod --version` tells the commit, with a `+` when files were changed since. `blood build` alone gives the same program without it.
# usage: tools/build.sh [output [options of blood build]]
set -e
cd "$(dirname "$0")/.."
out=${1:-build/ferrorod}; [ $# = 0 ] || shift
kept=$(mktemp); cp src/commit.blood "$kept"
trap 'cp "$kept" src/commit.blood; rm -f "$kept"' EXIT
trap 'exit 130' INT TERM HUP
commit=$(git rev-parse --short=10 HEAD 2>/dev/null || true)
[ -z "$commit" ] || [ -z "$(git status --porcelain --untracked-files=no)" ] || commit="$commit+"
[ -z "$commit" ] || commit="commit $commit, Blood $(sed -n 's/.*toolchain: "\(.*\)".*/\1/p' package.blood)"
sed "s/COMMIT: str = \"\"/COMMIT: str = \"$commit\"/" "$kept" >src/commit.blood
blood build ferrorod.main --release "$@" -o "$out" </dev/null
