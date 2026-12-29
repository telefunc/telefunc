#!/bin/sh
# Checks the proof (Shield.lean) and makes the proven program: ./build.sh <folder>. Needs Lean 4.37, https://lean-lang.org
set -e
cd "$(dirname "$0")"
out="${1:?the folder for the program}"
lean -o "$out/Shield.olean" -c "$out/Shield.c" Shield.lean
LEAN_PATH="$out" lean -c "$out/Program.c" Program.lean
leanc -O3 -DNDEBUG -o "$out/shield" "$out/Shield.c" "$out/Program.c"
