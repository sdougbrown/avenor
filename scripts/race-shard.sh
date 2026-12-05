#!/usr/bin/env bash
# Print the -run regex for one shard of a Go package's top-level tests.
#
# Usage: race-shard.sh <package> <index> <total>
#
# Tests are listed from the package and dealt round-robin to shards, so the
# shards together run every test exactly once and no shard depends on the
# others. Subtest names inherit their parent's match, so only top-level
# Test names are listed.
set -euo pipefail

pkg=${1:?package}
index=${2:?shard index (0-based)}
total=${3:?shard count}

if (( total < 1 || index < 0 || index >= total )); then
  echo "race-shard: index $index is not in [0, $total)" >&2
  exit 2
fi

mapfile -t tests < <(go test "$pkg" -list '^Test' | grep '^Test' | sort)
if (( ${#tests[@]} == 0 )); then
  echo "race-shard: $pkg lists no tests" >&2
  exit 1
fi

pattern=""
for i in "${!tests[@]}"; do
  if (( i % total == index )); then
    pattern+="${pattern:+|}${tests[$i]}"
  fi
done
if [[ -z $pattern ]]; then
  echo "race-shard: shard $index of $total for $pkg has no tests" >&2
  exit 1
fi

printf '^(%s)$\n' "$pattern"
