#!/usr/bin/env bash
# Usage: check-shards-test.sh
# Runs check-shards.sh on copies of the repository: it passes on the repository as it is and on directories the go
# tool ignores, and fails on a package in no shard, whatever its build tag.
set -euo pipefail
cd "$(dirname "$0")/.."

fail=0
copy() {
  local t
  t=$(mktemp -d)
  git ls-files -z | xargs -0 cp --parents -t "$t"
  echo "$t"
}

t=$(copy)
trap 'rm -rf "$t"' EXIT
if ! "$t"/hack/check-shards.sh; then
  echo "FAIL: check-shards.sh fails on the repository as it is" >&2
  fail=1
fi

for d in .claude/worktrees/w/engine .draft/spike _skip/x testdata/x; do
  mkdir -p "$t/$d"
  printf '//go:build integration\n\npackage x_test\n' >"$t/$d/a_integration_test.go"
done
if ! "$t"/hack/check-shards.sh; then
  echo "FAIL: check-shards.sh reads directories the go tool ignores" >&2
  fail=1
fi
rm -r "$t/.claude" "$t/.draft" "$t/_skip" "$t/testdata"

mkdir "$t/newpkg"
for tag in '//go:build integration' '//go:build linux && integration' ''; do
  printf '%s\n\npackage newpkg_test\n' "$tag" >"$t/newpkg/x_integration_test.go"
  if "$t"/hack/check-shards.sh 2>/dev/null; then
    echo "FAIL: check-shards.sh passes with a package in no shard, tag [$tag]" >&2
    fail=1
  fi
done
rm -r "$t/newpkg"

printf '//go:build integration\n\npackage engine_test\n' >"$t/engine/misnamed_test.go"
if "$t"/hack/check-shards.sh 2>/dev/null; then
  echo "FAIL: check-shards.sh passes with an integration file not named *_integration_test.go" >&2
  fail=1
fi
exit "$fail"
