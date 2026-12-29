#!/usr/bin/env bash
# Usage: check-shards.sh
# Fails unless every package with integration tests is in exactly one shard of make test-integration,
# and every test file that only the integration tag builds, but example_test.go, is named *_integration_test.go.
set -euo pipefail
cd "$(dirname "$0")/.."
export LC_ALL=C # one collation for sort and comm

# test_files lists the test files the go tool builds with flags $@, as paths relative to the module root.
test_files() {
  # shellcheck disable=SC2016 # a Go template, not a shell expansion
  go list -e "$@" -f '{{$d := .Dir}}{{range .TestGoFiles}}{{$d}}/{{.}}{{"\n"}}{{end}}{{range .XTestGoFiles}}{{$d}}/{{.}}{{"\n"}}{{end}}' ./... |
    sed "s|^$PWD/|./|" | sort -u
}
all=$(test_files -tags integration)
tagged=$(comm -23 <(printf '%s\n' "$all") <(test_files))

misnamed=$(grep -v -e '_integration_test\.go$' -e '^\./example_test\.go$' <<<"$tagged" || true)
if [ -n "$misnamed" ]; then
  printf 'not named *_integration_test.go, so test-integration skips their specs:\n%s\n' "$misnamed" >&2
  exit 1
fi

listed=$(make -s integration-packages | sort)
twice=$(uniq -d <<<"$listed")
if [ -n "$twice" ]; then
  printf 'in more than one shard:\n%s\n' "$twice" >&2
  exit 1
fi
if ! diff -u --label 'packages with integration tests' --label 'make integration-packages' \
  <({ printf '%s\n' "$tagged"; grep '_integration_test\.go$' <<<"$all" || true; } | grep . | xargs -n1 dirname | sort -u) \
  <(printf '%s\n' "$listed") >&2; then
  exit 1
fi
