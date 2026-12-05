# pgotlp

Go library that runs SQL queries against PostgreSQL and exports the results as OpenTelemetry metrics, events and logs over OTLP. Spec: `docs/design/` (start at its README); read only the sections a task needs. If code must differ from it, stop and ask.

## Hard rules (failures even if everything else works)
- A fault in the library (a query, a panic, an unreachable collector) never blocks or crashes the host process: panics are recovered and reported, every call into PostgreSQL and the exporter has a timeout.
- The library connects only with the credentials the caller gives it, runs queries in read-only transactions, and never logs a secret value.
- Memory and series counts are bounded: every cap, timeout, bounded retry and panic recovery stays.
- The public API changes only through an approved plan; every exported identifier has a doc comment.

## Code and tests
- The least code that meets the criteria. Reuse a dependency's hooks before writing machinery; delete what a fix makes dead.
- Before a security fix, name the attacker, the rights they need and what they gain beyond them. An attacker who already holds admin rights gets documentation, not code.
- One test per criterion or fixed bug, written first. `make build test test-integration lint` and `git status --porcelain` empty.
- Targets: PostgreSQL 18 and 19, the latest OpenTelemetry Go SDK, OTLP over gRPC and HTTP.
- Comments: one short line on what the code does or a non-obvious constraint.

## Process: design, spike, plan, build, done
- Spike: answer every unknown before the plan.
- Plan: tasks with acceptance criteria that pass or fail, with exact expected results. Frozen once approved.
- Build: for each task, implement, run the tests of its criteria, commit.
- Done: static gate, integration tests on every target and CI, one review, then fix rounds until no bug is open and every criterion passes.
