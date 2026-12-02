# Agent guide: simple-workflow-runtime

An embedded, Temporal API compatible workflow engine for one integration (several pods, two versions during a
rollout) on Postgres, MySQL, Oracle, SQL Server or SQLite. Design: [docs/design.md](docs/design.md).

## Layout

| Path | What |
|---|---|
| `engine/` | The engine: `Engine` (entry point), `core/` (history, commands, matching, timers, visibility, reset, versioning), `frontend/` (gRPC services), `store/` (JDBC, dialects, notifications) |
| `engine/src/main/resources/.../schema/` | `postgres.sql`, `mysql.sql`, `oracle.sql`, `mssql.sql` and `sqlite.sql`; keep them in step |
| `loadtest/` | Load driver and database verifier (M5): templates, seeded model, ledger, verifier, plans in `loadtest/plans/` |
| `ballerina/` | The `ballerina/workflow.runtime` package: the engine jar and its JDBC drivers for `ballerina/workflow`'s `EMBEDDED` mode (`bal pack` after `./gradlew :engine:jar`) |
| `ballerina-tests/` | Ballerina integrations run in `EMBEDDED` mode: a smoke run and a rolling update (`run-smoke.sh`, needs a `ballerina/workflow` bala with `EMBEDDED` mode) |
| `docs/design.md` | Design and milestones |

## Commands

| Command | What |
|---|---|
| `./gradlew build` | Compile and run the SQLite tests |
| `SWR_PG_URL=… SWR_MYSQL_URL=… SWR_ORACLE_URL=… ./gradlew test` | Also the Postgres, MySQL and Oracle tests (README shows the containers and URLs) |
| `./gradlew :engine:benchmark -Pargs="postgres 1000 3 2"` | Throughput (database, workflows, activities each, engines) |
| `./gradlew :loadtest:run --args="run plans/sqlite-smoke.yaml"` | Run a load plan and verify every run from the database |
| `./gradlew :engine:installDist` then `engine/build/install/engine/bin/engine --port 7233 --sqlite wf.db` | The engine as a standalone server (for Temporal tools and Temporal-based test suites) |

## Rules

1. **License header.** Every new file starts with the Choreo Labs Apache 2.0 header:
   `Copyright (c) 2026, Choreo Labs LLC. (https://choreolabs.com).` then `Choreo Labs licenses this file to you under
   the Apache License, ...` (the full text is in any existing file). Use the creation year; a year range
   `(2026-2027)` only for a file that keeps being modified. Code adapted from Temporal also names Temporal's MIT
   copyright.
2. **One transaction changes one execution.** Effects on another workflow go through outbox rows in `wf_timers`.
   Lock order is task or timer row, then execution row; execution transactions only insert tasks and timers.
3. **Version skew.** Two engine versions share one schema during a rollout. Schema changes are additive and raise
   `Engine.SCHEMA_LEVEL` only with a migration; new state fields go on `MutableState` (unknown ones are preserved);
   new timer kinds take the next number and raise `MAX_KNOWN_TIMER_KIND`.
4. **Temporal semantics first.** When behavior is unclear, the Temporal Java SDK test server
   (`io.temporal:temporal-test-server` sources) is the reference.
5. **Tests drive the real SDK.** Add coverage through `EngineScenarios` (every database; its histories are replayed
   with Temporal's replayer after each test), `ClusterScenarios` (server databases) or `VersioningScenarios`, and a
   scenario `TemporalParityTest` can compare with Temporal's test server. SQL is written once; what differs per
   database goes through `Dialect` and `Tx` helpers. Run one database's tests at a time;
   an engine change also runs `plans/sqlite-smoke.yaml`, which must verify clean.
6. **Comments** are one line (two at most), `//` only, and say why, not what. Commit, PR and issue titles start with
   a verb; no Co-Authored-By trailer.
