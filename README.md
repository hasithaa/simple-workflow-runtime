# Simple Workflow Runtime

An embedded workflow engine that speaks the Temporal gRPC API and runs inside the integration process. Pods of an
integration share one database; there is no separate workflow server to deploy.

- **Temporal SDK compatible.** The Temporal Java SDK (worker and client) connects through an in-process gRPC channel.
  The same workflow code runs on Temporal by changing configuration only.
- **The database is the only shared state.** No cluster membership, no pod-to-pod calls. Executions are
  compare-and-swap rows, and tasks and timers are rows claimed with `FOR UPDATE SKIP LOCKED`. A crashed pod's work is
  picked up by the others through Temporal's own timeouts.
- **Postgres, MySQL, Oracle, SQL Server or SQLite.** Postgres, MySQL 8.0.17+, Oracle 19c+ or SQL Server 2019+ for
  several pods; SQLite for a single pod, development and tests. Only SQLite's driver is built in; the integration
  brings the others (`ballerinax/postgresql.driver`, `mysql.driver`, `oracledb.driver`, `mssql.driver`).

Design: [docs/design.md](docs/design.md).

## Status

M1 (core loop), M2 (workflow interaction), M3 (visibility, reset, throughput), M4 (worker versioning), M5 (load and
verification framework) and M6 (Ballerina integration) are done. Working against the real
Temporal Java SDK 1.32 on both databases:

- start with id reuse and conflict policies, request-id dedup, signal-with-start, cancel and terminate
- workflow tasks with timeouts, failures and retries; sticky queues with partial history and a fallback to the
  normal queue
- activities with retries, backoff, non-retryable failures, all four timeouts, heartbeats and cancellation
- durable timers, markers, search attribute and memo upserts, run timeouts
- signals, consistent queries, updates (accept, reject, complete)
- child workflows with parent-close policies, signalling and cancelling other workflows, continue-as-new
- `ListWorkflowExecutions`, `CountWorkflowExecutions`, `ListOpen/ClosedWorkflowExecutions` and `Scan` with the query
  subset (`= != < <= > >=`, `STARTS_WITH`, `IN`, `BETWEEN`, `IS [NOT] NULL`, `AND`, `OR`, `NOT`, `ORDER BY`) over
  system and custom search attributes; operator `Add/Remove/ListSearchAttributes`
- `ResetWorkflowExecution`: rebuilds pending work from history, re-applies later signals, terminates the running run
- several engines on one Postgres database with `LISTEN/NOTIFY` wake-ups: any engine serves the API, queries and
  updates are answered by whichever engine has the worker, and an engine killed mid-activity is recovered
- rolling-deployment safety between engine versions: unknown state fields and timer kinds are preserved, and a newer
  schema refuses an older engine
- worker versioning (Temporal Worker Deployments): automatic or manual promotion, runs pinned to their version for
  workflow, activity and query tasks, auto-upgrade runs, safe upgrade of pinned runs by replay on the new code, and
  `CURRENT`/`DRAINING`/`DRAINED` status per version
- a load and verification framework (`loadtest/`): seeded plans run single, human-task and event-driven templates
  with reordered, duplicate, late and partial events, wrong correlation, failures and engine crashes, then verify every
  run from the database alone (`./gradlew :loadtest:run --args="run plans/sqlite-smoke.yaml"`)

Throughput numbers and how to measure them: [docs/design.md](docs/design.md#9-throughput)
(`./gradlew :engine:benchmark -Pargs="postgres 1000 3 2"`).

- the `ballerina/workflow.runtime` package for `ballerina/workflow`'s `EMBEDDED` mode
  ([ballerina/README.md](ballerina/README.md)); the module's own integration suite passes against the engine
  (193 of 193), and a rolling update through the module moves compatible runs and keeps conflicting ones
- the engine as a standalone server on a TCP port (`EngineServer`), for Temporal tools and test suites
- integration isolation: each namespace records the integration that owns it, and another integration is refused
  at start (versions of the same integration share it). In `EMBEDDED` mode each integration gets its own namespace
  by default, so integrations can share one database without taking each other's work
  (`ballerina-tests/run-shared-schema.sh`)
- data retention: every engine sweeps once a minute and deletes all rows of runs closed longer ago than the
  namespace's retention (default 30 days, `0` keeps them forever; `Engine.Builder.retention`, the `retentionDays`
  embedded setting, `--retention-days`). Running workflows are never touched; a changed retention applies to runs
  that already closed

## Not supported

The engine serves what `ballerina/workflow` uses. These Temporal features are out of scope; the module exposes none
of them, and an integration that needs them runs on Temporal:

| Temporal feature | Here |
|---|---|
| Schedules and cron workflows | Not supported; a cron start is refused (workflows can still loop on timers) |
| Nexus (cross-namespace operations) | Not supported |
| Batch operations (bulk signal, cancel, terminate, reset) | Not supported |
| Multi-cluster replication | Not supported; one database, with its own backup and failover |
| Full visibility query language, Elasticsearch | A subset compiled to SQL |
| Workflow start delay | Not supported |
| Archival of closed runs to blob storage | Roadmap; today closed runs are deleted at retention |

## Roadmap

- Archival: export closed runs' history to files or object storage before retention deletes them
- Drive the load framework through an integration's HTTP API, and wire the module's CI to run against the engine

## Use

```java
Engine engine = Engine.builder()
        .postgres("jdbc:postgresql://db:5432/workflow", "workflow", password)   // or .sqlite("workflow.db")
        .build()
        .start();

WorkflowServiceStubs stubs = WorkflowServiceStubs.newServiceStubs(
        WorkflowServiceStubsOptions.newBuilder().setChannel(engine.newChannel()).build());
WorkflowClient client = WorkflowClient.newInstance(stubs);
// Workers and clients are used exactly as with a Temporal server.
```

The engine creates its tables (`wf_*`) on start unless `manageSchema(false)` is set.

From Ballerina, import `ballerina/workflow.runtime` and set `mode = "EMBEDDED"`; see
[examples/expense-approval](examples/expense-approval), an HTTP integration with a durable approval workflow.

## Build and test

Java 21.

```bash
./gradlew build
```

The Postgres, MySQL and Oracle tests run when their URL is set:

```bash
docker run -d --name swr-pg -e POSTGRES_USER=swr -e POSTGRES_PASSWORD=swr-test -e POSTGRES_DB=swr \
  -p 127.0.0.1:25432:5432 postgres:16
docker run -d --name swr-mysql -e MYSQL_ROOT_PASSWORD=swr-test -e MYSQL_DATABASE=swr -e MYSQL_USER=swr \
  -e MYSQL_PASSWORD=swr-test -p 127.0.0.1:23306:3306 mysql:8.4
docker run -d --name swr-oracle -e ORACLE_PASSWORD=swr-admin -e APP_USER=swr -e APP_USER_PASSWORD=swr-test \
  -p 127.0.0.1:21521:1521 gvenzl/oracle-free:23-slim-faststart
# SQL Server engine on ARM; create database swr with READ_COMMITTED_SNAPSHOT ON and a login swr
docker run -d --name swr-mssql -e ACCEPT_EULA=1 -e MSSQL_SA_PASSWORD='Swr-test-2026!' -p 21434:1433 \
  mcr.microsoft.com/azure-sql-edge:latest
SWR_PG_URL=jdbc:postgresql://localhost:25432/swr \
SWR_MYSQL_URL=jdbc:mysql://localhost:23306/swr \
SWR_ORACLE_URL=jdbc:oracle:thin:@localhost:21521/FREEPDB1 \
SWR_MSSQL_URL='jdbc:sqlserver://localhost:21434;databaseName=swr;encrypt=false' SWR_MSSQL_PASSWORD='Swr-test-2026!' \
./gradlew test
```

On a small machine, run one database at a time (`--tests '*Mysql*'` and so on) and stop the containers not in use.

What the tests check, on every database:

- 41 scenarios through the real Temporal Java SDK, and the same scenarios again with workers that have no workflow
  cache (every workflow task replays the whole history)
- after every scenario, each history the engine wrote is replayed with Temporal's `WorkflowReplayer` against the same
  workflow code
- `TemporalParityTest` runs scenarios on the engine and on Temporal's own test server and compares what both recorded
- chaos load plans (crashed engines, reordered, duplicate, late and partial events) verified from the database

Chaos load plans for each database: `plans/postgres-chaos.yaml`, `plans/mysql-chaos.yaml`, `plans/oracle-chaos.yaml`,
`plans/mssql-chaos.yaml`. Ballerina integrations as two pods on each database, through the driver packages:
`ballerina-tests/run-databases.sh`.

`SWR_TEST_LOGS=1` prints test output; `SWR_LOG_LEVEL=debug` raises the log level.

## License

Apache License 2.0. Copyright (c) 2026, Choreo Labs LLC.
