# Simple Workflow Runtime

An embedded workflow engine that speaks the Temporal gRPC API and runs inside the integration process. Pods of an
integration share one database; there is no separate workflow server to deploy.

- **Temporal SDK compatible.** The Temporal Java SDK (worker and client) connects through an in-process gRPC channel.
  The same workflow code runs on Temporal by changing configuration only.
- **The database is the only shared state.** No cluster membership, no pod-to-pod calls. Executions are
  compare-and-swap rows, and tasks and timers are rows claimed with `FOR UPDATE SKIP LOCKED`. A crashed pod's work is
  picked up by the others through Temporal's own timeouts.
- **Postgres or SQLite.** Postgres for several pods; SQLite for a single pod, development and tests.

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

Next: drive the load framework through an integration's HTTP API, and wire the module's CI to run against the engine.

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

## Build and test

Java 21.

```bash
./gradlew build
```

The Postgres tests run when `SWR_PG_URL` is set:

```bash
docker run -d --name swr-pg -e POSTGRES_USER=swr -e POSTGRES_PASSWORD=swr-test -e POSTGRES_DB=swr \
  -p 127.0.0.1:25432:5432 postgres:16
SWR_PG_URL=jdbc:postgresql://localhost:25432/swr ./gradlew test
```

`SWR_TEST_LOGS=1` prints test output; `SWR_LOG_LEVEL=debug` raises the log level.

## License

Apache License 2.0. Copyright (c) 2026, Choreo Labs LLC.
