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

Milestone M1 (core loop) is in progress. Working against the real Temporal Java SDK 1.32 on both databases:

- start (id reuse/conflict policies, request-id dedup), workflow tasks, workflow-task timeouts and failures
- activities with retries, backoff, non-retryable failures, and start-to-close, schedule-to-start,
  schedule-to-close and heartbeat timeouts; heartbeats and cancellation
- durable timers, markers, search attribute and memo upserts, complete/fail/cancel workflow, run timeouts
- events that arrive during a running workflow task are buffered, as Temporal does
- `GetWorkflowExecutionHistory` (including the long-poll for results) and `DescribeWorkflowExecution`
- two engines on one Postgres database; one is killed mid-activity and the other finishes the workflow

Next (M2): signals, updates, queries, sticky queues, child workflows, cancel/terminate, continue-as-new.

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

Apache License 2.0.
