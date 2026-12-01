# Simple Workflow Runtime: design

Status: draft, 2026-12-01.

## 1. Goal

An embedded workflow engine that runs inside the integration process and speaks the Temporal gRPC API. The
integration's pods share one relational database and need no separate workflow server.

- The Ballerina `workflow` module keeps using the Temporal Java SDK. The SDK connects to this engine through an
  in-process gRPC channel instead of a network address.
- The engine ships as a separate Ballerina package, `ballerina/workflow.runtime`. Importing it makes the integration
  self-contained.
- The Go runtime (`integration-workflow-runtime`, backed by Temporal) stays the scale-out option. The same workflow
  code moves between the two by configuration only.

### Non-goals

Multi-cluster replication, Nexus, schedules (may come later), archival, batch operations, the full visibility query
language, and Temporal-level throughput.

## 2. Architecture

```
 integration pod (JVM)                                   integration pod (JVM)
 ┌───────────────────────────────────────────┐           ┌──────────────────────┐
 │ ballerina/workflow  ── Temporal Java SDK  │           │  same as the left    │
 │                         (worker + client) │           │                      │
 │                │ in-process gRPC channel  │           │                      │
 │ ballerina/workflow.runtime                │           │                      │
 │   frontend   : WorkflowService (gRPC)     │           │                      │
 │   core       : history, mutable state,    │           │                      │
 │                commands, versioning       │           │                      │
 │   matching   : task claims, sticky queues │           │                      │
 │   timers     : due-timer scanner          │           │                      │
 │   store      : JDBC                       │           │                      │
 └──────────────────────┬────────────────────┘           └──────────┬───────────┘
                        └───────────── shared database ─────────────┘
```

An optional network gRPC port exposes the same service for the management API, Temporal CLI/UI and other tools.

## 3. Core principle: the database is the only shared state

The engine needs no cluster membership, shard ring or pod-to-pod RPC to be correct.

1. **Every execution is a compare-and-swap unit.** The `executions` row carries `db_version`. One mutation is one
   transaction: read the row, apply the change in memory, append history events, insert tasks and timers, then
   `UPDATE … WHERE db_version = ?`. A lost race reloads and retries, or fails the request the way Temporal does (for
   example, a stale task token gets `NOT_FOUND`).
2. **Tasks are rows claimed with a lease**, using `SELECT … FOR UPDATE SKIP LOCKED` on Postgres (section 12). A
   crashed pod's claims expire, and other pods pick the work up.
3. **Any pod can process any workflow.** All pods run the same integration code, so whoever claims a workflow task can
   replay the history. Queries are answered by the pod that receives them, by replaying on its own worker.
4. **Time comes from the database clock.** Leases, timer due times and task visibility compare against `now()` in SQL,
   so pod clock skew cannot fire a timer early or steal a live lease. Pod clocks only stamp history events.

Membership is only a performance aid (section 9). It is not built first.

## 4. Data model

All tables are keyed by `namespace_id` first (section 8).

| Table | Purpose |
|---|---|
| `namespaces` | id, name, retention, quotas, state |
| `executions` | one row per run: ids, type, task queue, status, `next_event_id`, `db_version`, mutable state blob, pinned deployment version, visibility columns (start/close/execution time, memo, search attributes) |
| `current_executions` | `(namespace_id, workflow_id) → run_id`, enforces the workflow-id reuse policy |
| `history_batches` | `(namespace_id, run_id, first_event_id)` → serialized `History` with the events of one transaction |
| `tasks` | claimable workflow and activity tasks: namespace, queue, kind, run, scheduled event id, build id, `visible_at`, lease owner and expiry |
| `timers` | due work: user timers, activity and workflow-task timeouts, retry backoff, run and execution timeouts, retention |
| `deployment_versions` | worker versioning (section 7) |
| `search_attributes` | registered custom search attributes per namespace |

**Mutable state** holds what the history does not: the in-flight workflow task, pending activities (attempt,
heartbeat, last failure), pending timers, pending children, buffered events and pending updates. It is a small JSON
blob on the execution row, written in the same CAS. The history stays the source of truth for the SDK.

## 5. Request flows (Temporal semantics)

- **Start**: insert execution and current-execution rows, append `WorkflowExecutionStarted` and
  `WorkflowTaskScheduled`, insert a workflow task.
- **Poll workflow task**: claim a row, append `WorkflowTaskStarted`, return history (full, or only the new events on
  a sticky queue).
- **Complete workflow task**: append `WorkflowTaskCompleted`, apply each command (schedule activity, start timer,
  complete/fail/continue-as-new, child workflow, signal external, cancel requests, markers, upsert search attributes,
  protocol messages for updates), then flush buffered events. If new events arrived, schedule the next workflow
  task.
- **Events during an in-flight workflow task** (signal, activity result, timer fired) are buffered in mutable state
  and appended after the task completes, as Temporal does. Otherwise the SDK sees events between `Started` and
  `Completed`.
- **Activities**: `ActivityTaskScheduled` is appended on the command. Polling only updates mutable state.
  `ActivityTaskStarted` and the result are appended together when the activity closes, so retries don't grow the
  history. Retries follow the retry policy through `timers`.
- **Signal / update / cancel / terminate**: CAS on the execution from whichever pod receives the call. Update callers
  wait on the outcome (local wake-up, otherwise a short DB poll).
- **Query**: a row in `wf_queries` plus a query task on the workflow's task queue. Whichever engine's worker polls
  that queue answers it; the caller's engine waits on the row. The task is held while a workflow task is scheduled
  or running, so the answer reflects every event recorded before the query (Temporal's consistent query). This
  replaces the earlier plan of local replay: the receiving pod may have no worker for that queue.
- **Cross-execution effects** (start a child, report a child's close to its parent, signal or cancel another
  workflow, apply a parent-close policy) are outbox rows in `wf_timers`, due at once. A transaction on one
  execution never writes another execution's row; the timer processor applies each outbox row in its own
  transaction, and Postgres deadlock detection plus the transaction retry cover the rare lock cycles.

## 6. Sticky execution

A sticky queue is a task queue whose name is unique to one worker, and that worker runs in one pod. The engine
records the sticky queue on the execution. The next workflow task goes to that queue with the SDK's sticky
schedule-to-start timeout, and falls back to the normal queue when the timeout fires (the worker is gone or busy).
The result is the SDK's in-memory workflow cache and partial-history responses with no pod-to-pod calls. This is the
biggest throughput lever. Moving a task back to the normal queue writes no history event; the stale sticky row is
dropped when claimed. A failed or timed-out workflow task also clears the sticky queue, because the worker dropped
its cached state. `ShutdownWorker` moves waiting sticky tasks at once; a crashed pod costs the sticky timeout (5 s).

## 7. Worker versioning

The model follows Temporal Worker Deployments, which SDK 1.32 already sends: `deployment_options` (deployment name,
build id) on polls and `versioning_behavior` on task completion.

- **Deployment** = the integration. **Build id** = the integration's version plus a code hash, set by the module.
- `deployment_versions(namespace, deployment, build_id, status, first_poll, last_poll)`, with status `CURRENT`,
  `RAMPING`, `DRAINING`, `DRAINED`, `INACTIVE`.
- **Pinned** executions keep the build id that first completed a workflow task. Their tasks carry that build id, and
  only pollers with the same build id claim them. **Auto-upgrade** executions always route to the current version.
- New workflows start on the current version. Promotion is `AUTO` (a newly polling build becomes current) or `MANUAL`
  (API/ICP). The default is `AUTO`.

**The embedded problem.** A Kubernetes rolling update removes every old pod, so workflows pinned to the old build
stall. Long-running human-task workflows make this the common case, not an edge case. The proposed default is a
**safe auto-upgrade**:

1. When a new build becomes current, its pods replay each open execution pinned to the old build against the new code
   (the module already has `WorkflowReplayer`). This is background work, rate-limited and claimed with the same
   `SKIP LOCKED` pattern.
2. Executions that replay cleanly are re-pinned to the new build.
3. Executions that fail replay stay pinned and are reported in the management API/ICP with the failing event. The
   operator keeps an old-version deployment running until they drain, resets them, or terminates them.

A version is `DRAINED` when no open execution is pinned to it, so operators know when an old deployment can go.

## 8. Scope: one integration, several versions

Decided 2026-12-01: an engine database serves **one integration**. Its pods share the database, and during a rolling
deployment pods of two versions of the integration run at the same time. Any pod serves the API (start, signal,
query, update, describe, list, reset), because those calls only read and write the database. Workflow code runs only
on a pod of the right version (section 7).

- The `namespace_id` column stays on every table (it is cheap and keeps the Temporal API shape), but isolation tiers,
  quotas and cross-integration fairness are out of scope.
- **Version routing covers more than workflow tasks.** Queries and update handlers run workflow code, and activity
  implementations can change between versions, so query tasks, update delivery and activity tasks carry the build id
  of a pinned run. Queries and updates are database rows (section 5), so a v2 pod can accept the call while a v1
  worker answers it.
- **Engine version skew.** Each integration version ships its own engine, so two engine versions share one schema
  during a rollout. Rules, enforced since M3:
  - Mutable state preserves JSON fields it does not know (`Extensible`), so an older engine rewriting a run keeps
    what a newer engine stored. History events are protobuf, which keeps unknown fields.
  - Timer kinds are numbered without gaps and an engine claims only the kinds it knows; task claims name their kinds.
  - `wf_schema_version(version, min_engine)`: migrations are additive, and an engine whose schema level is below
    `min_engine` refuses to start instead of writing data it cannot read.

## 9. Throughput

Measured with `./gradlew :engine:benchmark` (1000 workflows of 3 activities, 16 concurrent starters) on a laptop, with
Postgres 16 in a local VM at 1.3 ms per round trip:

| Setup | Starts/s | Workflows/s | Activities/s |
|---|---|---|---|
| SQLite, 1 engine | 290–630 | 86–114 | 257–342 |
| Postgres, 1 engine, 4 pollers | 226 | 20 | 60 |
| Postgres, 1 engine, 12 pollers | 124 | 30 | 89 |
| Postgres, 2 engines | 77–100 | 35–37 | 106–111 |

On this setup Postgres is round-trip bound (a workflow task is about ten statements and two commits). A database on
the same host or LAN cuts each round trip several times. Changes M3 made after measuring:

- **Wake-ups:** `LISTEN/NOTIFY` delivers each committed transaction's wake keys to every engine; a task wakes one
  poller, and a poller that claims a task passes the wake-up on. Database polls are a fallback only (5 s for task
  queues, 10 s for long polls), so idle engines and waiting result polls cost almost nothing.
- **Timers:** due timers are leased in batches (`UPDATE … RETURNING` with a 30 s lease). Staleness is checked from one
  unlocked read of the runs, stale timers are deleted in one statement, and only timers that still matter lock their
  run. Before this, obsolete timeouts (most of them) each cost a locked transaction, and more engines made it worse.

Built so far: sticky queues (section 6, the common path reads no full history), one history row per transaction, and
the wake-ups and timer leasing above. Further levers, not yet built:

1. **Local sync match:** after a commit creates a task, offer it to a waiting poller of the same engine, which claims
   it by primary key instead of scanning the queue.
2. **Batched task claims:** one claim leases several tasks for the engine's pollers.
3. **Fewer statements per transaction:** fold the task and timer inserts and the notification into fewer round trips.
4. **Heartbeats in memory:** the worker heartbeating an activity runs in the same pod, so details can stay in memory
   and be persisted only near the heartbeat timeout.
5. **Back-pressure:** return `RESOURCE_EXHAUSTED` when the connection pool or task backlog is saturated; the SDK
   retries with backoff.

## 10. Failure model

| Failure | Recovery |
|---|---|
| Pod dies with a claimed workflow task | workflow-task start-to-close timeout reschedules it |
| Pod dies running an activity | heartbeat or start-to-close timeout, then a retry per the policy |
| Pod dies holding timer claims | the claim lease expires and another pod fires the timer |
| Sticky worker gone | sticky schedule-to-start timeout moves the task to the normal queue |
| Lost CAS | reload and retry, or `NOT_FOUND`/`FAILED_PRECONDITION` as Temporal returns |
| Database unavailable | `UNAVAILABLE`; the SDK retries |

## 11. API scope

| Group | RPCs |
|---|---|
| Worker | `PollWorkflowTaskQueue`, `RespondWorkflowTaskCompleted/Failed`, `PollActivityTaskQueue`, `RespondActivityTaskCompleted/Failed/Canceled` (+ `ById`), `RecordActivityTaskHeartbeat` (+ `ById`), `RespondQueryTaskCompleted`, `ResetStickyTaskQueue`, `ShutdownWorker` |
| Client | `StartWorkflowExecution`, `SignalWorkflowExecution`, `SignalWithStartWorkflowExecution`, `UpdateWorkflowExecution`, `PollWorkflowExecutionUpdate`, `QueryWorkflow`, `RequestCancelWorkflowExecution`, `TerminateWorkflowExecution`, `GetWorkflowExecutionHistory` (incl. long-poll for the result) |
| Management | `DescribeWorkflowExecution`, `ListWorkflowExecutions`, `ListOpenWorkflowExecutions`, `ListClosedWorkflowExecutions`, `CountWorkflowExecutions`, `ResetWorkflowExecution`, `DescribeTaskQueue` |
| System | `GetSystemInfo`, `DescribeNamespace`, `RegisterNamespace`, `ListNamespaces`, operator `AddSearchAttributes`/`ListSearchAttributes`, gRPC health |
| Versioning | `DescribeWorkerDeployment`, `SetWorkerDeploymentCurrentVersion`, `ListWorkerDeployments` |

Everything else returns `UNIMPLEMENTED`.

**Visibility queries** support the subset the management API and ICP use: system fields (`WorkflowId`, `RunId`,
`WorkflowType`, `ExecutionStatus`, `StartTime`, `CloseTime`, `ExecutionTime`, `TaskQueue`) and registered custom
attributes (`Keyword`, `Text`, `Int`, `Double`, `Bool`, `Datetime`, `KeywordList`). Operators: `= != > >= < <=`, `IN`,
`STARTS_WITH`, `BETWEEN`, `IS NULL`, `AND`, `OR`, parentheses and `ORDER BY`. Queries compile to parameterized SQL
with keyset paging. Anything else is `INVALID_ARGUMENT`.

## 12. Databases

The first release supports **Postgres** and **SQLite** only.

| | Postgres | SQLite |
|---|---|---|
| Pods | many (clustered) | one (single process per database file) |
| Task claim | `UPDATE … WHERE id IN (SELECT … FOR UPDATE SKIP LOCKED LIMIT n) RETURNING` | the same statement without `FOR UPDATE SKIP LOCKED`; the database write lock serializes it |
| Execution CAS | `db_version` | `db_version` (same code) |
| Cross-pod wake-up | `LISTEN/NOTIFY` | not needed |
| Clock | `now()` in SQL | engine clock (one process) |
| Use | production, scale within one database | single-pod production, development, tests |

The engine refuses to start on SQLite if the file is already locked by another live engine (a lock row with a
heartbeat), so two pods can't share one file by mistake. Over a network filesystem, SQLite's file locks are not
reliable; the docs must say that clustering means Postgres.

The store has one SQL dialect interface with these two implementations. MySQL 8, MSSQL and Oracle can be added later
behind the same interface.

## 13. Packaging

- Java library `io.ballerina.lib.workflow.engine`, built with Gradle and targeting Java 21.
- Ballerina package `ballerina/workflow.runtime` wraps the library and adds configuration: datasource, namespace,
  schema management, versioning policy and the optional external port.
- The `workflow` module gets an `EMBEDDED` mode. When `workflow.runtime` is imported, the module connects the SDK to
  the engine's in-process channel. The existing `IN_MEMORY` mode (the SDK test server) stays for tests.

## 14. Testing

- **Protocol tests:** drive the real Temporal Java SDK worker and client against the engine (workflow, activity,
  timer, signal, update, query, child, cancel, continue-as-new, retries, timeouts).
- **Oracle tests:** run the same workflows on the SDK test server and on this engine, then compare histories event by
  event, ignoring timestamps and ids.
- **Cluster tests:** two or more engine instances on one database; kill one mid-workflow and assert the others finish
  the work.
- **Module suite:** run the `workflow` module's integration tests in `EMBEDDED` mode.

## 15. Milestones

| Milestone | Scope |
|---|---|
| M0 | design, build, schema, engine skeleton |
| M1 | start, workflow tasks, activities (retry + timeouts), timers, complete/fail, history, describe on Postgres and SQLite, two-pod kill test (Postgres) (done; benchmark harness moved to M3) |
| M2 | signals, updates, queries, sticky queues, children, cancel/terminate, continue-as-new, signal external, memo + search attributes (done) |
| M3 | visibility list/count/open/closed with the query subset, operator search attributes, reset, LISTEN/NOTIFY, timer leasing, benchmark harness, version-skew safety (done; module suite in `EMBEDDED` mode moved to M5) |
| M4 | worker versioning with safe auto-upgrade; build-id routing for workflow, query, update and activity tasks |
| M5 | `ballerina/workflow.runtime` package, module `EMBEDDED` mode, performance tuning |

## 16. Open decisions

1. Default versioning behavior: pinned with safe auto-upgrade (proposed) or auto-upgrade.
2. ~~Default isolation tier~~: decided 2026-12-01, one integration per database (section 8).
3. Whether the external gRPC port is on by default (proposed: off).
4. The Temporal SDK test server (MIT) is the protocol reference. Code taken from it keeps its MIT notice in `NOTICE`.
