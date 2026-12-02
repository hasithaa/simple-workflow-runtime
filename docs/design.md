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

Multi-cluster replication, Nexus, schedules (may come later), archival (roadmap), batch operations, the full visibility query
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

Built in M4 on Temporal's Worker Deployment model, which SDK 1.32 sends: `deployment_options` (deployment name,
build id, versioned mode) on every poll and `versioning_behavior` on each completed workflow task.

- **Deployment** = the integration; **build id** = its version. A version is recorded the first time its workers
  poll (`wf_deployment_versions`). By default a version polling for the first time becomes **current**, which is a
  Kubernetes rolling update. `SetWorkerDeploymentCurrentVersion` switches the deployment to manual promotion (for
  rollbacks), after which new versions wait to be promoted.
- **Routing.** A run pins to a build when a versioned worker completes its first task with `PINNED`. The run's
  workflow tasks, activity tasks and query tasks carry that build id and only that build's pollers claim them.
  Unpinned tasks (a new run's first task, `AUTO_UPGRADE` runs) go to the current version's pollers. Unversioned
  workers see unversioned tasks only. A claim of a task whose build no longer matches the run is dropped as stale.
- Children started on the parent's task queue inherit the parent's pin. Continue-as-new starts unpinned, so the next
  run takes the current version (the usual way to move long-lived workflows to new code).
- **Sticky queues** belong to one worker, so pinned runs keep them. An auto-upgrade run whose sticky worker is not
  on the current version skips the sticky queue.
- **Status** per version: `CURRENT`; `DRAINING` while open runs are pinned to it; `DRAINED` once none are (its pods
  can go); `INACTIVE` if it was never current. `DescribeWorkerDeployment` and `ListWorkerDeployments` report it.

**Safe upgrade.** A Kubernetes rolling update removes every old pod, so runs pinned to the old version would stall.
The integration gives the engine a `ReplayVerifier` (the workflow module implements it with the SDK's
`WorkflowReplayer` and its registered workflow types). An engine whose local workers run the current version holds
the deployment's upgrade lease and, every few seconds, replays each open run pinned to an older version on its own
code:

1. A run that replays cleanly is re-pinned to the current version, provided it has not changed since its history was
   read. Its waiting workflow and activity tasks are queued again for the new version.
2. A run that does not replay stays pinned and is recorded in `wf_upgrade_failures` with the replay error. The
   operator keeps an old-version pod running until it drains, resets the run, or terminates it.

The SDK treats commands added after the end of a recorded history as new, so a replay check only rejects changes
that conflict with what already happened. That is the right test: such a run can continue on the new code.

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

**Postgres**, **MySQL** (8.0.17 or later), **Oracle** (19c or later; tested on 23ai Free), **SQL Server** (2019 or
later, with `READ_COMMITTED_SNAPSHOT`; tested on Azure SQL Edge) and **SQLite**. The same engine scenarios, versioning
scenarios and chaos load plans run on all five. SQL Server takes its row locks as table hints
(`WITH (UPDLOCK, ROWLOCK, READPAST)`) and pages with `OFFSET … FETCH`; otherwise it follows the MySQL column.
MySQL and SQL Server text columns use binary collations, so ids are case-sensitive as in Temporal; SQL Server still
ignores trailing spaces in comparisons.

| | Postgres | MySQL | Oracle | SQLite |
|---|---|---|---|---|
| Pods | many | many | many | one (single process per file) |
| Task and timer claim | `FOR UPDATE SKIP LOCKED` with `LIMIT`; timers leased by `UPDATE … RETURNING` | `FOR UPDATE SKIP LOCKED` with `LIMIT`; timers selected, then leased | `FOR UPDATE SKIP LOCKED`, rows capped by the statement's max rows (Oracle forbids a row limit with `FOR UPDATE`) | the database write lock serializes claims |
| Insert if absent | `ON CONFLICT DO NOTHING` | plain insert, duplicate-key error skipped (the transaction survives it) | as MySQL | `ON CONFLICT DO NOTHING` |
| Generated ids | `RETURNING id` | generated keys | generated keys (identity columns) | `RETURNING id` |
| Cross-pod wake-up | `LISTEN/NOTIFY` | `wf_signals` rows, polled every 100 ms | as MySQL | not needed |
| Schema creation | one transaction under an advisory lock | DDL commits per statement: each object is created only if the catalog lacks it, and a racing "already exists" is skipped | as MySQL (also avoids Oracle's table lock for `CREATE INDEX` on an existing index while engines write) | one transaction |
| Isolation | read committed | read committed (repeatable read would serve stale snapshots and gap-lock task claims) | read committed | serializable (one writer) |

Every due time is compared on the database clock, so the database server's clock must be kept in sync smoothly
(slewed, not stepped): a clock stepped forward fires pending timers early, one stepped back delays them. Observed on a
laptop VM whose clock was stepped by about five minutes in the middle of a load run.

The engine refuses to start on SQLite if the file is already locked by another live engine (a lock row with a
heartbeat), so two pods can't share one file by mistake. Over a network filesystem, SQLite's file locks are not
reliable; clustering means Postgres, MySQL or Oracle.

`Dialect` holds the differences and `Tx` the helpers that hide them (`insertIgnore`, `insertReturningId`,
`lockedLimit`); the five schema files stay in step. `STARTS_WITH` compiles to `LIKE 'prefix%' ESCAPE '!'` everywhere
(SQLite with case-sensitive `LIKE`). The JDBC drivers for MySQL and Oracle are not dependencies of the
engine: an integration brings its driver (in Ballerina the `ballerinax/<db>.driver` import; the engine names it when it
is missing), and the standalone server's distribution carries them.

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
| M4 | worker versioning: deployments, automatic and manual promotion, build-id routing for workflow, activity and query tasks, pinned and auto-upgrade runs, safe upgrade by replay, drainage status (done) |
| M5 | load and verification framework (section 17) (done, embedded driving) |
| M6 | `ballerina/workflow.runtime` package, module `EMBEDDED` mode, module test suite against the engine (done; remote load driving and module CI wiring remain) |

## 16. Open decisions

1. Default versioning behavior: pinned with safe auto-upgrade (proposed) or auto-upgrade.
2. ~~Default isolation tier~~: decided 2026-12-01, one integration per database (section 8).
3. Whether the external gRPC port is on by default (proposed: off).
4. The Temporal SDK test server (MIT) is the protocol reference. Code taken from it keeps its MIT notice in `NOTICE`.

## 17. Load and verification framework (M5)

Goal: run realistic and adversarial traffic against the engine, then prove from the database alone that every run
behaved correctly. This is the acceptance gate for the runtime: a change ships only if a full plan verifies clean.

**Templates.** Workflow shapes that match what integrations build, each with a model of its correct outcome:

- *single*: a chain of activities with retries and an occasional failure;
- *human task*: waits for a person's decision (signal or update) with a deadline, reminders and escalation;
- *event-driven*: waits for several correlated events that arrive at random intervals.

**Driver (JMeter-like).** A plan file sets the template mix, the arrival pattern (constant, ramp, burst, Poisson),
duration, concurrency and a seed. A random data generator produces ids, correlation keys, amounts and payloads of
varying size. The same seed reproduces the same run.

**Fault patterns**, injected per template at a configured rate:

| Pattern | What the driver does | Expected behavior |
|---|---|---|
| reordered events | sends correlated events out of order | the workflow completes with the same outcome |
| duplicate events | sends an event twice | handled once (dedup by event id) |
| late or missing events | delays an event past the deadline, or drops it | the timeout path runs; late events after close get `NOT_FOUND` |
| partial data | omits required fields in a payload | the validation path rejects it (update rejected, or the workflow records an error) |
| wrong correlation | signals an unknown or closed workflow id | `NOT_FOUND`; no other run changes |
| crash | kills an engine or worker mid-run | the run completes on another engine |
| rollout | starts a new version mid-test | pinned runs finish on their version; safe upgrade moves compatible ones |

**Ledger.** Every driver action (start, signal, update, query, expected outcome) is appended to a JSON-lines ledger
keyed by workflow id, with the seed and the template's expected final state.

**Verifier.** Reads the engine database (a live database, a restored `pg_dump`, or a copy of the SQLite file) and
checks, for every workflow id in the ledger:

- final status and result match the template's model for the actions sent;
- history invariants: contiguous event ids, workflow tasks paired (scheduled, started, then completed, failed or timed
  out), every scheduled activity, timer and child closed or still pending, no events after the close event, signal
  count equals accepted signals sent, timers fired no earlier than their duration, retry attempts within the policy;
- table invariants: `current_executions` points to the latest run, search attribute rows match state, a running run
  has a pending task, timer or wait (no stuck runs), and closed runs leave no live tasks.

It reports per-template pass or fail with the failing ids, plus latency percentiles from the ledger timestamps.

**Delivery.** A `loadtest` Gradle module with a CLI (`run plan.yaml`, `verify --db … --ledger …`), plans for a CI
smoke run and a long soak, and the templates as Java SDK workflows first (Ballerina templates follow with M6).

**As built (M5, 2026-12-01).** Embedded driving first: the driver starts the engines and workers itself. Remote
driving (through the integration's HTTP API) follows with the Ballerina templates in M6.

- `loadtest/plans/sqlite-smoke.yaml` (CI gate: 123 runs, every template and fault pattern),
  `postgres-chaos.yaml` (two engines, engine 1 crashes twice) and `postgres-soak.yaml` (5 minutes).
- Expectations are exact where timing allows. Two kinds of check never depend on timing: each result must follow
  from the run's own history (a shipment's from its recorded signals, an approval's from the decision it accepted),
  and the history and table invariants. A run that overlapped a crash is marked `disturbed`: its timing-only
  expectations (a late action landing on a deadline the crash delayed) are reported as relaxed, not as failures.
- The verifier is shown to catch damage: a deleted history batch, a status that contradicts the history, a wrong
  current-run pointer, lost work (a waiting task with no task row) and a wrong expected result.
- The first chaos run found an engine issue: a crashed engine's leased timers waited out a 30 s lease. The lease is
  now 3 s (an engine that takes over an expired lease still claims each timer, so none fires twice).

## 18. Ballerina integration (M6, as built 2026-12-01)

- **`ballerina/workflow.runtime`** (`ballerina/`) is a package with no workflow API: importing it
  (`import ballerina/workflow.runtime as _;`) puts the engine and its JDBC drivers on the classpath. Temporal, gRPC,
  protobuf and Jackson come with `ballerina/workflow`, slf4j with the Ballerina runtime.
- **`EMBEDDED` mode in `ballerina/workflow`** (module branch `embedded-mode`): `[ballerina.workflow.embedded]` holds
  the database; the module calls `io.ballerina.lib.workflow.engine.embedded.EmbeddedEngines` by class name, whose
  signature uses only JDK, gRPC and Temporal API types, so neither side depends on the other at build time. The
  workflow module initializes the engine itself because Ballerina does not order sibling packages' initializers.
- **Versioning from Ballerina:** `buildId` (and `deploymentName`) turn it on. The SDK ignores the worker's default
  behavior for a `DynamicWorkflow`, so the module's dynamic adapter reports `PINNED` itself; without that, no
  Ballerina run would ever pin. The safe upgrade's replay check uses `WorkflowReplayer` on that adapter.
- **Proof:**
  - `ballerina-tests/run-smoke.sh` builds both balas into an isolated Ballerina home and runs real integrations: an
    order workflow on SQLite, and a rolling update (v1 leaves an order waiting, v2 alone finishes it after the safe
    upgrade moves it; with conflicting v2 code the run stays on v1 and the failure is recorded). The script checks the
    database between the phases.
  - The engine's optional network port (`EngineServer`, `./gradlew :engine:installDist`) let the module's own
    integration suite run unchanged against the engine on SQLite: 193 passing, 0 failing.

## 19. Data retention

Closed runs are deleted after the namespace's retention (`wf_namespaces.retention_ms`; default 30 days, 0 keeps them).
Each engine runs `RetentionSweeper` once a minute: it selects runs with `close_ms` older than the retention on the
database clock (index `wf_executions_by_close`), in batches of 500, and deletes their tasks, timers, queries, search
attributes, upgrade failures, history, the current-run pointer when it still names that run, and finally the execution
row, re-checking that it is still closed. A sweep, not a timer per run, so a retention change also applies to runs that
already closed; the configured retention is written on every engine start. Several engines may sweep at once: a run
deleted by one is gone for the others. Archival before deletion is on the roadmap.

## 20. Integration isolation

One database may hold several integrations, each in its own namespace; every row is keyed by namespace. Sharing a
namespace between different integrations is unsafe: a worker takes the other integration's workflow and activity
tasks and fails them ("not registered"), business ids collide, and listings mix (measured with
`ballerina-tests/run-shared-schema.sh`). So `wf_namespace_owners` records the integration that first claimed a
namespace (`Engine.Builder.owner`; the module passes the root package `org/name`), and `Namespaces.register` refuses
another owner before it changes anything. Versions of the same integration have the same owner, so rollouts still share.
In `EMBEDDED` mode the module maps the default namespace to `<org>.<package>`, so isolation needs no setting. An engine
with no owner (the standalone server, plain Java use) is not checked. A renamed integration takes over its namespace by
deleting its row.
