-- Copyright (c) 2026, Choreo Labs LLC. (https://choreolabs.com).
--
-- Choreo Labs licenses this file to you under the Apache License,
-- Version 2.0 (the "License"); you may not use this file except
-- in compliance with the License.
-- You may obtain a copy of the License at
--
--    http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied. See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- version: the schema level; min_engine: the lowest engine schema level that may read and write it.
-- Migrations are additive, so engines of the previous level keep working during a rolling deployment.
CREATE TABLE IF NOT EXISTS wf_schema_version (
    id         INTEGER PRIMARY KEY,
    version    INTEGER NOT NULL,
    min_engine INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS wf_namespaces (
    id           TEXT PRIMARY KEY,
    name         TEXT NOT NULL UNIQUE,
    retention_ms INTEGER NOT NULL,
    created_ms   INTEGER NOT NULL
);

-- The integration that owns each namespace; another integration is refused, versions of the same one share it.
CREATE TABLE IF NOT EXISTS wf_namespace_owners (
    namespace_id TEXT PRIMARY KEY,
    owner        TEXT NOT NULL,
    claimed_ms   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS wf_executions (
    namespace_id  TEXT NOT NULL,
    run_id        TEXT NOT NULL,
    workflow_id   TEXT NOT NULL,
    workflow_type TEXT NOT NULL,
    task_queue    TEXT NOT NULL,
    status        INTEGER NOT NULL,
    next_event_id INTEGER NOT NULL,
    db_version    INTEGER NOT NULL,
    state         BLOB NOT NULL,
    start_ms      INTEGER NOT NULL,
    close_ms      INTEGER,
    build_id      TEXT,
    PRIMARY KEY (namespace_id, run_id)
);
CREATE INDEX IF NOT EXISTS wf_executions_by_workflow ON wf_executions (namespace_id, workflow_id);
CREATE INDEX IF NOT EXISTS wf_executions_by_start ON wf_executions (namespace_id, start_ms, run_id);
CREATE INDEX IF NOT EXISTS wf_executions_by_status ON wf_executions (namespace_id, status, start_ms);
CREATE INDEX IF NOT EXISTS wf_executions_by_type ON wf_executions (namespace_id, workflow_type, start_ms);
CREATE INDEX IF NOT EXISTS wf_executions_by_close ON wf_executions (close_ms);

CREATE TABLE IF NOT EXISTS wf_current_executions (
    namespace_id TEXT NOT NULL,
    workflow_id  TEXT NOT NULL,
    run_id       TEXT NOT NULL,
    status       INTEGER NOT NULL,
    request_id   TEXT,
    PRIMARY KEY (namespace_id, workflow_id)
);

CREATE TABLE IF NOT EXISTS wf_history (
    namespace_id   TEXT NOT NULL,
    run_id         TEXT NOT NULL,
    first_event_id INTEGER NOT NULL,
    last_event_id  INTEGER NOT NULL,
    data           BLOB NOT NULL,
    PRIMARY KEY (namespace_id, run_id, first_event_id)
);

CREATE TABLE IF NOT EXISTS wf_tasks (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace_id       TEXT NOT NULL,
    task_queue         TEXT NOT NULL,
    kind               INTEGER NOT NULL,
    workflow_id        TEXT NOT NULL,
    run_id             TEXT NOT NULL,
    scheduled_event_id INTEGER NOT NULL,
    attempt            INTEGER NOT NULL,
    build_id           TEXT,
    visible_ms         INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS wf_tasks_claim ON wf_tasks (namespace_id, task_queue, kind, visible_ms, id);

CREATE TABLE IF NOT EXISTS wf_timers (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace_id TEXT NOT NULL,
    workflow_id  TEXT NOT NULL,
    run_id       TEXT NOT NULL,
    kind         INTEGER NOT NULL,
    ref_id       INTEGER NOT NULL,
    ref_text     TEXT,
    attempt      INTEGER NOT NULL,
    due_ms       INTEGER NOT NULL,
    -- An engine leases a batch of due timers; a crashed engine's lease expires and another engine takes them.
    lease_ms     INTEGER
);
CREATE INDEX IF NOT EXISTS wf_timers_due ON wf_timers (due_ms, id);

CREATE TABLE IF NOT EXISTS wf_queries (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace_id TEXT NOT NULL,
    run_id       TEXT NOT NULL,
    request      BLOB NOT NULL,
    state        INTEGER NOT NULL,
    result       BLOB,
    created_ms   INTEGER NOT NULL
);

-- Custom search attributes: registered names and types, and one row per run, name and value (several for lists).
CREATE TABLE IF NOT EXISTS wf_search_attribute_defs (
    namespace_id TEXT NOT NULL,
    name         TEXT NOT NULL,
    type         INTEGER NOT NULL,
    PRIMARY KEY (namespace_id, name)
);

CREATE TABLE IF NOT EXISTS wf_search_attributes (
    namespace_id TEXT NOT NULL,
    run_id       TEXT NOT NULL,
    name         TEXT NOT NULL,
    kw           TEXT,
    num          REAL
);
CREATE INDEX IF NOT EXISTS wf_search_attributes_by_run ON wf_search_attributes (namespace_id, run_id);
CREATE INDEX IF NOT EXISTS wf_search_attributes_by_kw ON wf_search_attributes (namespace_id, name, kw);
CREATE INDEX IF NOT EXISTS wf_search_attributes_by_num ON wf_search_attributes (namespace_id, name, num);

-- Worker versioning: a deployment (the integration) and its versions (build ids), recorded from worker polls.
CREATE TABLE IF NOT EXISTS wf_deployments (
    namespace_id     TEXT NOT NULL,
    deployment       TEXT NOT NULL,
    current_build_id TEXT,
    manual           INTEGER NOT NULL,
    created_ms       INTEGER NOT NULL,
    changed_ms       INTEGER NOT NULL,
    upgrade_owner    TEXT,
    upgrade_lease_ms INTEGER,
    PRIMARY KEY (namespace_id, deployment)
);

CREATE TABLE IF NOT EXISTS wf_deployment_versions (
    namespace_id     TEXT NOT NULL,
    deployment       TEXT NOT NULL,
    build_id         TEXT NOT NULL,
    first_poll_ms    INTEGER NOT NULL,
    last_poll_ms     INTEGER NOT NULL,
    current_since_ms INTEGER,
    last_current_ms  INTEGER,
    PRIMARY KEY (namespace_id, deployment, build_id)
);

-- Runs the safe upgrade could not move to a new version: replaying their history on it failed.
CREATE TABLE IF NOT EXISTS wf_upgrade_failures (
    namespace_id TEXT NOT NULL,
    run_id       TEXT NOT NULL,
    from_build   TEXT NOT NULL,
    to_build     TEXT NOT NULL,
    message      TEXT NOT NULL,
    at_ms        INTEGER NOT NULL,
    PRIMARY KEY (namespace_id, run_id, to_build)
);
CREATE INDEX IF NOT EXISTS wf_executions_by_build ON wf_executions (namespace_id, build_id, status);

CREATE TABLE IF NOT EXISTS wf_engine_lock (
    id           INTEGER PRIMARY KEY,
    owner        TEXT NOT NULL,
    heartbeat_ms INTEGER NOT NULL
);
