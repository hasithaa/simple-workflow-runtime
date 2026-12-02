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

-- SQL Server 2019 or later (or Azure SQL Edge), with READ_COMMITTED_SNAPSHOT on. Tables and indexes are created one
-- statement at a time; existing ones are skipped. Text columns use a binary collation, so ids are case-sensitive;
-- SQL Server still ignores trailing spaces in comparisons, so ids differing only by them collide.

-- version: the schema level; min_engine: the lowest engine schema level that may read and write it.
-- Migrations are additive, so engines of the previous level keep working during a rolling deployment.
CREATE TABLE wf_schema_version (
    id         INT PRIMARY KEY,
    version    INT NOT NULL,
    min_engine INT NOT NULL
);

CREATE TABLE wf_namespaces (
    id           NVARCHAR(64) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,
    name         NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL UNIQUE,
    retention_ms BIGINT NOT NULL,
    created_ms   BIGINT NOT NULL
);

-- The integration that owns each namespace; another integration is refused, versions of the same one share it.
CREATE TABLE wf_namespace_owners (
    namespace_id NVARCHAR(64) COLLATE Latin1_General_100_BIN2 PRIMARY KEY,
    owner        NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    claimed_ms   BIGINT NOT NULL
);

CREATE TABLE wf_executions (
    namespace_id  NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    run_id        NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    workflow_id   NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    workflow_type NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    task_queue    NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    status        INT NOT NULL,
    next_event_id BIGINT NOT NULL,
    db_version    BIGINT NOT NULL,
    state         VARBINARY(MAX) NOT NULL,
    start_ms      BIGINT NOT NULL,
    close_ms      BIGINT,
    build_id      NVARCHAR(255) COLLATE Latin1_General_100_BIN2,
    PRIMARY KEY (namespace_id, run_id)
);
CREATE INDEX wf_executions_by_workflow ON wf_executions (namespace_id, workflow_id);
CREATE INDEX wf_executions_by_start ON wf_executions (namespace_id, start_ms, run_id);
CREATE INDEX wf_executions_by_status ON wf_executions (namespace_id, status, start_ms);
CREATE INDEX wf_executions_by_type ON wf_executions (namespace_id, workflow_type, start_ms);
CREATE INDEX wf_executions_by_close ON wf_executions (close_ms);

CREATE TABLE wf_current_executions (
    namespace_id NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    workflow_id  NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    run_id       NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    status       INT NOT NULL,
    request_id   NVARCHAR(128) COLLATE Latin1_General_100_BIN2,
    PRIMARY KEY (namespace_id, workflow_id)
);

CREATE TABLE wf_history (
    namespace_id   NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    run_id         NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    first_event_id BIGINT NOT NULL,
    last_event_id  BIGINT NOT NULL,
    data           VARBINARY(MAX) NOT NULL,
    PRIMARY KEY (namespace_id, run_id, first_event_id)
);

CREATE TABLE wf_tasks (
    id                 BIGINT IDENTITY(1,1) PRIMARY KEY,
    namespace_id       NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    task_queue         NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    kind               SMALLINT NOT NULL,
    workflow_id        NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    run_id             NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    scheduled_event_id BIGINT NOT NULL,
    attempt            INT NOT NULL,
    build_id           NVARCHAR(255) COLLATE Latin1_General_100_BIN2,
    visible_ms         BIGINT NOT NULL
);
CREATE INDEX wf_tasks_claim ON wf_tasks (namespace_id, task_queue, kind, visible_ms, id);

CREATE TABLE wf_timers (
    id           BIGINT IDENTITY(1,1) PRIMARY KEY,
    namespace_id NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    workflow_id  NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    run_id       NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    kind         SMALLINT NOT NULL,
    ref_id       BIGINT NOT NULL,
    ref_text     NVARCHAR(MAX) COLLATE Latin1_General_100_BIN2,
    attempt      INT NOT NULL,
    due_ms       BIGINT NOT NULL,
    -- An engine leases a batch of due timers; a crashed engine's lease expires and another engine takes them.
    lease_ms     BIGINT
);
CREATE INDEX wf_timers_due ON wf_timers (due_ms, id);

CREATE TABLE wf_queries (
    id           BIGINT IDENTITY(1,1) PRIMARY KEY,
    namespace_id NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    run_id       NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    request      VARBINARY(MAX) NOT NULL,
    state        SMALLINT NOT NULL,
    result       VARBINARY(MAX),
    created_ms   BIGINT NOT NULL
);

-- Custom search attributes: registered names and types, and one row per run, name and value (several for lists).
CREATE TABLE wf_search_attribute_defs (
    namespace_id NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    name         NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    type         INT NOT NULL,
    PRIMARY KEY (namespace_id, name)
);

CREATE TABLE wf_search_attributes (
    namespace_id NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    run_id       NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    name         NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    kw           NVARCHAR(400) COLLATE Latin1_General_100_BIN2,
    num          FLOAT
);
CREATE INDEX wf_search_attributes_by_run ON wf_search_attributes (namespace_id, run_id);
CREATE INDEX wf_search_attributes_by_kw ON wf_search_attributes (namespace_id, name, kw);
CREATE INDEX wf_search_attributes_by_num ON wf_search_attributes (namespace_id, name, num);

-- Worker versioning: a deployment (the integration) and its versions (build ids), recorded from worker polls.
CREATE TABLE wf_deployments (
    namespace_id     NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    deployment       NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    current_build_id NVARCHAR(255) COLLATE Latin1_General_100_BIN2,
    manual           INT NOT NULL,
    created_ms       BIGINT NOT NULL,
    changed_ms       BIGINT NOT NULL,
    upgrade_owner    NVARCHAR(255) COLLATE Latin1_General_100_BIN2,
    upgrade_lease_ms BIGINT,
    PRIMARY KEY (namespace_id, deployment)
);

CREATE TABLE wf_deployment_versions (
    namespace_id     NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    deployment       NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    build_id         NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    first_poll_ms    BIGINT NOT NULL,
    last_poll_ms     BIGINT NOT NULL,
    current_since_ms BIGINT,
    last_current_ms  BIGINT,
    PRIMARY KEY NONCLUSTERED (namespace_id, deployment, build_id)
);

-- Runs the safe upgrade could not move to a new version: replaying their history on it failed.
CREATE TABLE wf_upgrade_failures (
    namespace_id NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    run_id       NVARCHAR(64) COLLATE Latin1_General_100_BIN2 NOT NULL,
    from_build   NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    to_build     NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    message      NVARCHAR(MAX) COLLATE Latin1_General_100_BIN2 NOT NULL,
    at_ms        BIGINT NOT NULL,
    PRIMARY KEY (namespace_id, run_id, to_build)
);
CREATE INDEX wf_executions_by_build ON wf_executions (namespace_id, build_id, status);

CREATE TABLE wf_engine_lock (
    id           INT PRIMARY KEY,
    owner        NVARCHAR(255) COLLATE Latin1_General_100_BIN2 NOT NULL,
    heartbeat_ms BIGINT NOT NULL
);

-- Wake-up keys for engines on a database without LISTEN/NOTIFY; each engine polls and deletes old rows.
CREATE TABLE wf_signals (
    id         BIGINT IDENTITY(1,1) PRIMARY KEY,
    keys_text  NVARCHAR(MAX) COLLATE Latin1_General_100_BIN2 NOT NULL,
    created_ms BIGINT NOT NULL
);
