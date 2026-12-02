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

-- MySQL 8.0.17 or later. Tables and indexes are created one statement at a time; existing ones are skipped.
-- Text compares as binary without padding, so ids match exactly as Temporal does ("a" != "A", "a" != "a ").

-- version: the schema level; min_engine: the lowest engine schema level that may read and write it.
-- Migrations are additive, so engines of the previous level keep working during a rolling deployment.
CREATE TABLE wf_schema_version (
    id         INT PRIMARY KEY,
    version    INT NOT NULL,
    min_engine INT NOT NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE wf_namespaces (
    id           VARCHAR(64) PRIMARY KEY,
    name         VARCHAR(255) NOT NULL UNIQUE,
    retention_ms BIGINT NOT NULL,
    created_ms   BIGINT NOT NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- The integration that owns each namespace; another integration is refused, versions of the same one share it.
CREATE TABLE wf_namespace_owners (
    namespace_id VARCHAR(64) PRIMARY KEY,
    owner        VARCHAR(255) NOT NULL,
    claimed_ms   BIGINT NOT NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE wf_executions (
    namespace_id  VARCHAR(64) NOT NULL,
    run_id        VARCHAR(64) NOT NULL,
    workflow_id   VARCHAR(255) NOT NULL,
    workflow_type VARCHAR(255) NOT NULL,
    task_queue    VARCHAR(255) NOT NULL,
    status        INT NOT NULL,
    next_event_id BIGINT NOT NULL,
    db_version    BIGINT NOT NULL,
    state         LONGBLOB NOT NULL,
    start_ms      BIGINT NOT NULL,
    close_ms      BIGINT,
    build_id      VARCHAR(255),
    PRIMARY KEY (namespace_id, run_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX wf_executions_by_workflow ON wf_executions (namespace_id, workflow_id);
CREATE INDEX wf_executions_by_start ON wf_executions (namespace_id, start_ms, run_id);
CREATE INDEX wf_executions_by_status ON wf_executions (namespace_id, status, start_ms);
CREATE INDEX wf_executions_by_type ON wf_executions (namespace_id, workflow_type, start_ms);
CREATE INDEX wf_executions_by_close ON wf_executions (close_ms);

CREATE TABLE wf_current_executions (
    namespace_id VARCHAR(64) NOT NULL,
    workflow_id  VARCHAR(255) NOT NULL,
    run_id       VARCHAR(64) NOT NULL,
    status       INT NOT NULL,
    request_id   VARCHAR(128),
    PRIMARY KEY (namespace_id, workflow_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE wf_history (
    namespace_id   VARCHAR(64) NOT NULL,
    run_id         VARCHAR(64) NOT NULL,
    first_event_id BIGINT NOT NULL,
    last_event_id  BIGINT NOT NULL,
    data           LONGBLOB NOT NULL,
    PRIMARY KEY (namespace_id, run_id, first_event_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE wf_tasks (
    id                 BIGINT AUTO_INCREMENT PRIMARY KEY,
    namespace_id       VARCHAR(64) NOT NULL,
    task_queue         VARCHAR(255) NOT NULL,
    kind               SMALLINT NOT NULL,
    workflow_id        VARCHAR(255) NOT NULL,
    run_id             VARCHAR(64) NOT NULL,
    scheduled_event_id BIGINT NOT NULL,
    attempt            INT NOT NULL,
    build_id           VARCHAR(255),
    visible_ms         BIGINT NOT NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX wf_tasks_claim ON wf_tasks (namespace_id, task_queue, kind, visible_ms, id);

CREATE TABLE wf_timers (
    id           BIGINT AUTO_INCREMENT PRIMARY KEY,
    namespace_id VARCHAR(64) NOT NULL,
    workflow_id  VARCHAR(255) NOT NULL,
    run_id       VARCHAR(64) NOT NULL,
    kind         SMALLINT NOT NULL,
    ref_id       BIGINT NOT NULL,
    ref_text     TEXT,
    attempt      INT NOT NULL,
    due_ms       BIGINT NOT NULL,
    -- An engine leases a batch of due timers; a crashed engine's lease expires and another engine takes them.
    lease_ms     BIGINT
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX wf_timers_due ON wf_timers (due_ms, id);

CREATE TABLE wf_queries (
    id           BIGINT AUTO_INCREMENT PRIMARY KEY,
    namespace_id VARCHAR(64) NOT NULL,
    run_id       VARCHAR(64) NOT NULL,
    request      LONGBLOB NOT NULL,
    state        SMALLINT NOT NULL,
    result       LONGBLOB,
    created_ms   BIGINT NOT NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- Custom search attributes: registered names and types, and one row per run, name and value (several for lists).
CREATE TABLE wf_search_attribute_defs (
    namespace_id VARCHAR(64) NOT NULL,
    name         VARCHAR(255) NOT NULL,
    type         INT NOT NULL,
    PRIMARY KEY (namespace_id, name)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE wf_search_attributes (
    namespace_id VARCHAR(64) NOT NULL,
    run_id       VARCHAR(64) NOT NULL,
    name         VARCHAR(255) NOT NULL,
    kw           VARCHAR(2048),
    num          DOUBLE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX wf_search_attributes_by_run ON wf_search_attributes (namespace_id, run_id);
CREATE INDEX wf_search_attributes_by_kw ON wf_search_attributes (namespace_id, name, kw(191));
CREATE INDEX wf_search_attributes_by_num ON wf_search_attributes (namespace_id, name, num);

-- Worker versioning: a deployment (the integration) and its versions (build ids), recorded from worker polls.
CREATE TABLE wf_deployments (
    namespace_id     VARCHAR(64) NOT NULL,
    deployment       VARCHAR(255) NOT NULL,
    current_build_id VARCHAR(255),
    manual           INT NOT NULL,
    created_ms       BIGINT NOT NULL,
    changed_ms       BIGINT NOT NULL,
    upgrade_owner    VARCHAR(255),
    upgrade_lease_ms BIGINT,
    PRIMARY KEY (namespace_id, deployment)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE wf_deployment_versions (
    namespace_id     VARCHAR(64) NOT NULL,
    deployment       VARCHAR(255) NOT NULL,
    build_id         VARCHAR(255) NOT NULL,
    first_poll_ms    BIGINT NOT NULL,
    last_poll_ms     BIGINT NOT NULL,
    current_since_ms BIGINT,
    last_current_ms  BIGINT,
    PRIMARY KEY (namespace_id, deployment, build_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- Runs the safe upgrade could not move to a new version: replaying their history on it failed.
CREATE TABLE wf_upgrade_failures (
    namespace_id VARCHAR(64) NOT NULL,
    run_id       VARCHAR(64) NOT NULL,
    from_build   VARCHAR(255) NOT NULL,
    to_build     VARCHAR(255) NOT NULL,
    message      TEXT NOT NULL,
    at_ms        BIGINT NOT NULL,
    PRIMARY KEY (namespace_id, run_id, to_build)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
CREATE INDEX wf_executions_by_build ON wf_executions (namespace_id, build_id, status);

CREATE TABLE wf_engine_lock (
    id           INT PRIMARY KEY,
    owner        VARCHAR(255) NOT NULL,
    heartbeat_ms BIGINT NOT NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- Wake-up keys for engines on a database without LISTEN/NOTIFY; each engine polls and deletes old rows.
CREATE TABLE wf_signals (
    id         BIGINT AUTO_INCREMENT PRIMARY KEY,
    keys_text  TEXT NOT NULL,
    created_ms BIGINT NOT NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
