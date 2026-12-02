/*
 * Copyright (c) 2026, Choreo Labs LLC. (https://choreolabs.com).
 *
 * Choreo Labs licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.workflow.engine.core;

import io.ballerina.lib.workflow.engine.store.Database;
import io.ballerina.lib.workflow.engine.store.Tx;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

// Enforces each namespace's retention: deletes everything kept for runs that closed longer ago than the retention
// (0 keeps them forever). A sweep rather than a timer per run, so a changed retention also applies to runs that
// already closed. Running workflows are never touched.
final class RetentionSweeper implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(RetentionSweeper.class);
    private static final long INTERVAL_MS = 60_000;
    private static final long FIRST_SWEEP_MS = 10_000;
    private static final int BATCH = 500;
    // Rows that belong to a run; executions go last, so nothing refers to a run that is already gone.
    private static final String[] RUN_TABLES = {"wf_tasks", "wf_timers", "wf_queries", "wf_search_attributes",
            "wf_upgrade_failures", "wf_history"};

    private final Database db;
    private final Thread thread;
    private volatile boolean running = true;

    RetentionSweeper(Database db, String engineId) {
        this.db = db;
        this.thread = Thread.ofPlatform().daemon().name("wf-retention-" + engineId).unstarted(this::run);
    }

    void start() {
        thread.start();
    }

    private void run() {
        try {
            Thread.sleep(FIRST_SWEEP_MS);
            while (running) {
                try {
                    int deleted = sweep();
                    if (deleted > 0) {
                        LOG.info("deleted {} closed workflow runs past their retention", deleted);
                    }
                } catch (RuntimeException e) {
                    LOG.warn("retention sweep failed; it runs again later", e);
                }
                Thread.sleep(INTERVAL_MS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // Deletes every expired run now; returns how many. Several engines may sweep at once: a run deleted by one is
    // simply gone for the others.
    int sweep() {
        int total = 0;
        while (true) {
            List<String[]> expired = db.read(this::expired);
            if (!expired.isEmpty()) {
                total += db.inTx(tx -> delete(tx, expired));
            }
            if (expired.size() < BATCH) {
                return total;
            }
        }
    }

    private List<String[]> expired(Tx tx) throws SQLException {
        String sql = "SELECT e.namespace_id, e.run_id FROM wf_executions e"
                + " JOIN wf_namespaces n ON n.id = e.namespace_id"
                + " WHERE n.retention_ms > 0 AND e.close_ms IS NOT NULL AND e.status != ?"
                + " AND e.close_ms < " + tx.dialect().nowMillis() + " - n.retention_ms ORDER BY e.close_ms"
                + tx.dialect().limit();
        List<String[]> runs = new ArrayList<>();
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setInt(1, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE);
            ps.setInt(2, BATCH);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    runs.add(new String[]{rs.getString(1), rs.getString(2)});
                }
            }
        }
        return runs;
    }

    private static int delete(Tx tx, List<String[]> runs) throws SQLException {
        for (String table : RUN_TABLES) {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "DELETE FROM " + table + " WHERE namespace_id = ? AND run_id = ?")) {
                for (String[] run : runs) {
                    ps.setString(1, run[0]);
                    ps.setString(2, run[1]);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
        // The current pointer goes only while it still names this run; a newer run of the workflow id keeps it.
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "DELETE FROM wf_current_executions WHERE namespace_id = ? AND run_id = ?")) {
            for (String[] run : runs) {
                ps.setString(1, run[0]);
                ps.setString(2, run[1]);
                ps.addBatch();
            }
            ps.executeBatch();
        }
        int deleted = 0;
        // Re-checked under the delete: a run reset or reopened since the read is not removed.
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "DELETE FROM wf_executions WHERE namespace_id = ? AND run_id = ? AND close_ms IS NOT NULL"
                        + " AND status != ?")) {
            for (String[] run : runs) {
                ps.setString(1, run[0]);
                ps.setString(2, run[1]);
                ps.setInt(3, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE);
                ps.addBatch();
            }
            for (int n : ps.executeBatch()) {
                deleted += Math.max(0, n);
            }
        }
        return deleted;
    }

    @Override
    public void close() {
        running = false;
        thread.interrupt();
    }
}
