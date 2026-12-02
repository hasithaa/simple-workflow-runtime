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

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.InvalidProtocolBufferException;
import io.ballerina.lib.workflow.engine.store.ConflictException;
import io.ballerina.lib.workflow.engine.store.Dialect;
import io.ballerina.lib.workflow.engine.store.Tx;
import io.temporal.api.history.v1.History;
import io.temporal.api.history.v1.HistoryEvent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

// SQL for executions, history, tasks and timers. Execution transactions only insert tasks and timers, never lock them.
final class ExecutionStore {
    static final int TASK_WORKFLOW = 1;
    static final int TASK_ACTIVITY = 2;
    static final int TASK_QUERY = 3;

    static final int TIMER_USER = 1;
    static final int TIMER_ACTIVITY_TIMEOUT = 2;
    static final int TIMER_ACTIVITY_RETRY = 3;
    static final int TIMER_WORKFLOW_TASK_TIMEOUT = 4;
    static final int TIMER_WORKFLOW_RUN_TIMEOUT = 5;
    // Outbox kinds: due at once, they carry effects on other executions out of the originating transaction.
    static final int TIMER_START_CHILD = 6;
    static final int TIMER_CHILD_CLOSED = 7;
    static final int TIMER_SIGNAL_EXTERNAL = 8;
    static final int TIMER_CANCEL_EXTERNAL = 9;
    static final int TIMER_PARENT_CLOSE_POLICY = 10;
    // Timer kinds are numbered without gaps; an engine claims only the kinds it knows, so rows a newer engine
    // wrote during a rolling deployment wait for that engine.
    static final int MAX_KNOWN_TIMER_KIND = TIMER_PARENT_CLOSE_POLICY;

    static final int QUERY_PENDING = 0;
    static final int QUERY_DISPATCHED = 1;
    static final int QUERY_ANSWERED = 2;
    static final int QUERY_FAILED = 3;

    private static final ObjectMapper JSON = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    record Loaded(MutableState state, long dbVersion) {
    }

    record CurrentExecution(String runId, int status, String requestId) {
    }

    record TaskRow(long id, String namespaceId, String taskQueue, int kind, String workflowId, String runId,
                   long scheduledEventId, int attempt, String buildId) {
    }

    // Which tasks a poller may claim: an unversioned worker takes unversioned tasks; a versioned worker takes tasks
    // pinned to its build, plus unpinned ones while its build is the deployment's current version.
    public record BuildFilter(String buildId, boolean current) {
        static final BuildFilter UNVERSIONED = new BuildFilter(null, false);

        String sql() {
            if (buildId == null) {
                return " AND build_id IS NULL";
            }
            return current ? " AND (build_id IS NULL OR build_id = ?)" : " AND build_id = ?";
        }
    }

    record TimerRow(long id, String namespaceId, String workflowId, String runId, int kind, long refId,
                    String refText, int attempt) {
    }

    record QueryRow(long id, String namespaceId, String runId, int state, byte[] request, byte[] result) {
    }

    Loaded load(Tx tx, String namespaceId, String runId, boolean forUpdate) throws SQLException {
        Dialect.Lock lock = forUpdate ? Dialect.Lock.UPDATE : Dialect.Lock.NONE;
        String sql = "SELECT state, db_version FROM " + tx.dialect().from("wf_executions", lock)
                + " WHERE namespace_id = ? AND run_id = ?" + tx.dialect().lockClause(lock);
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            ps.setString(2, runId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new Loaded(fromJson(rs.getBytes(1)), rs.getLong(2));
            }
        }
    }

    void insert(Tx tx, MutableState ms) throws SQLException {
        String sql = "INSERT INTO wf_executions (namespace_id, run_id, workflow_id, workflow_type, task_queue, status,"
                + " next_event_id, db_version, state, start_ms, close_ms, build_id)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, NULL, ?)";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, ms.namespaceId);
            ps.setString(2, ms.runId);
            ps.setString(3, ms.workflowId);
            ps.setString(4, ms.workflowType);
            ps.setString(5, ms.taskQueue);
            ps.setInt(6, ms.status);
            ps.setLong(7, ms.nextEventId);
            ps.setBytes(8, toJson(ms));
            ps.setLong(9, ms.startMs);
            ps.setString(10, ms.buildId);
            ps.executeUpdate();
        }
    }

    void update(Tx tx, MutableState ms, long expectedVersion) throws SQLException {
        String sql = "UPDATE wf_executions SET status = ?, next_event_id = ?, db_version = db_version + 1, state = ?,"
                + " close_ms = ?, build_id = ? WHERE namespace_id = ? AND run_id = ? AND db_version = ?";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setInt(1, ms.status);
            ps.setLong(2, ms.nextEventId);
            ps.setBytes(3, toJson(ms));
            if (ms.closeMs > 0) {
                ps.setLong(4, ms.closeMs);
            } else {
                ps.setNull(4, Types.BIGINT);
            }
            ps.setString(5, ms.buildId);
            ps.setString(6, ms.namespaceId);
            ps.setString(7, ms.runId);
            ps.setLong(8, expectedVersion);
            if (ps.executeUpdate() != 1) {
                throw new ConflictException("execution " + ms.runId + " changed concurrently");
            }
        }
    }

    CurrentExecution current(Tx tx, String namespaceId, String workflowId, boolean forUpdate) throws SQLException {
        Dialect.Lock lock = forUpdate ? Dialect.Lock.UPDATE : Dialect.Lock.NONE;
        String sql = "SELECT run_id, status, request_id FROM " + tx.dialect().from("wf_current_executions", lock)
                + " WHERE namespace_id = ? AND workflow_id = ?" + tx.dialect().lockClause(lock);
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            ps.setString(2, workflowId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new CurrentExecution(rs.getString(1), rs.getInt(2), rs.getString(3)) : null;
            }
        }
    }

    void insertCurrent(Tx tx, MutableState ms, String requestId) throws SQLException {
        String sql = "INSERT INTO wf_current_executions (namespace_id, workflow_id, run_id, status, request_id)"
                + " VALUES (?, ?, ?, ?, ?)";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, ms.namespaceId);
            ps.setString(2, ms.workflowId);
            ps.setString(3, ms.runId);
            ps.setInt(4, ms.status);
            ps.setString(5, requestId);
            ps.executeUpdate();
        }
    }

    void replaceCurrent(Tx tx, MutableState ms, String requestId) throws SQLException {
        String sql = "UPDATE wf_current_executions SET run_id = ?, status = ?, request_id = ?"
                + " WHERE namespace_id = ? AND workflow_id = ?";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, ms.runId);
            ps.setInt(2, ms.status);
            ps.setString(3, requestId);
            ps.setString(4, ms.namespaceId);
            ps.setString(5, ms.workflowId);
            ps.executeUpdate();
        }
    }

    void updateCurrentStatus(Tx tx, MutableState ms) throws SQLException {
        String sql = "UPDATE wf_current_executions SET status = ? WHERE namespace_id = ? AND workflow_id = ?"
                + " AND run_id = ?";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setInt(1, ms.status);
            ps.setString(2, ms.namespaceId);
            ps.setString(3, ms.workflowId);
            ps.setString(4, ms.runId);
            ps.executeUpdate();
        }
    }

    void appendHistory(Tx tx, String namespaceId, String runId, List<HistoryEvent> events) throws SQLException {
        if (events.isEmpty()) {
            return;
        }
        String sql = "INSERT INTO wf_history (namespace_id, run_id, first_event_id, last_event_id, data)"
                + " VALUES (?, ?, ?, ?, ?)";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            ps.setString(2, runId);
            ps.setLong(3, events.get(0).getEventId());
            ps.setLong(4, events.get(events.size() - 1).getEventId());
            ps.setBytes(5, History.newBuilder().addAllEvents(events).build().toByteArray());
            ps.executeUpdate();
        }
    }

    // Events with fromEventId <= id <= toEventId; toEventId <= 0 means no upper bound.
    List<HistoryEvent> readHistory(Connection conn, String namespaceId, String runId, long fromEventId,
                                   long toEventId) throws SQLException {
        String sql = "SELECT data FROM wf_history WHERE namespace_id = ? AND run_id = ? AND last_event_id >= ?"
                + " ORDER BY first_event_id";
        List<HistoryEvent> events = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            ps.setString(2, runId);
            ps.setLong(3, fromEventId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    for (HistoryEvent e : History.parseFrom(rs.getBytes(1)).getEventsList()) {
                        if (e.getEventId() >= fromEventId && (toEventId <= 0 || e.getEventId() <= toEventId)) {
                            events.add(e);
                        }
                    }
                }
            } catch (InvalidProtocolBufferException e) {
                throw new SQLException("corrupt history batch for run " + runId, e);
            }
        }
        return events;
    }

    void insertTask(Tx tx, String namespaceId, String taskQueue, int kind, String workflowId, String runId,
                    long scheduledEventId, int attempt, String buildId, long delayMs) throws SQLException {
        String sql = "INSERT INTO wf_tasks (namespace_id, task_queue, kind, workflow_id, run_id, scheduled_event_id,"
                + " attempt, build_id, visible_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, " + tx.dialect().nowMillis()
                + " + ?)";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            ps.setString(2, taskQueue);
            ps.setInt(3, kind);
            ps.setString(4, workflowId);
            ps.setString(5, runId);
            ps.setLong(6, scheduledEventId);
            ps.setInt(7, attempt);
            ps.setString(8, buildId);
            ps.setLong(9, Math.max(0, delayMs));
            ps.executeUpdate();
        }
    }

    // Locks and deletes the oldest visible task of a queue; concurrent claimers skip it on Postgres.
    TaskRow claimTask(Tx tx, String namespaceId, String taskQueue, int kind) throws SQLException {
        return claimTask(tx, namespaceId, taskQueue, kind, kind, BuildFilter.UNVERSIONED);
    }

    TaskRow claimTask(Tx tx, String namespaceId, String taskQueue, int kind, int otherKind, BuildFilter build)
            throws SQLException {
        String sql = "SELECT id, kind, workflow_id, run_id, scheduled_event_id, attempt, build_id FROM "
                + tx.dialect().from("wf_tasks", Dialect.Lock.SKIP_LOCKED)
                + " WHERE namespace_id = ? AND task_queue = ? AND kind IN (?, ?) AND visible_ms <= "
                + tx.dialect().nowMillis() + build.sql() + " ORDER BY visible_ms, id" + tx.lockedLimit()
                + tx.dialect().lockClause(Dialect.Lock.SKIP_LOCKED);
        TaskRow row;
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            ps.setString(2, taskQueue);
            ps.setInt(3, kind);
            ps.setInt(4, otherKind);
            int next = 5;
            if (build.buildId() != null) {
                ps.setString(next++, build.buildId());
            }
            tx.limitLocked(ps, next, 1);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                row = new TaskRow(rs.getLong(1), namespaceId, taskQueue, rs.getInt(2), rs.getString(3),
                        rs.getString(4), rs.getLong(5), rs.getInt(6), rs.getString(7));
            }
        }
        try (PreparedStatement ps = tx.connection().prepareStatement("DELETE FROM wf_tasks WHERE id = ?")) {
            ps.setLong(1, row.id());
            ps.executeUpdate();
        }
        return row;
    }

    void insertTimer(Tx tx, MutableState ms, int kind, long refId, String refText, int attempt, long delayMs)
            throws SQLException {
        insertTimer(tx, ms.namespaceId, ms.workflowId, ms.runId, kind, refId, refText, attempt, delayMs);
    }

    void insertTimer(Tx tx, String namespaceId, String workflowId, String runId, int kind, long refId,
                     String refText, int attempt, long delayMs) throws SQLException {
        String sql = "INSERT INTO wf_timers (namespace_id, workflow_id, run_id, kind, ref_id, ref_text, attempt,"
                + " due_ms) VALUES (?, ?, ?, ?, ?, ?, ?, " + tx.dialect().nowMillis() + " + ?)";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            ps.setString(2, workflowId);
            ps.setString(3, runId);
            ps.setInt(4, kind);
            ps.setLong(5, refId);
            ps.setString(6, refText);
            ps.setInt(7, attempt);
            ps.setLong(8, Math.max(0, delayMs));
            ps.executeUpdate();
        }
    }

    List<Long> dueTimerIds(Tx tx, int limit) throws SQLException {
        String sql = "SELECT id FROM wf_timers WHERE kind <= " + MAX_KNOWN_TIMER_KIND + " AND due_ms <= "
                + tx.dialect().nowMillis() + " ORDER BY due_ms, id" + tx.dialect().limit();
        List<Long> ids = new ArrayList<>();
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getLong(1));
                }
            }
        }
        return ids;
    }

    // Leases up to limit due timers this engine knows; rows leased by another live engine are skipped.
    List<TimerRow> leaseDueTimers(Tx tx, int limit, long leaseMs) throws SQLException {
        if (!tx.dialect().hasReturning()) {
            return leaseDueTimersInTwoSteps(tx, limit, leaseMs);
        }
        String now = tx.dialect().nowMillis();
        String sql = "UPDATE wf_timers SET lease_ms = " + now + " + ? WHERE id IN (SELECT id FROM wf_timers"
                + " WHERE kind <= " + MAX_KNOWN_TIMER_KIND + " AND due_ms <= " + now
                + " AND (lease_ms IS NULL OR lease_ms <= " + now + ") ORDER BY due_ms, id LIMIT ?"
                + tx.dialect().lockClause(Dialect.Lock.SKIP_LOCKED) + ")"
                + " RETURNING id, namespace_id, workflow_id, run_id, kind, ref_id, ref_text, attempt";
        List<TimerRow> rows = new ArrayList<>();
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setLong(1, leaseMs);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(new TimerRow(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4),
                            rs.getInt(5), rs.getLong(6), rs.getString(7), rs.getInt(8)));
                }
            }
        }
        return rows;
    }

    // Without UPDATE ... RETURNING (MySQL, Oracle): lock the due rows, then lease them.
    private List<TimerRow> leaseDueTimersInTwoSteps(Tx tx, int limit, long leaseMs) throws SQLException {
        String now = tx.dialect().nowMillis();
        String sql = "SELECT id, namespace_id, workflow_id, run_id, kind, ref_id, ref_text, attempt FROM "
                + tx.dialect().from("wf_timers", Dialect.Lock.SKIP_LOCKED)
                + " WHERE kind <= " + MAX_KNOWN_TIMER_KIND + " AND due_ms <= " + now
                + " AND (lease_ms IS NULL OR lease_ms <= " + now + ") ORDER BY due_ms, id" + tx.lockedLimit()
                + tx.dialect().lockClause(Dialect.Lock.SKIP_LOCKED);
        List<TimerRow> rows = new ArrayList<>();
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            tx.limitLocked(ps, 1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next() && rows.size() < limit) {
                    rows.add(new TimerRow(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4),
                            rs.getInt(5), rs.getLong(6), rs.getString(7), rs.getInt(8)));
                }
            }
        }
        if (!rows.isEmpty()) {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "UPDATE wf_timers SET lease_ms = " + now + " + ? WHERE id = ?")) {
                for (TimerRow row : rows) {
                    ps.setLong(1, leaseMs);
                    ps.setLong(2, row.id());
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        }
        return rows;
    }

    void deleteTimers(Tx tx, List<Long> ids) throws SQLException {
        if (ids.isEmpty()) {
            return;
        }
        try (PreparedStatement ps = tx.connection().prepareStatement("DELETE FROM wf_timers WHERE id = ?")) {
            for (Long id : ids) {
                ps.setLong(1, id);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    // Current state of several runs in one read, without locks; for cheap staleness checks.
    Map<String, MutableState> loadStates(Tx tx, String namespaceId, java.util.Collection<String> runIds)
            throws SQLException {
        Map<String, MutableState> out = new java.util.HashMap<>();
        if (runIds.isEmpty()) {
            return out;
        }
        String marks = String.join(", ", java.util.Collections.nCopies(runIds.size(), "?"));
        String sql = "SELECT run_id, state FROM wf_executions WHERE namespace_id = ? AND run_id IN (" + marks + ")";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            int i = 2;
            for (String runId : runIds) {
                ps.setString(i++, runId);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.put(rs.getString(1), fromJson(rs.getBytes(2)));
                }
            }
        }
        return out;
    }

    // Milliseconds until the earliest timer is due, or -1 when there is none.
    long millisToNextTimer(Tx tx) throws SQLException {
        String now = tx.dialect().nowMillis();
        String sql = "SELECT MIN(CASE WHEN lease_ms IS NOT NULL AND lease_ms > " + now + " THEN lease_ms"
                + " ELSE due_ms END) - " + now + " FROM wf_timers WHERE kind <= " + MAX_KNOWN_TIMER_KIND;
        try (PreparedStatement ps = tx.connection().prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                long v = rs.getLong(1);
                return rs.wasNull() ? -1 : Math.max(0, v);
            }
            return -1;
        }
    }

    TimerRow claimTimer(Tx tx, long id) throws SQLException {
        String sql = "SELECT id, namespace_id, workflow_id, run_id, kind, ref_id, ref_text, attempt FROM "
                + tx.dialect().from("wf_timers", Dialect.Lock.SKIP_LOCKED) + " WHERE id = ? AND kind <= "
                + MAX_KNOWN_TIMER_KIND + tx.dialect().lockClause(Dialect.Lock.SKIP_LOCKED);
        TimerRow row;
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                row = new TimerRow(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getInt(5),
                        rs.getLong(6), rs.getString(7), rs.getInt(8));
            }
        }
        try (PreparedStatement ps = tx.connection().prepareStatement("DELETE FROM wf_timers WHERE id = ?")) {
            ps.setLong(1, id);
            ps.executeUpdate();
        }
        return row;
    }

    // Drops a run's task from a queue; a row a poller holds is skipped, since that claim deletes it anyway.
    void deleteTask(Tx tx, String namespaceId, String taskQueue, int kind, String runId, long scheduledEventId)
            throws SQLException {
        String sql = "SELECT id FROM " + tx.dialect().from("wf_tasks", Dialect.Lock.SKIP_LOCKED)
                + " WHERE namespace_id = ? AND task_queue = ? AND kind = ? AND run_id = ? AND scheduled_event_id = ?"
                + tx.dialect().lockClause(Dialect.Lock.SKIP_LOCKED);
        List<Long> ids = new ArrayList<>();
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            ps.setString(2, taskQueue);
            ps.setInt(3, kind);
            ps.setString(4, runId);
            ps.setLong(5, scheduledEventId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getLong(1));
                }
            }
        }
        try (PreparedStatement ps = tx.connection().prepareStatement("DELETE FROM wf_tasks WHERE id = ?")) {
            for (long id : ids) {
                ps.setLong(1, id);
                ps.executeUpdate();
            }
        }
    }

    // Runs with a task waiting on a queue; used to move sticky tasks back when a worker shuts down.
    List<String> runsWithTasks(Tx tx, String namespaceId, String taskQueue, int kind) throws SQLException {
        String sql = "SELECT DISTINCT run_id FROM wf_tasks WHERE namespace_id = ? AND task_queue = ? AND kind = ?";
        List<String> runs = new ArrayList<>();
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, namespaceId);
            ps.setString(2, taskQueue);
            ps.setInt(3, kind);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    runs.add(rs.getString(1));
                }
            }
        }
        return runs;
    }

    long insertQuery(Tx tx, String namespaceId, String runId, byte[] request) throws SQLException {
        return tx.insertReturningId("INSERT INTO wf_queries (namespace_id, run_id, request, state, created_ms)"
                + " VALUES (?, ?, ?, ?, " + tx.dialect().nowMillis() + ")", ps -> {
                    ps.setString(1, namespaceId);
                    ps.setString(2, runId);
                    ps.setBytes(3, request);
                    ps.setInt(4, QUERY_PENDING);
                });
    }

    QueryRow loadQuery(Tx tx, long id, boolean forUpdate) throws SQLException {
        Dialect.Lock lock = forUpdate ? Dialect.Lock.UPDATE : Dialect.Lock.NONE;
        String sql = "SELECT id, namespace_id, run_id, state, request, result FROM "
                + tx.dialect().from("wf_queries", lock) + " WHERE id = ?" + tx.dialect().lockClause(lock);
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setLong(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new QueryRow(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getInt(4),
                        rs.getBytes(5), rs.getBytes(6)) : null;
            }
        }
    }

    // Moves a query on only from the expected state, so a late answer cannot overwrite a cancelled query.
    boolean setQueryState(Tx tx, long id, int expectedState, int state, byte[] result) throws SQLException {
        String sql = "UPDATE wf_queries SET state = ?, result = ? WHERE id = ? AND state = ?";
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setInt(1, state);
            ps.setBytes(2, result);
            ps.setLong(3, id);
            ps.setInt(4, expectedState);
            return ps.executeUpdate() == 1;
        }
    }

    void deleteQuery(Tx tx, long id) throws SQLException {
        try (PreparedStatement ps = tx.connection().prepareStatement("DELETE FROM wf_queries WHERE id = ?")) {
            ps.setLong(1, id);
            ps.executeUpdate();
        }
    }

    static byte[] toJson(MutableState ms) {
        try {
            return JSON.writeValueAsBytes(ms);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static MutableState fromJson(byte[] data) {
        try {
            return JSON.readValue(data, MutableState.class);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
