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

package io.ballerina.lib.workflow.loadtest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.ballerina.lib.workflow.engine.core.MutableState;
import io.ballerina.lib.workflow.engine.store.Database;
import io.temporal.api.common.v1.Payloads;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.failure.v1.Failure;
import io.temporal.api.history.v1.History;
import io.temporal.api.history.v1.HistoryEvent;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

// Checks every instance of a ledger against the engine's database (live, a restored dump, or a copied SQLite file).
// It reads the tables directly and trusts nothing the engine or the driver reported.
final class Verifier {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long TIMER_TOLERANCE_MS = 10;

    record Issue(String workflowId, String check, String message) {
    }

    static final class Report {
        final Map<String, Integer> byCheck = new TreeMap<>();
        final List<Issue> issues = new ArrayList<>();
        int instances;
        int runs;
        int events;
        // Timing expectations not enforced because the run overlapped a crash.
        int relaxed;

        void add(String workflowId, String check, String message) {
            byCheck.merge(check, 1, Integer::sum);
            issues.add(new Issue(workflowId, check, message));
        }

        boolean ok() {
            return issues.isEmpty();
        }

        String render(int maxIssues) {
            StringBuilder out = new StringBuilder();
            out.append(String.format("verifier: %d instances, %d runs, %d history events: %s%n", instances, runs,
                    events, ok() ? "ALL CHECKS PASSED" : issues.size() + " ISSUES"));
            if (relaxed > 0) {
                out.append(String.format("  %d timing expectations relaxed for runs that overlapped a crash%n",
                        relaxed));
            }
            byCheck.forEach((check, n) -> out.append(String.format("  %-28s %d%n", check, n)));
            issues.stream().limit(maxIssues).forEach(i -> out.append(String.format("  - %s [%s] %s%n",
                    i.workflowId(), i.check(), i.message())));
            if (issues.size() > maxIssues) {
                out.append("  ... ").append(issues.size() - maxIssues).append(" more\n");
            }
            return out.toString();
        }
    }

    private record Run(String runId, int status, long nextEventId, MutableState state, long startMs, Long closeMs,
                       List<HistoryEvent> events, String historyError) {
    }

    private final Database db;

    Verifier(Database db) {
        this.db = db;
    }

    Report verify(List<Ledger.Instance> ledger) {
        Report report = new Report();
        String namespaceId = db.read(tx -> {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT id FROM wf_namespaces WHERE name = 'default'");
                 ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        });
        if (namespaceId == null) {
            report.add("-", "database", "namespace 'default' is missing");
            return report;
        }
        for (Ledger.Instance in : ledger) {
            report.instances++;
            verifyInstance(namespaceId, in, report);
        }
        return report;
    }

    // ---------------------------------------------------------------- one instance

    private void verifyInstance(String namespaceId, Ledger.Instance in, Report report) {
        String id = in.workflowId;
        List<Run> runs = loadRuns(namespaceId, id);
        report.runs += runs.size();
        for (Ledger.Action a : in.actions) {
            if (in.disturbed && !a.outcomeAsExpected() && id.equals(a.target) && !"error".equals(a.outcome)) {
                // A crash shifted when this action met the run (a delayed deadline, or a delayed earlier step that
                // made this one go out late); the run is still checked against its own history.
                report.relaxed++;
            } else if (!a.outcomeAsExpected()) {
                report.add(id, "driver.actionOutcome", a.kind + " at " + a.atMs + "ms expected " + a.expect + " got "
                        + a.outcome + (a.detail == null ? "" : " (" + a.detail + ")"));
            }
        }
        if (runs.isEmpty()) {
            report.add(id, "table.missingRun", "no execution in the database");
            return;
        }
        for (Run run : runs) {
            report.events += run.events().size();
            checkHistory(id, run, report);
            checkTables(namespaceId, id, run, report);
        }
        checkCurrent(namespaceId, id, runs, report);

        Run last = runs.get(runs.size() - 1);
        HistoryEvent close = closeEvent(last);
        String status = close == null ? "RUNNING" : statusName(close);
        String result = close != null && close.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
                ? text(close.getWorkflowExecutionCompletedEventAttributes().getResult()) : null;
        String failureType = close != null && close.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED
                ? failureType(close.getWorkflowExecutionFailedEventAttributes().getFailure()) : null;
        boolean timingOnly = in.disturbed && in.expected.status.equals(status)
                && (in.expected.failureType == null || in.expected.failureType.equals(failureType));
        if (timingOnly && !matches(in.expected, status, result, failureType)) {
            report.relaxed++;
        } else if (!matches(in.expected, status, result, failureType)) {
            report.add(id, "outcome.expected", "expected " + describe(in.expected) + " but the database has "
                    + status + (result != null ? " '" + result + "'" : "")
                    + (failureType != null ? " (" + failureType + ")" : ""));
        }
        if (in.observed.status != null && !in.observed.status.equals(status)) {
            report.add(id, "outcome.driverAgrees", "driver saw " + in.observed.status + ", database has " + status);
        } else if (result != null && in.observed.result != null && !result.equals(in.observed.result)) {
            report.add(id, "outcome.driverAgrees", "driver saw '" + in.observed.result + "', database has '"
                    + result + "'");
        }
        checkTemplate(id, in, runs, result, report);
    }

    static boolean matches(Ledger.Expected expected, String status, String result, String failureType) {
        if (!expected.status.equals(status)) {
            return false;
        }
        if (expected.result != null && !expected.result.equals(result)) {
            return false;
        }
        if (expected.resultPrefix != null && (result == null || !result.startsWith(expected.resultPrefix))) {
            return false;
        }
        return expected.failureType == null || expected.failureType.equals(failureType);
    }

    private static String describe(Ledger.Expected e) {
        return e.status + (e.result != null ? " '" + e.result + "'" : "")
                + (e.resultPrefix != null ? " '" + e.resultPrefix + "…'" : "")
                + (e.failureType != null ? " (" + e.failureType + ")" : "");
    }

    // What the run's own history says must agree with its result and with what the driver had accepted.
    private static void checkTemplate(String id, Ledger.Instance in, List<Run> runs, String result, Report report) {
        Map<String, Integer> completed = new HashMap<>();
        Map<Long, String> scheduledTypes = new HashMap<>();
        int signals = 0;
        int accepted = 0;
        int updatesCompleted = 0;
        for (Run run : runs) {
            for (HistoryEvent e : run.events()) {
                switch (e.getEventType()) {
                    case EVENT_TYPE_ACTIVITY_TASK_SCHEDULED -> scheduledTypes.put(e.getEventId(),
                            e.getActivityTaskScheduledEventAttributes().getActivityType().getName());
                    case EVENT_TYPE_ACTIVITY_TASK_COMPLETED -> completed.merge(scheduledTypes.get(
                            e.getActivityTaskCompletedEventAttributes().getScheduledEventId()), 1, Integer::sum);
                    case EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED -> signals++;
                    case EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED -> accepted++;
                    case EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED -> updatesCompleted++;
                    default -> {
                    }
                }
            }
        }
        long signalsSent = in.actions.stream().filter(a -> a.kind.equals("signal") && id.equals(a.target)
                && "ok".equals(a.outcome)).count();
        long updatesSent = in.actions.stream().filter(a -> a.kind.equals("update") && id.equals(a.target)
                && "ok".equals(a.outcome)).count();
        // A call that failed while an engine crashed may still have committed; such calls count either way.
        long signalsUnknown = in.disturbed ? in.actions.stream().filter(a -> a.kind.equals("signal")
                && id.equals(a.target) && "error".equals(a.outcome)).count() : 0;
        long updatesUnknown = in.disturbed ? in.actions.stream().filter(a -> a.kind.equals("update")
                && id.equals(a.target) && "error".equals(a.outcome)).count() : 0;
        if (signals < signalsSent || signals > signalsSent + signalsUnknown) {
            report.add(id, "outcome.signalCount", "history has " + signals + " signals, driver had " + signalsSent
                    + " accepted" + (signalsUnknown > 0 ? " and " + signalsUnknown + " unknown" : ""));
        }
        if (accepted < updatesSent || accepted > updatesSent + updatesUnknown || updatesCompleted != accepted) {
            report.add(id, "outcome.updateCount", "history has " + accepted + " accepted and " + updatesCompleted
                    + " completed updates, driver had " + updatesSent + " accepted");
        }
        if (result == null) {
            return;
        }
        checkAgainstHistory(id, in.template, runs.get(runs.size() - 1).events(), result, report);
        switch (in.template) {
            case Templates.SINGLE -> {
                int steps = in.actions.get(0).payload.get("failures").size();
                if (completed.getOrDefault("Charge", 0) != steps) {
                    report.add(id, "outcome.historyAgrees", steps + " steps but " + completed.getOrDefault(
                            "Charge", 0) + " completed charges");
                }
            }
            case Templates.HUMAN_TASK -> {
                int reminders = Integer.parseInt(result.substring(result.lastIndexOf('=') + 1));
                if (completed.getOrDefault("Remind", 0) != reminders) {
                    report.add(id, "outcome.historyAgrees", "result says " + reminders + " reminders, history has "
                            + completed.getOrDefault("Remind", 0));
                }
                if (result.startsWith("ESCALATED") != (completed.getOrDefault("Escalate", 0) == 1)) {
                    report.add(id, "outcome.historyAgrees", "escalation in result and history differ");
                }
            }
            default -> {
            }
        }
    }

    // The result must follow from what the run itself recorded, whatever the timing was: a shipment's result from
    // the signals in its history, an approval's from the decision it accepted.
    private static void checkAgainstHistory(String id, String template, List<HistoryEvent> events, String result,
                                            Report report) {
        try {
            if (template.equals(Templates.EVENTS)) {
                var input = JSON.readTree(events.get(0).getWorkflowExecutionStartedEventAttributes().getInput()
                        .getPayloads(0).getData().toString(StandardCharsets.UTF_8));
                String key = input.get("correlationKey").asText();
                int expectedEvents = input.get("expectedEvents").asInt();
                Set<String> seen = new HashSet<>();
                TreeMap<Integer, String> received = new TreeMap<>();
                int duplicates = 0;
                int wrong = 0;
                int invalid = 0;
                for (HistoryEvent e : events) {
                    if (e.getEventType() != EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) {
                        continue;
                    }
                    var ev = JSON.readTree(e.getWorkflowExecutionSignaledEventAttributes().getInput().getPayloads(0)
                            .getData().toString(StandardCharsets.UTF_8));
                    if (!seen.add(ev.get("eventId").asText())) {
                        duplicates++;
                    } else if (!key.equals(ev.path("correlationKey").asText(null))) {
                        wrong++;
                    } else if (ev.path("type").isNull() || ev.path("type").isMissingNode()) {
                        invalid++;
                    } else {
                        received.put(ev.get("seq").asInt(), ev.get("type").asText());
                    }
                }
                String counts = " dup=" + duplicates + " wrong=" + wrong + " invalid=" + invalid;
                String derived;
                if (received.size() == expectedEvents) {
                    derived = "DELIVERED " + new ArrayList<>(received.values()) + counts;
                } else {
                    List<Integer> missing = new ArrayList<>();
                    for (int seq = 1; seq <= expectedEvents; seq++) {
                        if (!received.containsKey(seq)) {
                            missing.add(seq);
                        }
                    }
                    derived = "INCOMPLETE missing=" + missing + counts;
                }
                if (!derived.equals(result)) {
                    report.add(id, "outcome.historyAgrees", "signals in history give '" + derived + "', result is '"
                            + result + "'");
                }
            } else if (template.equals(Templates.HUMAN_TASK)) {
                String derived = "ESCALATED";
                for (HistoryEvent e : events) {
                    if (e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) {
                        var d = JSON.readTree(e.getWorkflowExecutionUpdateAcceptedEventAttributes().getAcceptedRequest()
                                .getInput().getArgs().getPayloads(0).getData().toString(StandardCharsets.UTF_8));
                        derived = (d.get("approved").asBoolean() ? "APPROVED by " : "REJECTED by ")
                                + d.get("approver").asText();
                        break;
                    }
                }
                if (!result.startsWith(derived + " ")) {
                    report.add(id, "outcome.historyAgrees", "accepted decision gives '" + derived + "…', result is '"
                            + result + "'");
                }
            }
        } catch (IOException | RuntimeException e) {
            report.add(id, "outcome.historyAgrees", "cannot read the run's payloads: " + e.getMessage());
        }
    }

    // ---------------------------------------------------------------- history invariants

    private static void checkHistory(String id, Run run, Report report) {
        List<HistoryEvent> events = run.events();
        String where = "run " + run.runId().substring(0, 8) + ": ";
        if (run.historyError() != null) {
            report.add(id, "history.batches", where + run.historyError());
            return;
        }
        if (events.isEmpty() || events.get(0).getEventType() != EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED) {
            report.add(id, "history.start", where + "does not begin with WorkflowExecutionStarted");
            return;
        }
        for (int i = 0; i < events.size(); i++) {
            if (events.get(i).getEventId() != i + 1) {
                report.add(id, "history.eventIds", where + "event " + (i + 1) + " has id "
                        + events.get(i).getEventId());
                return;
            }
        }
        if (events.size() != run.nextEventId() - 1) {
            report.add(id, "history.length", where + events.size() + " events but next_event_id is "
                    + run.nextEventId());
        }
        Map<Long, HistoryEvent> byId = new HashMap<>();
        events.forEach(e -> byId.put(e.getEventId(), e));
        long openScheduled = 0;
        long openStarted = 0;
        Set<Long> closedActivities = new HashSet<>();
        Set<Long> closedTimers = new HashSet<>();
        Set<Long> acceptedUpdates = new HashSet<>();
        boolean closed = false;
        for (HistoryEvent e : events) {
            if (closed) {
                report.add(id, "history.afterClose", where + "event " + e.getEventId() + " " + e.getEventType()
                        + " after the close event");
                break;
            }
            EventType type = e.getEventType();
            if (isClose(type)) {
                closed = true;
                continue;
            }
            switch (type) {
                case EVENT_TYPE_WORKFLOW_TASK_SCHEDULED -> {
                    if (openScheduled != 0 || openStarted != 0) {
                        report.add(id, "history.workflowTasks", where + "task scheduled at " + e.getEventId()
                                + " while another is open");
                    }
                    openScheduled = e.getEventId();
                }
                case EVENT_TYPE_WORKFLOW_TASK_STARTED -> {
                    if (e.getWorkflowTaskStartedEventAttributes().getScheduledEventId() != openScheduled) {
                        report.add(id, "history.workflowTasks", where + "task started at " + e.getEventId()
                                + " for an unscheduled task");
                    }
                    openStarted = e.getEventId();
                }
                case EVENT_TYPE_WORKFLOW_TASK_COMPLETED, EVENT_TYPE_WORKFLOW_TASK_FAILED,
                     EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT -> {
                    long started = switch (type) {
                        case EVENT_TYPE_WORKFLOW_TASK_COMPLETED -> e.getWorkflowTaskCompletedEventAttributes()
                                .getStartedEventId();
                        case EVENT_TYPE_WORKFLOW_TASK_FAILED -> e.getWorkflowTaskFailedEventAttributes()
                                .getStartedEventId();
                        default -> e.getWorkflowTaskTimedOutEventAttributes().getStartedEventId();
                    };
                    if (started != openStarted || openStarted == 0) {
                        report.add(id, "history.workflowTasks", where + type + " at " + e.getEventId()
                                + " does not close the running task");
                    }
                    openScheduled = 0;
                    openStarted = 0;
                }
                default -> {
                    // Events that arrive during a running task are buffered until it ends (Temporal semantics).
                    if (openStarted != 0) {
                        report.add(id, "history.buffering", where + type + " at " + e.getEventId()
                                + " while workflow task " + openStarted + " was running");
                    }
                    checkReference(id, where, e, byId, closedActivities, closedTimers, acceptedUpdates, report);
                }
            }
        }
        boolean running = run.status() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE;
        if (closed == running) {
            report.add(id, "history.status", where + "status column " + run.status() + " but the history is "
                    + (closed ? "closed" : "open"));
        }
    }

    private static void checkReference(String id, String where, HistoryEvent e, Map<Long, HistoryEvent> byId,
                                       Set<Long> closedActivities, Set<Long> closedTimers, Set<Long> accepted,
                                       Report report) {
        long activity = switch (e.getEventType()) {
            case EVENT_TYPE_ACTIVITY_TASK_STARTED -> e.getActivityTaskStartedEventAttributes().getScheduledEventId();
            case EVENT_TYPE_ACTIVITY_TASK_COMPLETED -> e.getActivityTaskCompletedEventAttributes()
                    .getScheduledEventId();
            case EVENT_TYPE_ACTIVITY_TASK_FAILED -> e.getActivityTaskFailedEventAttributes().getScheduledEventId();
            case EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT -> e.getActivityTaskTimedOutEventAttributes()
                    .getScheduledEventId();
            case EVENT_TYPE_ACTIVITY_TASK_CANCELED -> e.getActivityTaskCanceledEventAttributes()
                    .getScheduledEventId();
            default -> -1;
        };
        if (activity >= 0) {
            HistoryEvent scheduled = byId.get(activity);
            if (scheduled == null || scheduled.getEventType() != EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED) {
                report.add(id, "history.references", where + e.getEventType() + " at " + e.getEventId()
                        + " refers to " + activity + ", not a scheduled activity");
            } else if (e.getEventType() == EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED) {
                int max = scheduled.getActivityTaskScheduledEventAttributes().getRetryPolicy().getMaximumAttempts();
                int attempt = e.getActivityTaskStartedEventAttributes().getAttempt();
                if (max > 0 && attempt > max) {
                    report.add(id, "history.retries", where + "attempt " + attempt + " exceeds " + max);
                }
            } else if (!closedActivities.add(activity)) {
                report.add(id, "history.references", where + "activity " + activity + " closed twice");
            }
            return;
        }
        if (e.getEventType() == EventType.EVENT_TYPE_TIMER_FIRED) {
            long startedId = e.getTimerFiredEventAttributes().getStartedEventId();
            HistoryEvent started = byId.get(startedId);
            if (started == null || started.getEventType() != EventType.EVENT_TYPE_TIMER_STARTED) {
                report.add(id, "history.references", where + "timer fired at " + e.getEventId()
                        + " for no started timer");
            } else {
                long due = Timestamps.toMillis(started.getEventTime())
                        + Durations.toMillis(started.getTimerStartedEventAttributes().getStartToFireTimeout());
                if (Timestamps.toMillis(e.getEventTime()) + TIMER_TOLERANCE_MS < due) {
                    report.add(id, "history.timerEarly", where + "timer " + startedId + " fired "
                            + (due - Timestamps.toMillis(e.getEventTime())) + "ms early");
                }
                if (!closedTimers.add(startedId)) {
                    report.add(id, "history.references", where + "timer " + startedId + " fired twice");
                }
            }
        } else if (e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) {
            accepted.add(e.getEventId());
        } else if (e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) {
            long acceptedId = e.getWorkflowExecutionUpdateCompletedEventAttributes().getAcceptedEventId();
            if (!accepted.remove(acceptedId)) {
                report.add(id, "history.references", where + "update completed at " + e.getEventId()
                        + " without its acceptance " + acceptedId);
            }
        }
    }

    // ---------------------------------------------------------------- table invariants

    private void checkTables(String namespaceId, String id, Run run, Report report) {
        boolean running = run.status() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE;
        if (running == (run.closeMs() != null)) {
            report.add(id, "table.closeTime", "close_ms and status disagree for run " + run.runId());
        }
        if (!running) {
            return;
        }
        // A running run must have something that will move it: a task row for a waiting task, a timeout for a
        // running one, and a task or retry timer for each activity that is not running.
        MutableState ms = run.state();
        List<long[]> tasks = db.read(tx -> {
            List<long[]> out = new ArrayList<>();
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT kind, scheduled_event_id, attempt FROM wf_tasks WHERE namespace_id = ? AND run_id = ?")) {
                ps.setString(1, namespaceId);
                ps.setString(2, run.runId());
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(new long[]{rs.getInt(1), rs.getLong(2), rs.getInt(3)});
                    }
                }
            }
            return out;
        });
        List<long[]> timers = db.read(tx -> {
            List<long[]> out = new ArrayList<>();
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT kind, ref_id, attempt FROM wf_timers WHERE namespace_id = ? AND run_id = ?")) {
                ps.setString(1, namespaceId);
                ps.setString(2, run.runId());
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(new long[]{rs.getInt(1), rs.getLong(2), rs.getInt(3)});
                    }
                }
            }
            return out;
        });
        MutableState.WorkflowTaskInfo wt = ms.workflowTask;
        if (wt != null && wt.startedEventId == 0 && tasks.stream().noneMatch(t -> t[0] == 1
                && t[1] == wt.scheduledEventId)) {
            report.add(id, "table.lostWork", "workflow task " + wt.scheduledEventId + " has no task row");
        }
        if (wt != null && wt.startedEventId != 0 && timers.stream().noneMatch(t -> t[0] == 4
                && t[1] == wt.scheduledEventId)) {
            report.add(id, "table.lostWork", "running workflow task " + wt.scheduledEventId + " has no timeout");
        }
        for (MutableState.ActivityInfo ai : ms.activities.values()) {
            boolean driven = ai.startedMs != 0
                    ? timers.stream().anyMatch(t -> t[0] == 2 && t[1] == ai.scheduledEventId)
                    : tasks.stream().anyMatch(t -> t[0] == 2 && t[1] == ai.scheduledEventId)
                    || timers.stream().anyMatch(t -> t[0] == 3 && t[1] == ai.scheduledEventId);
            if (!driven) {
                report.add(id, "table.lostWork", "activity " + ai.scheduledEventId + " has nothing to drive it");
            }
        }
        for (MutableState.TimerInfo ti : ms.timers.values()) {
            if (timers.stream().noneMatch(t -> t[0] == 1 && t[1] == ti.startedEventId)) {
                report.add(id, "table.lostWork", "timer " + ti.timerId + " has no timer row");
            }
        }
        report.add(id, "table.stillRunning", "run " + run.runId() + " is still running");
    }

    private void checkCurrent(String namespaceId, String id, List<Run> runs, Report report) {
        String[] current = db.read(tx -> {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT run_id, status FROM wf_current_executions WHERE namespace_id = ? AND workflow_id = ?")) {
                ps.setString(1, namespaceId);
                ps.setString(2, id);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? new String[]{rs.getString(1), String.valueOf(rs.getInt(2))} : null;
                }
            }
        });
        Run last = runs.get(runs.size() - 1);
        if (current == null) {
            report.add(id, "table.current", "no current_executions row");
        } else if (!current[0].equals(last.runId()) || Integer.parseInt(current[1]) != last.status()) {
            report.add(id, "table.current", "current_executions points to " + current[0] + " (status " + current[1]
                    + "), latest run is " + last.runId() + " (status " + last.status() + ")");
        }
    }

    // ---------------------------------------------------------------- loading

    private List<Run> loadRuns(String namespaceId, String workflowId) {
        return db.read(tx -> {
            List<Object[]> rows = new ArrayList<>();
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT run_id, status, next_event_id, state, start_ms, close_ms FROM wf_executions"
                            + " WHERE namespace_id = ? AND workflow_id = ? ORDER BY start_ms, run_id")) {
                ps.setString(1, namespaceId);
                ps.setString(2, workflowId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        long close = rs.getLong(6);
                        rows.add(new Object[]{rs.getString(1), rs.getInt(2), rs.getLong(3), rs.getBytes(4),
                                rs.getLong(5), rs.wasNull() ? null : close});
                    }
                }
            }
            List<Run> runs = new ArrayList<>();
            for (Object[] r : rows) {
                String runId = (String) r[0];
                List<HistoryEvent> events;
                String error = null;
                try {
                    events = history(tx.connection(), namespaceId, runId);
                } catch (SQLException e) {
                    events = List.of();
                    error = e.getMessage();
                }
                runs.add(new Run(runId, (Integer) r[1], (Long) r[2], state((byte[]) r[3]), (Long) r[4],
                        (Long) r[5], events, error));
            }
            return runs;
        });
    }

    // Batches must tile the history: each starts right after the previous one ends.
    private static List<HistoryEvent> history(java.sql.Connection conn, String namespaceId, String runId)
            throws SQLException {
        List<HistoryEvent> events = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT first_event_id, last_event_id, data FROM wf_history"
                + " WHERE namespace_id = ? AND run_id = ? ORDER BY first_event_id")) {
            ps.setString(1, namespaceId);
            ps.setString(2, runId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    List<HistoryEvent> batch = History.parseFrom(rs.getBytes(3)).getEventsList();
                    if (batch.isEmpty() || batch.get(0).getEventId() != rs.getLong(1)
                            || batch.get(batch.size() - 1).getEventId() != rs.getLong(2)) {
                        throw new SQLException("history batch " + rs.getLong(1) + " of run " + runId
                                + " does not match its id range");
                    }
                    events.addAll(batch);
                }
            } catch (InvalidProtocolBufferException e) {
                throw new SQLException("corrupt history of run " + runId, e);
            }
        }
        return events;
    }

    private static MutableState state(byte[] json) {
        try {
            return JSON.readValue(json, MutableState.class);
        } catch (IOException e) {
            throw new IllegalStateException("corrupt state", e);
        }
    }

    // ---------------------------------------------------------------- helpers

    private static HistoryEvent closeEvent(Run run) {
        List<HistoryEvent> events = run.events();
        if (events.isEmpty()) {
            return null;
        }
        HistoryEvent last = events.get(events.size() - 1);
        return isClose(last.getEventType()) ? last : null;
    }

    private static boolean isClose(EventType type) {
        return switch (type) {
            case EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
                 EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED, EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
                 EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT, EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW -> true;
            default -> false;
        };
    }

    private static String statusName(HistoryEvent close) {
        return switch (close.getEventType()) {
            case EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED -> "COMPLETED";
            case EVENT_TYPE_WORKFLOW_EXECUTION_FAILED -> "FAILED";
            case EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED -> "CANCELED";
            case EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED -> "TERMINATED";
            case EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT -> "TIMED_OUT";
            default -> "CONTINUED_AS_NEW";
        };
    }

    private static String text(Payloads payloads) {
        if (payloads.getPayloadsCount() == 0) {
            return null;
        }
        try {
            return JSON.readTree(payloads.getPayloads(0).getData().toString(StandardCharsets.UTF_8)).asText();
        } catch (IOException e) {
            return null;
        }
    }

    private static String failureType(Failure failure) {
        for (Failure f = failure; f != null; f = f.hasCause() ? f.getCause() : null) {
            if (f.hasApplicationFailureInfo()) {
                return f.getApplicationFailureInfo().getType();
            }
            if (!f.hasActivityFailureInfo()) {
                break;
            }
        }
        return "unknown";
    }
}
