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

import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.ballerina.lib.workflow.engine.store.Database;
import io.ballerina.lib.workflow.engine.store.Tx;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.api.enums.v1.ResetReapplyExcludeType;
import io.temporal.api.enums.v1.ResetReapplyType;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.enums.v1.WorkflowTaskFailedCause;
import io.temporal.api.failure.v1.Failure;
import io.temporal.api.history.v1.ActivityTaskScheduledEventAttributes;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.WorkflowTaskFailedEventAttributes;
import io.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

// ResetWorkflowExecution: a new run whose history is the base run's up to a workflow task, then a failed task with
// cause RESET_WORKFLOW, then the signals received after that point. The engine rebuilds the run's pending work
// (activities, timers, children, external signals) by folding the copied events.
final class Reset {
    private final Database db;
    private final ExecutionStore store;
    private final Ops ops;

    Reset(Database db, Ops ops) {
        this.db = db;
        this.store = ops.store;
        this.ops = ops;
    }

    String reset(String namespaceId, String baseRunId, ResetWorkflowExecutionRequest req) {
        return db.inTx(tx -> resetInTx(tx, namespaceId, baseRunId, req));
    }

    private String resetInTx(Tx tx, String namespaceId, String baseRunId, ResetWorkflowExecutionRequest req)
            throws SQLException {
        ExecutionStore.Loaded base = store.load(tx, namespaceId, baseRunId, true);
        if (base == null) {
            throw Errors.notFound("workflow execution " + baseRunId + " is not found");
        }
        List<HistoryEvent> history = store.readHistory(tx.connection(), namespaceId, baseRunId, 1, 0);
        long startedId = resetPoint(history, req.getWorkflowTaskFinishEventId());
        HistoryEvent started = history.get((int) startedId - 1);
        long scheduledId = started.getWorkflowTaskStartedEventAttributes().getScheduledEventId();

        // The workflow's running run (the base or a later one) ends; the reset run takes the workflow id.
        ExecutionStore.CurrentExecution current = store.current(tx, namespaceId, base.state().workflowId, true);
        if (current != null && current.status() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE) {
            ExecutionStore.Loaded running = current.runId().equals(baseRunId) ? base
                    : store.load(tx, namespaceId, current.runId(), true);
            if (running != null && running.state().isRunning()) {
                Mutation end = new Mutation(tx, running.state());
                ops.terminate(end, "reset: " + req.getReason(), null, "");
                ops.commit(end, running.dbVersion());
            }
        }

        String newRunId = UUID.randomUUID().toString();
        List<HistoryEvent> copied = history.subList(0, (int) startedId);
        MutableState ms = rebuild(base.state(), copied);
        ms.runId = newRunId;
        ms.nextEventId = startedId + 1;
        Mutation m = new Mutation(tx, ms);
        ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED)
                .setWorkflowTaskFailedEventAttributes(WorkflowTaskFailedEventAttributes.newBuilder()
                        .setScheduledEventId(scheduledId)
                        .setStartedEventId(startedId)
                        .setCause(WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW)
                        .setFailure(Failure.newBuilder().setMessage(req.getReason()))
                        .setBaseRunId(baseRunId)
                        .setNewRunId(newRunId)));
        if (reapplySignals(req)) {
            for (HistoryEvent e : history.subList((int) startedId, history.size())) {
                if (e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED) {
                    ops.add(m, e.toBuilder().clearEventId());
                }
            }
        }
        redispatch(m);
        ops.scheduleWorkflowTask(m, 1, 0);
        if (ms.runTimeoutMs > 0) {
            ops.timer(m, ExecutionStore.TIMER_WORKFLOW_RUN_TIMEOUT, 0, null, 0,
                    Math.max(0, ms.startMs + ms.runTimeoutMs - m.nowMs));
        }

        store.insert(tx, ms);
        store.appendHistory(tx, namespaceId, newRunId, copied);
        store.appendHistory(tx, namespaceId, newRunId, m.events);
        SearchAttributeIndex.reindex(tx, ms);
        if (current == null) {
            store.insertCurrent(tx, ms, req.getRequestId());
        } else {
            store.replaceCurrent(tx, ms, req.getRequestId());
        }
        ops.afterCommit(m);
        return newRunId;
    }

    // The started event of the chosen workflow task; the finish event may be its completion, failure or timeout.
    private static long resetPoint(List<HistoryEvent> history, long finishEventId) {
        if (finishEventId <= 0 || finishEventId > history.size()) {
            throw Errors.invalidArgument("workflow task finish event " + finishEventId + " is not in the history");
        }
        HistoryEvent finish = history.get((int) finishEventId - 1);
        long startedId = switch (finish.getEventType()) {
            case EVENT_TYPE_WORKFLOW_TASK_COMPLETED -> finish.getWorkflowTaskCompletedEventAttributes()
                    .getStartedEventId();
            case EVENT_TYPE_WORKFLOW_TASK_FAILED -> finish.getWorkflowTaskFailedEventAttributes().getStartedEventId();
            case EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT -> finish.getWorkflowTaskTimedOutEventAttributes()
                    .getStartedEventId();
            case EVENT_TYPE_WORKFLOW_TASK_STARTED -> finish.getEventId();
            default -> throw Errors.invalidArgument("event " + finishEventId + " is " + finish.getEventType()
                    + ", not the end of a workflow task");
        };
        if (startedId <= 0 || history.get((int) startedId - 1).getEventType()
                != EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED) {
            throw Errors.invalidArgument("workflow task of event " + finishEventId + " never started");
        }
        return startedId;
    }

    // reset_reapply_type is deprecated in favour of exclude types, but older clients still send NONE.
    @SuppressWarnings("deprecation")
    private static boolean reapplySignals(ResetWorkflowExecutionRequest req) {
        if (req.getResetReapplyType() == ResetReapplyType.RESET_REAPPLY_TYPE_NONE) {
            return false;
        }
        return !req.getResetReapplyExcludeTypesList()
                .contains(ResetReapplyExcludeType.RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL);
    }

    // Folds the copied events into fresh state; identity fields (ids, type, queue, timeouts, parent) come from base.
    static MutableState rebuild(MutableState base, List<HistoryEvent> events) {
        MutableState ms = ExecutionStore.fromJson(ExecutionStore.toJson(base));
        ms.status = WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE;
        ms.closeMs = 0;
        ms.workflowTask = null;
        ms.stickyQueue = null;
        ms.cancelRequested = false;
        ms.previousStartedEventId = 0;
        ms.activities.clear();
        ms.timers.clear();
        ms.children.clear();
        ms.externalSignals.clear();
        ms.externalCancels.clear();
        ms.updates.clear();
        ms.bufferedEvents.clear();
        ms.searchAttributes.clear();
        ms.memo.clear();
        for (HistoryEvent e : events) {
            apply(ms, e);
        }
        return ms;
    }

    private static void apply(MutableState ms, HistoryEvent e) {
        switch (e.getEventType()) {
            case EVENT_TYPE_WORKFLOW_EXECUTION_STARTED -> {
                var a = e.getWorkflowExecutionStartedEventAttributes();
                SearchAttributeIndex.upsert(ms, a.getSearchAttributes().getIndexedFieldsMap());
                a.getMemo().getFieldsMap().forEach((k, v) -> ms.memo.put(k, v.toByteArray()));
            }
            case EVENT_TYPE_WORKFLOW_TASK_COMPLETED -> ms.previousStartedEventId =
                    e.getWorkflowTaskCompletedEventAttributes().getStartedEventId();
            case EVENT_TYPE_ACTIVITY_TASK_SCHEDULED -> {
                MutableState.ActivityInfo ai = activity(e.getEventId(), e.getActivityTaskScheduledEventAttributes());
                ms.activities.put(ai.scheduledEventId, ai);
            }
            case EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED -> {
                MutableState.ActivityInfo ai = ms.activities.get(
                        e.getActivityTaskCancelRequestedEventAttributes().getScheduledEventId());
                if (ai != null) {
                    ai.cancelRequested = true;
                    ai.cancelRequestedEventId = e.getEventId();
                }
            }
            case EVENT_TYPE_ACTIVITY_TASK_COMPLETED -> ms.activities.remove(
                    e.getActivityTaskCompletedEventAttributes().getScheduledEventId());
            case EVENT_TYPE_ACTIVITY_TASK_FAILED -> ms.activities.remove(
                    e.getActivityTaskFailedEventAttributes().getScheduledEventId());
            case EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT -> ms.activities.remove(
                    e.getActivityTaskTimedOutEventAttributes().getScheduledEventId());
            case EVENT_TYPE_ACTIVITY_TASK_CANCELED -> ms.activities.remove(
                    e.getActivityTaskCanceledEventAttributes().getScheduledEventId());
            case EVENT_TYPE_TIMER_STARTED -> {
                var a = e.getTimerStartedEventAttributes();
                MutableState.TimerInfo ti = new MutableState.TimerInfo();
                ti.timerId = a.getTimerId();
                ti.startedEventId = e.getEventId();
                ti.fireMs = Timestamps.toMillis(e.getEventTime()) + Durations.toMillis(a.getStartToFireTimeout());
                ms.timers.put(ti.timerId, ti);
            }
            case EVENT_TYPE_TIMER_FIRED -> ms.timers.remove(e.getTimerFiredEventAttributes().getTimerId());
            case EVENT_TYPE_TIMER_CANCELED -> ms.timers.remove(e.getTimerCanceledEventAttributes().getTimerId());
            case EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED -> {
                var a = e.getStartChildWorkflowExecutionInitiatedEventAttributes();
                MutableState.ChildInfo ci = new MutableState.ChildInfo();
                ci.initiatedEventId = e.getEventId();
                ci.namespaceId = a.getNamespaceId().isEmpty() ? ms.namespaceId : a.getNamespaceId();
                ci.namespaceName = a.getNamespace().isEmpty() ? ms.namespaceName : a.getNamespace();
                ci.workflowId = a.getWorkflowId();
                ci.workflowType = a.getWorkflowType().getName();
                ci.parentClosePolicy = a.getParentClosePolicy() == ParentClosePolicy.PARENT_CLOSE_POLICY_UNSPECIFIED
                        ? ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE_VALUE : a.getParentClosePolicyValue();
                ci.attributes = a.toByteArray();
                ms.children.put(ci.initiatedEventId, ci);
            }
            case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED -> {
                var a = e.getChildWorkflowExecutionStartedEventAttributes();
                MutableState.ChildInfo ci = ms.children.get(a.getInitiatedEventId());
                if (ci != null) {
                    ci.runId = a.getWorkflowExecution().getRunId();
                    ci.startedEventId = e.getEventId();
                }
            }
            case EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED -> ms.children.remove(
                    e.getStartChildWorkflowExecutionFailedEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED -> ms.children.remove(
                    e.getChildWorkflowExecutionCompletedEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED -> ms.children.remove(
                    e.getChildWorkflowExecutionFailedEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED -> ms.children.remove(
                    e.getChildWorkflowExecutionCanceledEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT -> ms.children.remove(
                    e.getChildWorkflowExecutionTimedOutEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED -> ms.children.remove(
                    e.getChildWorkflowExecutionTerminatedEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED -> {
                var a = e.getSignalExternalWorkflowExecutionInitiatedEventAttributes();
                ms.externalSignals.put(e.getEventId(), external(ms, e.getEventId(), a.getNamespaceId(),
                        a.getNamespace(), a.toByteArray()));
            }
            case EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED -> ms.externalSignals.remove(
                    e.getExternalWorkflowExecutionSignaledEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED -> ms.externalSignals.remove(
                    e.getSignalExternalWorkflowExecutionFailedEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED -> {
                var a = e.getRequestCancelExternalWorkflowExecutionInitiatedEventAttributes();
                ms.externalCancels.put(e.getEventId(), external(ms, e.getEventId(), a.getNamespaceId(),
                        a.getNamespace(), a.toByteArray()));
            }
            case EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED -> ms.externalCancels.remove(
                    e.getExternalWorkflowExecutionCancelRequestedEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED -> ms.externalCancels.remove(
                    e.getRequestCancelExternalWorkflowExecutionFailedEventAttributes().getInitiatedEventId());
            case EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED -> ms.cancelRequested = true;
            case EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES -> SearchAttributeIndex.upsert(ms,
                    e.getUpsertWorkflowSearchAttributesEventAttributes().getSearchAttributes().getIndexedFieldsMap());
            case EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED -> e.getWorkflowPropertiesModifiedEventAttributes()
                    .getUpsertedMemo().getFieldsMap().forEach((k, v) -> ms.memo.put(k, v.toByteArray()));
            case EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED -> {
                var a = e.getWorkflowExecutionUpdateAcceptedEventAttributes();
                MutableState.UpdateInfo u = new MutableState.UpdateInfo();
                u.updateId = a.getProtocolInstanceId();
                u.request = a.getAcceptedRequest().toByteArray();
                u.state = MutableState.UpdateInfo.ACCEPTED;
                u.acceptedEventId = e.getEventId();
                ms.updates.put(u.updateId, u);
            }
            case EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED -> {
                var a = e.getWorkflowExecutionUpdateCompletedEventAttributes();
                MutableState.UpdateInfo u = ms.updates.get(a.getMeta().getUpdateId());
                if (u != null) {
                    u.state = MutableState.UpdateInfo.COMPLETED;
                    u.outcome = a.getOutcome().toByteArray();
                }
            }
            default -> {
            }
        }
    }

    // Pending work restarts in the new run: activities from attempt 1, timers with their remaining time, and
    // children, signals and cancels that had not been carried out.
    private void redispatch(Mutation m) throws SQLException {
        MutableState ms = m.ms;
        for (MutableState.ActivityInfo ai : ms.activities.values()) {
            ai.firstScheduledMs = m.nowMs;
            ai.scheduledMs = m.nowMs;
            Commands.dispatchActivity(ops, m, ai);
            if (ai.scheduleToCloseMs > 0) {
                ops.timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId,
                        io.temporal.api.enums.v1.TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE.name(), 0,
                        ai.scheduleToCloseMs);
            }
        }
        for (MutableState.TimerInfo ti : ms.timers.values()) {
            ops.timer(m, ExecutionStore.TIMER_USER, ti.startedEventId, ti.timerId, 0, Math.max(0, ti.fireMs - m.nowMs));
        }
        for (MutableState.ChildInfo ci : ms.children.values()) {
            if (ci.runId == null) {
                ops.timer(m, ExecutionStore.TIMER_START_CHILD, ci.initiatedEventId, null, 0, 0);
            }
        }
        for (Long id : ms.externalSignals.keySet()) {
            ops.timer(m, ExecutionStore.TIMER_SIGNAL_EXTERNAL, id, null, 0, 0);
        }
        for (Long id : ms.externalCancels.keySet()) {
            ops.timer(m, ExecutionStore.TIMER_CANCEL_EXTERNAL, id, null, 0, 0);
        }
        m.searchAttributesChanged = true;
    }

    private static MutableState.ActivityInfo activity(long scheduledEventId, ActivityTaskScheduledEventAttributes a) {
        MutableState.ActivityInfo ai = new MutableState.ActivityInfo();
        ai.scheduledEventId = scheduledEventId;
        ai.activityId = a.getActivityId();
        ai.activityType = a.getActivityType().getName();
        ai.taskQueue = a.getTaskQueue().getName();
        ai.scheduleToCloseMs = Ops.millis(a.getScheduleToCloseTimeout());
        ai.scheduleToStartMs = Ops.millis(a.getScheduleToStartTimeout());
        ai.startToCloseMs = Ops.millis(a.getStartToCloseTimeout());
        ai.heartbeatTimeoutMs = Ops.millis(a.getHeartbeatTimeout());
        var rp = a.getRetryPolicy();
        ai.initialIntervalMs = Ops.millis(rp.getInitialInterval());
        ai.backoffCoefficient = rp.getBackoffCoefficient();
        ai.maximumIntervalMs = Ops.millis(rp.getMaximumInterval());
        ai.maximumAttempts = rp.getMaximumAttempts();
        ai.nonRetryableErrorTypes.addAll(rp.getNonRetryableErrorTypesList());
        ai.scheduledAttributes = a.toByteArray();
        return ai;
    }

    private static MutableState.ExternalInfo external(MutableState ms, long initiatedEventId, String namespaceId,
                                                      String namespaceName, byte[] attrs) {
        MutableState.ExternalInfo ei = new MutableState.ExternalInfo();
        ei.initiatedEventId = initiatedEventId;
        ei.namespaceId = namespaceId.isEmpty() ? ms.namespaceId : namespaceId;
        ei.namespaceName = namespaceName.isEmpty() ? ms.namespaceName : namespaceName;
        ei.attributes = attrs;
        return ei;
    }
}
