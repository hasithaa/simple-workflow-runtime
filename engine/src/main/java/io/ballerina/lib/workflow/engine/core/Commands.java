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
import io.temporal.api.command.v1.Command;
import io.temporal.api.command.v1.ContinueAsNewWorkflowExecutionCommandAttributes;
import io.temporal.api.command.v1.ScheduleActivityTaskCommandAttributes;
import io.temporal.api.command.v1.StartChildWorkflowExecutionCommandAttributes;
import io.temporal.api.common.v1.Memo;
import io.temporal.api.common.v1.RetryPolicy;
import io.temporal.api.common.v1.SearchAttributes;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.common.v1.WorkflowType;
import io.temporal.api.enums.v1.CommandType;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.api.enums.v1.RetryState;
import io.temporal.api.enums.v1.TimeoutType;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.history.v1.ActivityTaskCancelRequestedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskCanceledEventAttributes;
import io.temporal.api.history.v1.ActivityTaskScheduledEventAttributes;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.MarkerRecordedEventAttributes;
import io.temporal.api.history.v1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes;
import io.temporal.api.history.v1.SignalExternalWorkflowExecutionInitiatedEventAttributes;
import io.temporal.api.history.v1.StartChildWorkflowExecutionInitiatedEventAttributes;
import io.temporal.api.history.v1.TimerCanceledEventAttributes;
import io.temporal.api.history.v1.TimerStartedEventAttributes;
import io.temporal.api.history.v1.UpsertWorkflowSearchAttributesEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionCanceledEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionCompletedEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionContinuedAsNewEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionFailedEventAttributes;
import io.temporal.api.history.v1.WorkflowPropertiesModifiedEventAttributes;
import io.temporal.api.protocol.v1.Message;

import java.sql.SQLException;
import java.util.Map;
import java.util.UUID;

// Applies the commands of a completed workflow task.
// control is deprecated in the API but older SDKs still send it, so it is passed through.
@SuppressWarnings("deprecation")
final class Commands {
    private final Ops ops;
    private final Namespaces namespaces;
    private final Updates updates;

    Commands(Ops ops, Namespaces namespaces, Updates updates) {
        this.ops = ops;
        this.namespaces = namespaces;
        this.updates = updates;
    }

    static boolean isClose(Command command) {
        return switch (command.getCommandType()) {
            case COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
                 COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION, COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION -> true;
            default -> false;
        };
    }

    // Returns true when the command added events the workflow must see in a new workflow task.
    boolean apply(Mutation m, Command command, long completedEventId, String identity, Map<String, Message> messages)
            throws SQLException {
        MutableState ms = m.ms;
        CommandType type = command.getCommandType();
        switch (type) {
            case COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK -> {
                scheduleActivity(m, command.getScheduleActivityTaskCommandAttributes(), completedEventId);
                return false;
            }
            case COMMAND_TYPE_START_TIMER -> {
                var attrs = command.getStartTimerCommandAttributes();
                if (ms.timers.containsKey(attrs.getTimerId())) {
                    throw Errors.invalidArgument("timer " + attrs.getTimerId() + " is already started");
                }
                HistoryEvent started = ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_TIMER_STARTED)
                        .setTimerStartedEventAttributes(TimerStartedEventAttributes.newBuilder()
                                .setTimerId(attrs.getTimerId())
                                .setStartToFireTimeout(attrs.getStartToFireTimeout())
                                .setWorkflowTaskCompletedEventId(completedEventId)));
                MutableState.TimerInfo ti = new MutableState.TimerInfo();
                ti.timerId = attrs.getTimerId();
                ti.startedEventId = started.getEventId();
                long delay = Ops.millis(attrs.getStartToFireTimeout());
                ti.fireMs = m.nowMs + delay;
                ms.timers.put(ti.timerId, ti);
                ops.timer(m, ExecutionStore.TIMER_USER, ti.startedEventId, ti.timerId, 0, delay);
                return false;
            }
            case COMMAND_TYPE_CANCEL_TIMER -> {
                var attrs = command.getCancelTimerCommandAttributes();
                MutableState.TimerInfo ti = ms.timers.remove(attrs.getTimerId());
                if (ti == null) {
                    throw Errors.invalidArgument("timer " + attrs.getTimerId() + " is not pending");
                }
                ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_TIMER_CANCELED)
                        .setTimerCanceledEventAttributes(TimerCanceledEventAttributes.newBuilder()
                                .setTimerId(ti.timerId)
                                .setStartedEventId(ti.startedEventId)
                                .setWorkflowTaskCompletedEventId(completedEventId)
                                .setIdentity(identity)));
                return false;
            }
            case COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK -> {
                return requestCancelActivity(m, command.getRequestCancelActivityTaskCommandAttributes()
                        .getScheduledEventId(), completedEventId, identity);
            }
            case COMMAND_TYPE_RECORD_MARKER -> {
                var attrs = command.getRecordMarkerCommandAttributes();
                MarkerRecordedEventAttributes.Builder marker = MarkerRecordedEventAttributes.newBuilder()
                        .setMarkerName(attrs.getMarkerName())
                        .putAllDetails(attrs.getDetailsMap())
                        .setWorkflowTaskCompletedEventId(completedEventId)
                        .setHeader(attrs.getHeader());
                if (attrs.hasFailure()) {
                    marker.setFailure(attrs.getFailure());
                }
                ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_MARKER_RECORDED)
                        .setMarkerRecordedEventAttributes(marker));
                return false;
            }
            case COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES -> {
                SearchAttributes attrs = command.getUpsertWorkflowSearchAttributesCommandAttributes()
                        .getSearchAttributes();
                ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES)
                        .setUpsertWorkflowSearchAttributesEventAttributes(
                                UpsertWorkflowSearchAttributesEventAttributes.newBuilder()
                                        .setWorkflowTaskCompletedEventId(completedEventId)
                                        .setSearchAttributes(attrs)));
                SearchAttributeIndex.upsert(ms, attrs.getIndexedFieldsMap());
                m.searchAttributesChanged = true;
                return false;
            }
            case COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES -> {
                Memo memo = command.getModifyWorkflowPropertiesCommandAttributes().getUpsertedMemo();
                ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED)
                        .setWorkflowPropertiesModifiedEventAttributes(
                                WorkflowPropertiesModifiedEventAttributes.newBuilder()
                                        .setWorkflowTaskCompletedEventId(completedEventId)
                                        .setUpsertedMemo(memo)));
                memo.getFieldsMap().forEach((k, v) -> ms.memo.put(k, v.toByteArray()));
                return false;
            }
            case COMMAND_TYPE_PROTOCOL_MESSAGE -> {
                Message message = messages.remove(command.getProtocolMessageCommandAttributes().getMessageId());
                if (message != null) {
                    updates.process(m, message, completedEventId);
                }
                return false;
            }
            case COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION -> {
                startChild(m, command.getStartChildWorkflowExecutionCommandAttributes(), completedEventId);
                return false;
            }
            case COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION -> {
                var a = command.getSignalExternalWorkflowExecutionCommandAttributes();
                Namespaces.Namespace ns = namespace(ms, a.getNamespace());
                SignalExternalWorkflowExecutionInitiatedEventAttributes attrs =
                        SignalExternalWorkflowExecutionInitiatedEventAttributes.newBuilder()
                                .setWorkflowTaskCompletedEventId(completedEventId)
                                .setNamespace(ns.name()).setNamespaceId(ns.id())
                                .setWorkflowExecution(a.getExecution())
                                .setSignalName(a.getSignalName())
                                .setInput(a.getInput())
                                .setControl(a.getControl())
                                .setChildWorkflowOnly(a.getChildWorkflowOnly())
                                .setHeader(a.getHeader())
                                .build();
                HistoryEvent initiated = ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED)
                        .setSignalExternalWorkflowExecutionInitiatedEventAttributes(attrs));
                ms.externalSignals.put(initiated.getEventId(), external(initiated.getEventId(), ns, attrs.toByteArray()));
                ops.timer(m, ExecutionStore.TIMER_SIGNAL_EXTERNAL, initiated.getEventId(), null, 0, 0);
                return false;
            }
            case COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION -> {
                var a = command.getRequestCancelExternalWorkflowExecutionCommandAttributes();
                Namespaces.Namespace ns = namespace(ms, a.getNamespace());
                RequestCancelExternalWorkflowExecutionInitiatedEventAttributes attrs =
                        RequestCancelExternalWorkflowExecutionInitiatedEventAttributes.newBuilder()
                                .setWorkflowTaskCompletedEventId(completedEventId)
                                .setNamespace(ns.name()).setNamespaceId(ns.id())
                                .setWorkflowExecution(WorkflowExecution.newBuilder()
                                        .setWorkflowId(a.getWorkflowId()).setRunId(a.getRunId()))
                                .setControl(a.getControl())
                                .setChildWorkflowOnly(a.getChildWorkflowOnly())
                                .setReason(a.getReason())
                                .build();
                HistoryEvent initiated = ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED)
                        .setRequestCancelExternalWorkflowExecutionInitiatedEventAttributes(attrs));
                ms.externalCancels.put(initiated.getEventId(), external(initiated.getEventId(), ns, attrs.toByteArray()));
                ops.timer(m, ExecutionStore.TIMER_CANCEL_EXTERNAL, initiated.getEventId(), null, 0, 0);
                return false;
            }
            case COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION -> {
                ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
                        .setWorkflowExecutionCompletedEventAttributes(
                                WorkflowExecutionCompletedEventAttributes.newBuilder()
                                        .setResult(command.getCompleteWorkflowExecutionCommandAttributes()
                                                .getResult())
                                        .setWorkflowTaskCompletedEventId(completedEventId)));
                ops.close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
                return false;
            }
            case COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION -> {
                var failure = command.getFailWorkflowExecutionCommandAttributes().getFailure();
                Ops.WorkflowRetry retry = Ops.workflowRetry(ms, failure, m.nowMs);
                // As Temporal's server does: the failed event names the next attempt's run, which replays (a
                // continued-as-new event, as the test server writes, does not match the workflow's fail command).
                String newRunId = retry.retries() ? UUID.randomUUID().toString() : null;
                var failed = WorkflowExecutionFailedEventAttributes.newBuilder()
                        .setFailure(failure)
                        .setRetryState(retry.state())
                        .setWorkflowTaskCompletedEventId(completedEventId);
                if (newRunId != null) {
                    failed.setNewExecutionRunId(newRunId);
                }
                ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED)
                        .setWorkflowExecutionFailedEventAttributes(failed));
                ops.close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED, newRunId != null);
                if (newRunId != null) {
                    ops.startRetry(m, newRunId, retry, failure);
                }
                return false;
            }
            case COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION -> {
                ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED)
                        .setWorkflowExecutionCanceledEventAttributes(
                                WorkflowExecutionCanceledEventAttributes.newBuilder()
                                        .setDetails(command.getCancelWorkflowExecutionCommandAttributes()
                                                .getDetails())
                                        .setWorkflowTaskCompletedEventId(completedEventId)));
                ops.close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED);
                return false;
            }
            case COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION -> {
                continueAsNew(m, command.getContinueAsNewWorkflowExecutionCommandAttributes(), completedEventId);
                return false;
            }
            default -> throw Errors.unimplemented("command " + type + " is not supported yet");
        }
    }

    // ---------------------------------------------------------------- activities

    private boolean requestCancelActivity(Mutation m, long scheduledId, long completedEventId, String identity)
            throws SQLException {
        MutableState.ActivityInfo ai = m.ms.activities.get(scheduledId);
        if (ai == null) {
            throw Errors.invalidArgument("activity " + scheduledId + " is not pending");
        }
        HistoryEvent requested = ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED)
                .setActivityTaskCancelRequestedEventAttributes(ActivityTaskCancelRequestedEventAttributes.newBuilder()
                        .setScheduledEventId(scheduledId)
                        .setWorkflowTaskCompletedEventId(completedEventId)));
        ai.cancelRequested = true;
        ai.cancelRequestedEventId = requested.getEventId();
        if (ai.startedMs != 0) {
            return false;
        }
        // Not started yet: cancelled at once, and the workflow must see that.
        m.ms.activities.remove(scheduledId);
        ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED)
                .setActivityTaskCanceledEventAttributes(ActivityTaskCanceledEventAttributes.newBuilder()
                        .setScheduledEventId(scheduledId)
                        .setLatestCancelRequestedEventId(requested.getEventId())
                        .setIdentity(identity)));
        return true;
    }

    private void scheduleActivity(Mutation m, ScheduleActivityTaskCommandAttributes a, long completedEventId)
            throws SQLException {
        MutableState ms = m.ms;
        if (a.getActivityId().isEmpty() || a.getActivityType().getName().isEmpty()) {
            throw Errors.invalidArgument("activity id and type are required");
        }
        for (MutableState.ActivityInfo pending : ms.activities.values()) {
            if (pending.activityId.equals(a.getActivityId())) {
                throw Errors.invalidArgument("activity id " + a.getActivityId() + " is already pending");
            }
        }
        long scheduleToClose = Ops.millis(a.getScheduleToCloseTimeout());
        long startToClose = Ops.millis(a.getStartToCloseTimeout());
        long scheduleToStart = Ops.millis(a.getScheduleToStartTimeout());
        long heartbeat = Ops.millis(a.getHeartbeatTimeout());
        if (scheduleToClose <= 0 && startToClose <= 0) {
            throw Errors.invalidArgument("activity needs a schedule-to-close or start-to-close timeout");
        }
        if (scheduleToClose <= 0) {
            scheduleToClose = ms.runTimeoutMs;
        }
        if (startToClose <= 0 || (scheduleToClose > 0 && startToClose > scheduleToClose)) {
            startToClose = scheduleToClose;
        }
        if (scheduleToStart <= 0 || (scheduleToClose > 0 && scheduleToStart > scheduleToClose)) {
            scheduleToStart = scheduleToClose;
        }
        if (heartbeat > startToClose) {
            heartbeat = startToClose;
        }
        RetryPolicy rp = a.getRetryPolicy();
        long initial = rp.hasInitialInterval() && Ops.millis(rp.getInitialInterval()) > 0
                ? Ops.millis(rp.getInitialInterval()) : 1000;
        double coefficient = rp.getBackoffCoefficient() >= 1 ? rp.getBackoffCoefficient() : 2.0;
        long maxInterval = rp.hasMaximumInterval() && Ops.millis(rp.getMaximumInterval()) > 0
                ? Ops.millis(rp.getMaximumInterval()) : 100 * initial;
        RetryPolicy resolved = RetryPolicy.newBuilder()
                .setInitialInterval(Durations.fromMillis(initial))
                .setBackoffCoefficient(coefficient)
                .setMaximumInterval(Durations.fromMillis(maxInterval))
                .setMaximumAttempts(rp.getMaximumAttempts())
                .addAllNonRetryableErrorTypes(rp.getNonRetryableErrorTypesList())
                .build();
        String queue = a.getTaskQueue().getName().isEmpty() ? ms.taskQueue : a.getTaskQueue().getName();
        ActivityTaskScheduledEventAttributes attrs = ActivityTaskScheduledEventAttributes.newBuilder()
                .setActivityId(a.getActivityId())
                .setActivityType(a.getActivityType())
                .setTaskQueue(Ops.normalQueue(queue))
                .setHeader(a.getHeader())
                .setInput(a.getInput())
                .setScheduleToCloseTimeout(Durations.fromMillis(scheduleToClose))
                .setScheduleToStartTimeout(Durations.fromMillis(scheduleToStart))
                .setStartToCloseTimeout(Durations.fromMillis(startToClose))
                .setHeartbeatTimeout(Durations.fromMillis(heartbeat))
                .setWorkflowTaskCompletedEventId(completedEventId)
                .setRetryPolicy(resolved)
                .setPriority(a.getPriority())
                .build();
        HistoryEvent scheduled = ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED)
                .setActivityTaskScheduledEventAttributes(attrs));

        MutableState.ActivityInfo ai = new MutableState.ActivityInfo();
        ai.scheduledEventId = scheduled.getEventId();
        ai.activityId = a.getActivityId();
        ai.activityType = a.getActivityType().getName();
        ai.taskQueue = queue;
        ai.firstScheduledMs = m.nowMs;
        ai.scheduledMs = m.nowMs;
        ai.scheduleToCloseMs = scheduleToClose;
        ai.scheduleToStartMs = scheduleToStart;
        ai.startToCloseMs = startToClose;
        ai.heartbeatTimeoutMs = heartbeat;
        ai.initialIntervalMs = initial;
        ai.backoffCoefficient = coefficient;
        ai.maximumIntervalMs = maxInterval;
        ai.maximumAttempts = rp.getMaximumAttempts();
        ai.nonRetryableErrorTypes.addAll(rp.getNonRetryableErrorTypesList());
        ai.scheduledAttributes = attrs.toByteArray();
        ms.activities.put(ai.scheduledEventId, ai);
        dispatchActivity(ops, m, ai);
        if (scheduleToClose > 0) {
            ops.timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId,
                    TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE.name(), 0, scheduleToClose);
        }
    }

    static void dispatchActivity(Ops ops, Mutation m, MutableState.ActivityInfo ai) throws SQLException {
        ops.task(m, ai.taskQueue, ExecutionStore.TASK_ACTIVITY, ai.scheduledEventId, ai.attempt, 0);
        if (ai.scheduleToStartMs > 0 && ai.scheduleToStartMs != ai.scheduleToCloseMs) {
            ops.timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId,
                    TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START.name(), ai.attempt, ai.scheduleToStartMs);
        }
    }

    // ---------------------------------------------------------------- children and continue-as-new

    private void startChild(Mutation m, StartChildWorkflowExecutionCommandAttributes a, long completedEventId)
            throws SQLException {
        MutableState ms = m.ms;
        if (a.getWorkflowId().isEmpty() || a.getWorkflowType().getName().isEmpty()) {
            throw Errors.invalidArgument("child workflow id and type are required");
        }
        if (!a.getCronSchedule().isEmpty()) {
            throw Errors.unimplemented("cron schedules are not supported");
        }
        Namespaces.Namespace ns = namespace(ms, a.getNamespace());
        ParentClosePolicy policy = a.getParentClosePolicy() == ParentClosePolicy.PARENT_CLOSE_POLICY_UNSPECIFIED
                ? ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE : a.getParentClosePolicy();
        StartChildWorkflowExecutionInitiatedEventAttributes.Builder attrs =
                StartChildWorkflowExecutionInitiatedEventAttributes.newBuilder()
                        .setNamespace(ns.name()).setNamespaceId(ns.id())
                        .setWorkflowId(a.getWorkflowId())
                        .setWorkflowType(a.getWorkflowType())
                        .setTaskQueue(Ops.normalQueue(a.getTaskQueue().getName().isEmpty()
                                ? ms.taskQueue : a.getTaskQueue().getName()))
                        .setInput(a.getInput())
                        .setWorkflowExecutionTimeout(a.getWorkflowExecutionTimeout())
                        .setWorkflowRunTimeout(a.getWorkflowRunTimeout())
                        .setWorkflowTaskTimeout(a.getWorkflowTaskTimeout())
                        .setParentClosePolicy(policy)
                        .setControl(a.getControl())
                        .setWorkflowTaskCompletedEventId(completedEventId)
                        .setWorkflowIdReusePolicy(a.getWorkflowIdReusePolicy())
                        .setHeader(a.getHeader())
                        .setMemo(a.getMemo())
                        .setSearchAttributes(a.getSearchAttributes())
                        .setPriority(a.getPriority());
        if (a.hasRetryPolicy()) {
            attrs.setRetryPolicy(a.getRetryPolicy());
        }
        HistoryEvent initiated = ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED)
                .setStartChildWorkflowExecutionInitiatedEventAttributes(attrs));
        MutableState.ChildInfo ci = new MutableState.ChildInfo();
        ci.initiatedEventId = initiated.getEventId();
        ci.namespaceId = ns.id();
        ci.namespaceName = ns.name();
        ci.workflowId = a.getWorkflowId();
        ci.workflowType = a.getWorkflowType().getName();
        ci.parentClosePolicy = policy.getNumber();
        ci.attributes = attrs.build().toByteArray();
        ms.children.put(ci.initiatedEventId, ci);
        ops.timer(m, ExecutionStore.TIMER_START_CHILD, ci.initiatedEventId, null, 0, 0);
    }

    private void continueAsNew(Mutation m, ContinueAsNewWorkflowExecutionCommandAttributes a, long completedEventId)
            throws SQLException {
        MutableState ms = m.ms;
        String newRunId = UUID.randomUUID().toString();
        WorkflowType type = a.getWorkflowType().getName().isEmpty()
                ? WorkflowType.newBuilder().setName(ms.workflowType).build() : a.getWorkflowType();
        String queue = a.getTaskQueue().getName().isEmpty() ? ms.taskQueue : a.getTaskQueue().getName();
        WorkflowExecutionContinuedAsNewEventAttributes.Builder attrs =
                WorkflowExecutionContinuedAsNewEventAttributes.newBuilder()
                        .setNewExecutionRunId(newRunId)
                        .setWorkflowType(type)
                        .setTaskQueue(Ops.normalQueue(queue))
                        .setInput(a.getInput())
                        .setWorkflowRunTimeout(a.hasWorkflowRunTimeout() ? a.getWorkflowRunTimeout()
                                : Durations.fromMillis(ms.runTimeoutMs))
                        .setWorkflowTaskTimeout(a.hasWorkflowTaskTimeout() ? a.getWorkflowTaskTimeout()
                                : Durations.fromMillis(ms.workflowTaskTimeoutMs))
                        .setWorkflowTaskCompletedEventId(completedEventId)
                        .setBackoffStartInterval(a.getBackoffStartInterval())
                        .setInitiator(a.getInitiator())
                        .setHeader(a.getHeader())
                        .setMemo(a.getMemo())
                        .setSearchAttributes(a.getSearchAttributes());
        if (a.hasFailure()) {
            attrs.setFailure(a.getFailure());
        }
        if (a.hasLastCompletionResult()) {
            attrs.setLastCompletionResult(a.getLastCompletionResult());
        }
        ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW)
                .setWorkflowExecutionContinuedAsNewEventAttributes(attrs));

        Ops.NewRun r = new Ops.NewRun();
        r.namespaceId = ms.namespaceId;
        r.namespaceName = ms.namespaceName;
        r.workflowId = ms.workflowId;
        r.runId = newRunId;
        r.firstRunId = ms.firstRunId;
        r.continuedFromRunId = ms.runId;
        r.initiator = a.getInitiator();
        r.workflowType = type;
        r.taskQueue = queue;
        r.input = a.getInput();
        r.runTimeout = attrs.getWorkflowRunTimeout();
        r.taskTimeout = attrs.getWorkflowTaskTimeout();
        r.executionExpirationMs = ms.executionExpirationMs;
        r.startDelayMs = Ops.millis(a.getBackoffStartInterval());
        r.header = a.getHeader();
        r.memo = a.hasMemo() ? a.getMemo() : Memo.newBuilder().putAllFields(HistoryEngine.payloadMap(ms.memo)).build();
        r.searchAttributes = a.hasSearchAttributes() ? a.getSearchAttributes()
                : SearchAttributes.newBuilder().putAllIndexedFields(HistoryEngine.payloadMap(ms.searchAttributes))
                        .build();
        if (a.hasRetryPolicy()) {
            r.retryPolicy = a.getRetryPolicy();
        }
        if (a.hasFailure()) {
            r.continuedFailure = a.getFailure();
        }
        if (a.hasLastCompletionResult()) {
            r.lastCompletionResult = a.getLastCompletionResult();
        }
        r.parentNamespaceId = ms.parentNamespaceId;
        r.parentNamespaceName = ms.parentNamespaceName;
        r.parentWorkflowId = ms.parentWorkflowId;
        r.parentRunId = ms.parentRunId;
        r.parentInitiatedEventId = ms.parentInitiatedEventId;
        r.rootWorkflowId = ms.rootWorkflowId;
        r.rootRunId = ms.rootRunId;
        ops.close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW);
        Mutation next = ops.createRun(m.tx, r, null);
        ops.store.replaceCurrent(m.tx, next.ms, null);
    }

    private Namespaces.Namespace namespace(MutableState ms, String name) {
        if (name.isEmpty() || name.equals(ms.namespaceName)) {
            return new Namespaces.Namespace(ms.namespaceId, ms.namespaceName, 0);
        }
        return namespaces.resolve(name);
    }

    private static MutableState.ExternalInfo external(long initiatedEventId, Namespaces.Namespace ns, byte[] attrs) {
        MutableState.ExternalInfo ei = new MutableState.ExternalInfo();
        ei.initiatedEventId = initiatedEventId;
        ei.namespaceId = ns.id();
        ei.namespaceName = ns.name();
        ei.attributes = attrs;
        return ei;
    }
}
