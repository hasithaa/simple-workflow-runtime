/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com).
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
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

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.ballerina.lib.workflow.engine.store.Database;
import io.ballerina.lib.workflow.engine.store.StoreException;
import io.ballerina.lib.workflow.engine.store.Tx;
import io.temporal.api.command.v1.Command;
import io.temporal.api.command.v1.ScheduleActivityTaskCommandAttributes;
import io.temporal.api.common.v1.ActivityType;
import io.temporal.api.common.v1.Memo;
import io.temporal.api.common.v1.Payload;
import io.temporal.api.common.v1.Payloads;
import io.temporal.api.common.v1.RetryPolicy;
import io.temporal.api.common.v1.SearchAttributes;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.common.v1.WorkflowType;
import io.temporal.api.enums.v1.CommandType;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.HistoryEventFilterType;
import io.temporal.api.enums.v1.PendingActivityState;
import io.temporal.api.enums.v1.RetryState;
import io.temporal.api.enums.v1.TaskQueueKind;
import io.temporal.api.enums.v1.TimeoutType;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.enums.v1.WorkflowIdConflictPolicy;
import io.temporal.api.enums.v1.WorkflowIdReusePolicy;
import io.temporal.api.enums.v1.WorkflowTaskFailedCause;
import io.temporal.api.failure.v1.Failure;
import io.temporal.api.failure.v1.TimeoutFailureInfo;
import io.temporal.api.history.v1.ActivityTaskCancelRequestedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskCanceledEventAttributes;
import io.temporal.api.history.v1.ActivityTaskCompletedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskFailedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskScheduledEventAttributes;
import io.temporal.api.history.v1.ActivityTaskStartedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskTimedOutEventAttributes;
import io.temporal.api.history.v1.History;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.MarkerRecordedEventAttributes;
import io.temporal.api.history.v1.TimerCanceledEventAttributes;
import io.temporal.api.history.v1.TimerFiredEventAttributes;
import io.temporal.api.history.v1.TimerStartedEventAttributes;
import io.temporal.api.history.v1.UpsertWorkflowSearchAttributesEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionCanceledEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionCompletedEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionFailedEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionStartedEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionTimedOutEventAttributes;
import io.temporal.api.history.v1.WorkflowPropertiesModifiedEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskCompletedEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskFailedEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskScheduledEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskStartedEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskTimedOutEventAttributes;
import io.temporal.api.taskqueue.v1.TaskQueue;
import io.temporal.api.workflow.v1.PendingActivityInfo;
import io.temporal.api.workflow.v1.WorkflowExecutionConfig;
import io.temporal.api.workflow.v1.WorkflowExecutionInfo;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest;
import io.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse;
import io.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse;
import io.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse;
import io.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest;
import io.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest;
import io.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest;

import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.LongFunction;

// Temporal execution semantics on top of ExecutionStore: one method per state transition, each in one transaction.
public final class HistoryEngine {
    static final long DEFAULT_WORKFLOW_TASK_TIMEOUT_MS = 10_000;
    static final long MAX_WORKFLOW_TASK_TIMEOUT_MS = 120_000;
    // Marks a buffered close event whose started event is the buffered event right before it.
    private static final long STARTED_IS_PREVIOUS = -1;

    private final Database db;
    private final ExecutionStore store;
    private final Notifier notifier;
    private volatile TimerHint timerHint = delayMs -> { };

    HistoryEngine(Database db, ExecutionStore store, Notifier notifier) {
        this.db = db;
        this.store = store;
        this.notifier = notifier;
    }

    void setTimerHint(TimerHint hint) {
        this.timerHint = hint;
    }

    // ---------------------------------------------------------------- start

    public record StartResult(String runId, boolean started) {
    }

    public StartResult start(String namespaceId, StartWorkflowExecutionRequest req) {
        validateStart(req);
        for (int attempt = 1; ; attempt++) {
            try {
                return db.inTx(tx -> startInTx(tx, namespaceId, req));
            } catch (StoreException e) {
                // Two engines inserted the same new workflow id; the retry sees the winner's run.
                if (attempt >= 3 || !db.dialect().isUniqueViolation(e.sqlException())) {
                    throw e;
                }
            }
        }
    }

    private StartResult startInTx(Tx tx, String namespaceId, StartWorkflowExecutionRequest req) throws SQLException {
        ExecutionStore.CurrentExecution current = store.current(tx, namespaceId, req.getWorkflowId(), true);
        if (current != null) {
            if (!req.getRequestId().isEmpty() && req.getRequestId().equals(current.requestId())) {
                return new StartResult(current.runId(), true);
            }
            if (current.status() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE) {
                WorkflowIdConflictPolicy conflict = req.getWorkflowIdConflictPolicy();
                if (conflict == WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING) {
                    return new StartResult(current.runId(), false);
                }
                if (conflict == WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING
                        || req.getWorkflowIdReusePolicy()
                        == WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING) {
                    throw Errors.unimplemented("terminating the running workflow on start is not supported yet");
                }
                throw Errors.alreadyStarted(req.getWorkflowId(), current.requestId(), current.runId());
            }
            WorkflowIdReusePolicy reuse = req.getWorkflowIdReusePolicy();
            boolean closedOk = current.status() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED_VALUE;
            if (reuse == WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
                    || (reuse == WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY
                    && closedOk)) {
                throw Errors.alreadyStarted(req.getWorkflowId(), current.requestId(), current.runId());
            }
        }

        MutableState ms = new MutableState();
        ms.namespaceId = namespaceId;
        ms.workflowId = req.getWorkflowId();
        ms.runId = UUID.randomUUID().toString();
        ms.firstRunId = ms.runId;
        ms.workflowType = req.getWorkflowType().getName();
        ms.taskQueue = req.getTaskQueue().getName();
        ms.startMs = System.currentTimeMillis();
        ms.runTimeoutMs = millis(req.getWorkflowRunTimeout());
        ms.executionTimeoutMs = millis(req.getWorkflowExecutionTimeout());
        if (ms.runTimeoutMs <= 0 || (ms.executionTimeoutMs > 0 && ms.executionTimeoutMs < ms.runTimeoutMs)) {
            ms.runTimeoutMs = ms.executionTimeoutMs;
        }
        long taskTimeout = millis(req.getWorkflowTaskTimeout());
        ms.workflowTaskTimeoutMs = taskTimeout <= 0 ? DEFAULT_WORKFLOW_TASK_TIMEOUT_MS
                : Math.min(taskTimeout, MAX_WORKFLOW_TASK_TIMEOUT_MS);
        req.getSearchAttributes().getIndexedFieldsMap().forEach((k, v) -> ms.searchAttributes.put(k, v.toByteArray()));
        req.getMemo().getFieldsMap().forEach((k, v) -> ms.memo.put(k, v.toByteArray()));

        Mutation m = new Mutation(tx, ms);
        WorkflowExecutionStartedEventAttributes.Builder started = WorkflowExecutionStartedEventAttributes.newBuilder()
                .setWorkflowType(req.getWorkflowType())
                .setTaskQueue(normalQueue(ms.taskQueue))
                .setInput(req.getInput())
                .setWorkflowExecutionTimeout(req.getWorkflowExecutionTimeout())
                .setWorkflowRunTimeout(Durations.fromMillis(ms.runTimeoutMs))
                .setWorkflowTaskTimeout(Durations.fromMillis(ms.workflowTaskTimeoutMs))
                .setOriginalExecutionRunId(ms.runId)
                .setFirstExecutionRunId(ms.runId)
                .setIdentity(req.getIdentity())
                .setAttempt(1)
                .setHeader(req.getHeader())
                .setMemo(req.getMemo())
                .setSearchAttributes(req.getSearchAttributes())
                .setWorkflowId(ms.workflowId);
        if (req.hasRetryPolicy()) {
            started.setRetryPolicy(req.getRetryPolicy());
        }
        if (req.hasWorkflowStartDelay()) {
            started.setFirstWorkflowTaskBackoff(req.getWorkflowStartDelay());
        }
        if (ms.executionTimeoutMs > 0) {
            started.setWorkflowExecutionExpirationTime(Timestamps.fromMillis(ms.startMs + ms.executionTimeoutMs));
        }
        add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
                .setWorkflowExecutionStartedEventAttributes(started));
        scheduleWorkflowTask(m, 1, millis(req.getWorkflowStartDelay()));
        if (ms.runTimeoutMs > 0) {
            timer(m, ExecutionStore.TIMER_WORKFLOW_RUN_TIMEOUT, 0, null, 0, ms.runTimeoutMs);
        }

        store.insert(tx, ms);
        if (current == null) {
            store.insertCurrent(tx, ms, req.getRequestId());
        } else {
            store.replaceCurrent(tx, ms, req.getRequestId());
        }
        store.appendHistory(tx, namespaceId, ms.runId, m.events);
        afterCommit(m);
        return new StartResult(ms.runId, true);
    }

    private static void validateStart(StartWorkflowExecutionRequest req) {
        if (req.getWorkflowId().isEmpty()) {
            throw Errors.invalidArgument("workflow id is required");
        }
        if (req.getWorkflowType().getName().isEmpty()) {
            throw Errors.invalidArgument("workflow type is required");
        }
        if (req.getTaskQueue().getName().isEmpty()) {
            throw Errors.invalidArgument("task queue is required");
        }
        if (!req.getCronSchedule().isEmpty()) {
            throw Errors.unimplemented("cron schedules are not supported");
        }
    }

    // ---------------------------------------------------------------- workflow tasks

    record WorkflowTaskStart(MutableState ms, TaskToken token, long startedEventId, long scheduledMs,
                             long startedMs) {
    }

    // Called by matching inside the claim transaction; null when the task row is stale.
    WorkflowTaskStart recordWorkflowTaskStarted(Tx tx, ExecutionStore.TaskRow task, String identity)
            throws SQLException {
        ExecutionStore.Loaded loaded = store.load(tx, task.namespaceId(), task.runId(), true);
        if (loaded == null || !loaded.state().isRunning()) {
            return null;
        }
        MutableState ms = loaded.state();
        MutableState.WorkflowTaskInfo wt = ms.workflowTask;
        if (wt == null || wt.scheduledEventId != task.scheduledEventId() || wt.attempt != task.attempt()
                || wt.startedEventId != 0) {
            return null;
        }
        Mutation m = new Mutation(tx, ms);
        wt.requestId = UUID.randomUUID().toString();
        HistoryEvent started = add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED)
                .setWorkflowTaskStartedEventAttributes(WorkflowTaskStartedEventAttributes.newBuilder()
                        .setScheduledEventId(wt.scheduledEventId)
                        .setIdentity(identity)
                        .setRequestId(wt.requestId)));
        wt.startedEventId = started.getEventId();
        wt.startedMs = m.nowMs;
        timer(m, ExecutionStore.TIMER_WORKFLOW_TASK_TIMEOUT, wt.scheduledEventId, null, wt.attempt,
                ms.workflowTaskTimeoutMs);
        commit(m, loaded.dbVersion());
        TaskToken token = new TaskToken(ExecutionStore.TASK_WORKFLOW, ms.namespaceId, ms.workflowId, ms.runId,
                wt.scheduledEventId, wt.startedEventId, wt.attempt);
        return new WorkflowTaskStart(ms, token, wt.startedEventId, wt.scheduledMs, wt.startedMs);
    }

    // Reads the history after the start committed; no event can be appended while the task runs.
    PollWorkflowTaskQueueResponse workflowTaskResponse(WorkflowTaskStart start) {
        MutableState ms = start.ms();
        List<HistoryEvent> events = db.read(tx -> store.readHistory(tx.connection(), ms.namespaceId, ms.runId, 1,
                start.startedEventId()));
        return PollWorkflowTaskQueueResponse.newBuilder()
                .setTaskToken(start.token().toByteString())
                .setWorkflowExecution(execution(ms))
                .setWorkflowType(WorkflowType.newBuilder().setName(ms.workflowType))
                .setPreviousStartedEventId(ms.previousStartedEventId)
                .setStartedEventId(start.startedEventId())
                .setAttempt(start.token().attempt())
                .setHistory(History.newBuilder().addAllEvents(events))
                .setWorkflowExecutionTaskQueue(normalQueue(ms.taskQueue))
                .setScheduledTime(Timestamps.fromMillis(start.scheduledMs()))
                .setStartedTime(Timestamps.fromMillis(start.startedMs()))
                .build();
    }

    public void completeWorkflowTask(TaskToken token, RespondWorkflowTaskCompletedRequest req) {
        mutate(token.namespaceId(), token.runId(), m -> {
            MutableState ms = m.ms;
            MutableState.WorkflowTaskInfo wt = requireWorkflowTask(ms, token);
            boolean closes = req.getCommandsList().stream().anyMatch(HistoryEngine::isCloseCommand);
            if (closes && !ms.bufferedEvents.isEmpty()) {
                // New events arrived while the worker decided to close; it must see them first.
                failWorkflowTask(m, wt, WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND,
                        Failure.newBuilder().setMessage("unhandled events arrived before the workflow closed")
                                .build(), req.getIdentity());
                return null;
            }
            HistoryEvent completed = add(m, HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
                    .setWorkflowTaskCompletedEventAttributes(WorkflowTaskCompletedEventAttributes.newBuilder()
                            .setScheduledEventId(wt.scheduledEventId)
                            .setStartedEventId(wt.startedEventId)
                            .setIdentity(req.getIdentity())
                            .setSdkMetadata(req.getSdkMetadata())
                            .setMeteringMetadata(req.getMeteringMetadata())));
            ms.previousStartedEventId = wt.startedEventId;
            ms.workflowTask = null;
            boolean needsTask = false;
            for (Command command : req.getCommandsList()) {
                if (!ms.isRunning()) {
                    break;
                }
                needsTask |= applyCommand(m, command, completed.getEventId(), req.getIdentity());
            }
            if (ms.isRunning()) {
                needsTask |= flushBuffered(m) > 0;
                if (needsTask || req.getForceCreateNewWorkflowTask()) {
                    scheduleWorkflowTask(m, 1, 0);
                }
            }
            return null;
        });
    }

    public void failWorkflowTask(TaskToken token, RespondWorkflowTaskFailedRequest req) {
        mutate(token.namespaceId(), token.runId(), m -> {
            MutableState.WorkflowTaskInfo wt = requireWorkflowTask(m.ms, token);
            failWorkflowTask(m, wt, req.getCause(), req.getFailure(), req.getIdentity());
            return null;
        });
    }

    private void failWorkflowTask(Mutation m, MutableState.WorkflowTaskInfo wt, WorkflowTaskFailedCause cause,
                                  Failure failure, String identity) throws SQLException {
        add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED)
                .setWorkflowTaskFailedEventAttributes(WorkflowTaskFailedEventAttributes.newBuilder()
                        .setScheduledEventId(wt.scheduledEventId)
                        .setStartedEventId(wt.startedEventId)
                        .setCause(cause)
                        .setFailure(failure)
                        .setIdentity(identity)));
        m.ms.workflowTask = null;
        flushBuffered(m);
        scheduleWorkflowTask(m, wt.attempt + 1, workflowTaskRetryDelay(wt.attempt + 1));
    }

    private static long workflowTaskRetryDelay(int attempt) {
        return attempt <= 2 ? 0 : Math.min(60_000L, 1000L << Math.min(attempt - 3, 6));
    }

    private static MutableState.WorkflowTaskInfo requireWorkflowTask(MutableState ms, TaskToken token) {
        MutableState.WorkflowTaskInfo wt = ms.workflowTask;
        if (!ms.isRunning() || wt == null || wt.scheduledEventId != token.scheduledEventId()
                || wt.startedEventId != token.startedEventId() || wt.attempt != token.attempt()) {
            throw Errors.notFound("workflow task not found");
        }
        return wt;
    }

    private void scheduleWorkflowTask(Mutation m, int attempt, long delayMs) throws SQLException {
        MutableState ms = m.ms;
        HistoryEvent scheduled = add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
                .setWorkflowTaskScheduledEventAttributes(WorkflowTaskScheduledEventAttributes.newBuilder()
                        .setTaskQueue(normalQueue(ms.taskQueue))
                        .setStartToCloseTimeout(Durations.fromMillis(ms.workflowTaskTimeoutMs))
                        .setAttempt(attempt)));
        MutableState.WorkflowTaskInfo wt = new MutableState.WorkflowTaskInfo();
        wt.scheduledEventId = scheduled.getEventId();
        wt.attempt = attempt;
        wt.taskQueue = ms.taskQueue;
        wt.scheduledMs = m.nowMs + Math.max(0, delayMs);
        ms.workflowTask = wt;
        task(m, ms.taskQueue, ExecutionStore.TASK_WORKFLOW, wt.scheduledEventId, attempt, delayMs);
    }

    private void ensureWorkflowTask(Mutation m) throws SQLException {
        if (m.ms.isRunning() && m.ms.workflowTask == null) {
            scheduleWorkflowTask(m, 1, 0);
        }
    }

    // ---------------------------------------------------------------- commands

    // Returns true when the command added events the workflow must see in a new workflow task.
    private boolean applyCommand(Mutation m, Command command, long completedEventId, String identity)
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
                HistoryEvent started = add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_TIMER_STARTED)
                        .setTimerStartedEventAttributes(TimerStartedEventAttributes.newBuilder()
                                .setTimerId(attrs.getTimerId())
                                .setStartToFireTimeout(attrs.getStartToFireTimeout())
                                .setWorkflowTaskCompletedEventId(completedEventId)));
                MutableState.TimerInfo ti = new MutableState.TimerInfo();
                ti.timerId = attrs.getTimerId();
                ti.startedEventId = started.getEventId();
                long delay = millis(attrs.getStartToFireTimeout());
                ti.fireMs = m.nowMs + delay;
                ms.timers.put(ti.timerId, ti);
                timer(m, ExecutionStore.TIMER_USER, ti.startedEventId, ti.timerId, 0, delay);
                return false;
            }
            case COMMAND_TYPE_CANCEL_TIMER -> {
                var attrs = command.getCancelTimerCommandAttributes();
                MutableState.TimerInfo ti = ms.timers.remove(attrs.getTimerId());
                if (ti == null) {
                    throw Errors.invalidArgument("timer " + attrs.getTimerId() + " is not pending");
                }
                add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_TIMER_CANCELED)
                        .setTimerCanceledEventAttributes(TimerCanceledEventAttributes.newBuilder()
                                .setTimerId(ti.timerId)
                                .setStartedEventId(ti.startedEventId)
                                .setWorkflowTaskCompletedEventId(completedEventId)
                                .setIdentity(identity)));
                return false;
            }
            case COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK -> {
                long scheduledId = command.getRequestCancelActivityTaskCommandAttributes().getScheduledEventId();
                MutableState.ActivityInfo ai = ms.activities.get(scheduledId);
                if (ai == null) {
                    throw Errors.invalidArgument("activity " + scheduledId + " is not pending");
                }
                HistoryEvent requested = add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED)
                        .setActivityTaskCancelRequestedEventAttributes(
                                ActivityTaskCancelRequestedEventAttributes.newBuilder()
                                        .setScheduledEventId(scheduledId)
                                        .setWorkflowTaskCompletedEventId(completedEventId)));
                ai.cancelRequested = true;
                ai.cancelRequestedEventId = requested.getEventId();
                if (ai.startedMs == 0) {
                    ms.activities.remove(scheduledId);
                    add(m, HistoryEvent.newBuilder()
                            .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED)
                            .setActivityTaskCanceledEventAttributes(ActivityTaskCanceledEventAttributes.newBuilder()
                                    .setScheduledEventId(scheduledId)
                                    .setLatestCancelRequestedEventId(requested.getEventId())
                                    .setIdentity(identity)));
                    return true;
                }
                return false;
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
                add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_MARKER_RECORDED)
                        .setMarkerRecordedEventAttributes(marker));
                return false;
            }
            case COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES -> {
                SearchAttributes attrs = command.getUpsertWorkflowSearchAttributesCommandAttributes()
                        .getSearchAttributes();
                add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES)
                        .setUpsertWorkflowSearchAttributesEventAttributes(
                                UpsertWorkflowSearchAttributesEventAttributes.newBuilder()
                                        .setWorkflowTaskCompletedEventId(completedEventId)
                                        .setSearchAttributes(attrs)));
                attrs.getIndexedFieldsMap().forEach((k, v) -> ms.searchAttributes.put(k, v.toByteArray()));
                return false;
            }
            case COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES -> {
                Memo memo = command.getModifyWorkflowPropertiesCommandAttributes().getUpsertedMemo();
                add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED)
                        .setWorkflowPropertiesModifiedEventAttributes(
                                WorkflowPropertiesModifiedEventAttributes.newBuilder()
                                        .setWorkflowTaskCompletedEventId(completedEventId)
                                        .setUpsertedMemo(memo)));
                memo.getFieldsMap().forEach((k, v) -> ms.memo.put(k, v.toByteArray()));
                return false;
            }
            case COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION -> {
                add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED)
                        .setWorkflowExecutionCompletedEventAttributes(
                                WorkflowExecutionCompletedEventAttributes.newBuilder()
                                        .setResult(command.getCompleteWorkflowExecutionCommandAttributes()
                                                .getResult())
                                        .setWorkflowTaskCompletedEventId(completedEventId)));
                close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED);
                return false;
            }
            case COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION -> {
                add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED)
                        .setWorkflowExecutionFailedEventAttributes(WorkflowExecutionFailedEventAttributes.newBuilder()
                                .setFailure(command.getFailWorkflowExecutionCommandAttributes().getFailure())
                                .setRetryState(RetryState.RETRY_STATE_RETRY_POLICY_NOT_SET)
                                .setWorkflowTaskCompletedEventId(completedEventId)));
                close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED);
                return false;
            }
            case COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION -> {
                add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED)
                        .setWorkflowExecutionCanceledEventAttributes(
                                WorkflowExecutionCanceledEventAttributes.newBuilder()
                                        .setDetails(command.getCancelWorkflowExecutionCommandAttributes()
                                                .getDetails())
                                        .setWorkflowTaskCompletedEventId(completedEventId)));
                close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED);
                return false;
            }
            default -> throw Errors.unimplemented("command " + type + " is not supported yet");
        }
    }

    private static boolean isCloseCommand(Command command) {
        return switch (command.getCommandType()) {
            case COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
                 COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION, COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION -> true;
            default -> false;
        };
    }

    private void close(Mutation m, WorkflowExecutionStatus status) {
        MutableState ms = m.ms;
        ms.status = status.getNumber();
        ms.closeMs = m.nowMs;
        ms.workflowTask = null;
        ms.activities.clear();
        ms.timers.clear();
        ms.bufferedEvents.clear();
        m.closed = true;
    }

    // ---------------------------------------------------------------- activities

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
        long scheduleToClose = millis(a.getScheduleToCloseTimeout());
        long startToClose = millis(a.getStartToCloseTimeout());
        long scheduleToStart = millis(a.getScheduleToStartTimeout());
        long heartbeat = millis(a.getHeartbeatTimeout());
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
        long initial = rp.hasInitialInterval() && millis(rp.getInitialInterval()) > 0
                ? millis(rp.getInitialInterval()) : 1000;
        double coefficient = rp.getBackoffCoefficient() >= 1 ? rp.getBackoffCoefficient() : 2.0;
        long maxInterval = rp.hasMaximumInterval() && millis(rp.getMaximumInterval()) > 0
                ? millis(rp.getMaximumInterval()) : 100 * initial;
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
                .setTaskQueue(normalQueue(queue))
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
        HistoryEvent scheduled = add(m, HistoryEvent.newBuilder()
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
        dispatchActivity(m, ai);
        if (scheduleToClose > 0) {
            timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId,
                    TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE.name(), 0, scheduleToClose);
        }
    }

    private void dispatchActivity(Mutation m, MutableState.ActivityInfo ai) throws SQLException {
        task(m, ai.taskQueue, ExecutionStore.TASK_ACTIVITY, ai.scheduledEventId, ai.attempt, 0);
        if (ai.scheduleToStartMs > 0 && ai.scheduleToStartMs != ai.scheduleToCloseMs) {
            timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId,
                    TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_START.name(), ai.attempt, ai.scheduleToStartMs);
        }
    }

    // Called by matching inside the claim transaction; null when the task row is stale.
    PollActivityTaskQueueResponse recordActivityTaskStarted(Tx tx, ExecutionStore.TaskRow task, String identity,
                                                            String namespaceName) throws SQLException {
        ExecutionStore.Loaded loaded = store.load(tx, task.namespaceId(), task.runId(), true);
        if (loaded == null || !loaded.state().isRunning()) {
            return null;
        }
        MutableState ms = loaded.state();
        MutableState.ActivityInfo ai = ms.activities.get(task.scheduledEventId());
        if (ai == null || ai.attempt != task.attempt() || ai.startedMs != 0) {
            return null;
        }
        Mutation m = new Mutation(tx, ms);
        ai.startedMs = m.nowMs;
        ai.startedIdentity = identity;
        ai.requestId = UUID.randomUUID().toString();
        ai.lastHeartbeatMs = 0;
        timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId,
                TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE.name(), ai.attempt, ai.startToCloseMs);
        if (ai.heartbeatTimeoutMs > 0) {
            timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId,
                    TimeoutType.TIMEOUT_TYPE_HEARTBEAT.name(), ai.attempt, ai.heartbeatTimeoutMs);
        }
        commit(m, loaded.dbVersion());

        ActivityTaskScheduledEventAttributes attrs = parseScheduled(ai);
        PollActivityTaskQueueResponse.Builder response = PollActivityTaskQueueResponse.newBuilder()
                .setTaskToken(new TaskToken(ExecutionStore.TASK_ACTIVITY, ms.namespaceId, ms.workflowId, ms.runId,
                        ai.scheduledEventId, 0, ai.attempt).toByteString())
                .setWorkflowNamespace(namespaceName)
                .setWorkflowType(WorkflowType.newBuilder().setName(ms.workflowType))
                .setWorkflowExecution(execution(ms))
                .setActivityType(ActivityType.newBuilder().setName(ai.activityType))
                .setActivityId(ai.activityId)
                .setHeader(attrs.getHeader())
                .setInput(attrs.getInput())
                .setScheduledTime(Timestamps.fromMillis(ai.firstScheduledMs))
                .setCurrentAttemptScheduledTime(Timestamps.fromMillis(ai.scheduledMs))
                .setStartedTime(Timestamps.fromMillis(ai.startedMs))
                .setAttempt(ai.attempt)
                .setScheduleToCloseTimeout(attrs.getScheduleToCloseTimeout())
                .setStartToCloseTimeout(attrs.getStartToCloseTimeout())
                .setHeartbeatTimeout(attrs.getHeartbeatTimeout())
                .setRetryPolicy(attrs.getRetryPolicy())
                .setPriority(attrs.getPriority());
        if (ai.heartbeatDetails != null) {
            response.setHeartbeatDetails(parsePayloads(ai.heartbeatDetails));
        }
        return response.build();
    }

    public void completeActivity(TaskToken token, Payloads result, String identity) {
        mutate(token.namespaceId(), token.runId(), m -> {
            MutableState.ActivityInfo ai = requireStartedActivity(m.ms, token);
            closeActivity(m, ai, startedId -> HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED)
                    .setActivityTaskCompletedEventAttributes(ActivityTaskCompletedEventAttributes.newBuilder()
                            .setResult(result)
                            .setScheduledEventId(ai.scheduledEventId)
                            .setStartedEventId(startedId)
                            .setIdentity(identity)));
            return null;
        });
    }

    public void failActivity(TaskToken token, Failure failure, Payloads lastHeartbeatDetails, String identity) {
        mutate(token.namespaceId(), token.runId(), m -> {
            MutableState.ActivityInfo ai = requireStartedActivity(m.ms, token);
            if (lastHeartbeatDetails != null && lastHeartbeatDetails.getPayloadsCount() > 0) {
                ai.heartbeatDetails = lastHeartbeatDetails.toByteArray();
            }
            RetryDecision decision = retryDecision(ai, failure, m.nowMs);
            if (decision.state() == RetryState.RETRY_STATE_IN_PROGRESS) {
                retryActivity(m, ai, failure, decision.delayMs());
                return null;
            }
            closeActivity(m, ai, startedId -> HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED)
                    .setActivityTaskFailedEventAttributes(ActivityTaskFailedEventAttributes.newBuilder()
                            .setFailure(failure)
                            .setScheduledEventId(ai.scheduledEventId)
                            .setStartedEventId(startedId)
                            .setIdentity(identity)
                            .setRetryState(decision.state())));
            return null;
        });
    }

    public void cancelActivity(TaskToken token, Payloads details, String identity) {
        mutate(token.namespaceId(), token.runId(), m -> {
            MutableState.ActivityInfo ai = requireStartedActivity(m.ms, token);
            closeActivity(m, ai, startedId -> HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED)
                    .setActivityTaskCanceledEventAttributes(ActivityTaskCanceledEventAttributes.newBuilder()
                            .setDetails(details)
                            .setLatestCancelRequestedEventId(ai.cancelRequestedEventId)
                            .setScheduledEventId(ai.scheduledEventId)
                            .setStartedEventId(startedId)
                            .setIdentity(identity)));
            return null;
        });
    }

    // Returns whether cancellation was requested, which the SDK surfaces to the activity.
    public boolean heartbeat(TaskToken token, Payloads details) {
        return mutate(token.namespaceId(), token.runId(), m -> {
            MutableState.ActivityInfo ai = requireStartedActivity(m.ms, token);
            ai.heartbeatDetails = details.toByteArray();
            ai.lastHeartbeatMs = m.nowMs;
            return ai.cancelRequested;
        });
    }

    private static MutableState.ActivityInfo requireStartedActivity(MutableState ms, TaskToken token) {
        MutableState.ActivityInfo ai = ms.isRunning() ? ms.activities.get(token.scheduledEventId()) : null;
        if (ai == null || ai.attempt != token.attempt() || ai.startedMs == 0) {
            throw Errors.notFound("activity task not found");
        }
        return ai;
    }

    private void retryActivity(Mutation m, MutableState.ActivityInfo ai, Failure failure, long delayMs)
            throws SQLException {
        ai.attempt++;
        ai.startedMs = 0;
        ai.startedIdentity = null;
        ai.requestId = null;
        ai.lastFailure = failure.toByteArray();
        timer(m, ExecutionStore.TIMER_ACTIVITY_RETRY, ai.scheduledEventId, null, ai.attempt, delayMs);
    }

    private record RetryDecision(RetryState state, long delayMs) {
    }

    private static RetryDecision retryDecision(MutableState.ActivityInfo ai, Failure failure, long nowMs) {
        if (failure.hasApplicationFailureInfo()) {
            var info = failure.getApplicationFailureInfo();
            if (info.getNonRetryable() || ai.nonRetryableErrorTypes.contains(info.getType())) {
                return new RetryDecision(RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE, 0);
            }
        }
        if (ai.maximumAttempts > 0 && ai.attempt >= ai.maximumAttempts) {
            return new RetryDecision(RetryState.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, 0);
        }
        long delay = (long) Math.min(ai.maximumIntervalMs,
                ai.initialIntervalMs * Math.pow(ai.backoffCoefficient, ai.attempt - 1));
        if (failure.hasApplicationFailureInfo() && failure.getApplicationFailureInfo().hasNextRetryDelay()) {
            delay = millis(failure.getApplicationFailureInfo().getNextRetryDelay());
        }
        if (ai.scheduleToCloseMs > 0 && nowMs + delay >= ai.firstScheduledMs + ai.scheduleToCloseMs) {
            return new RetryDecision(RetryState.RETRY_STATE_TIMEOUT, 0);
        }
        return new RetryDecision(RetryState.RETRY_STATE_IN_PROGRESS, delay);
    }

    // Appends the started event (if the attempt started) and the close event, buffering both while a task runs.
    private void closeActivity(Mutation m, MutableState.ActivityInfo ai, LongFunction<HistoryEvent.Builder> close)
            throws SQLException {
        MutableState ms = m.ms;
        ms.activities.remove(ai.scheduledEventId);
        HistoryEvent.Builder started = null;
        if (ai.startedMs != 0) {
            ActivityTaskStartedEventAttributes.Builder attrs = ActivityTaskStartedEventAttributes.newBuilder()
                    .setScheduledEventId(ai.scheduledEventId)
                    .setIdentity(ai.startedIdentity == null ? "" : ai.startedIdentity)
                    .setRequestId(ai.requestId == null ? "" : ai.requestId)
                    .setAttempt(ai.attempt);
            if (ai.lastFailure != null) {
                attrs.setLastFailure(parseFailure(ai.lastFailure));
            }
            started = HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED)
                    .setActivityTaskStartedEventAttributes(attrs);
        }
        if (ms.workflowTaskStarted()) {
            if (started != null) {
                buffer(m, started);
            }
            buffer(m, close.apply(started != null ? STARTED_IS_PREVIOUS : 0));
            return;
        }
        long startedId = started != null ? add(m, started).getEventId() : 0;
        add(m, close.apply(startedId));
        ensureWorkflowTask(m);
    }

    // ---------------------------------------------------------------- timers

    void fireTimer(Tx tx, ExecutionStore.TimerRow row) throws SQLException {
        ExecutionStore.Loaded loaded = store.load(tx, row.namespaceId(), row.runId(), true);
        if (loaded == null || !loaded.state().isRunning()) {
            return;
        }
        Mutation m = new Mutation(tx, loaded.state());
        boolean changed = switch (row.kind()) {
            case ExecutionStore.TIMER_USER -> fireUserTimer(m, row);
            case ExecutionStore.TIMER_ACTIVITY_TIMEOUT -> fireActivityTimeout(m, row);
            case ExecutionStore.TIMER_ACTIVITY_RETRY -> fireActivityRetry(m, row);
            case ExecutionStore.TIMER_WORKFLOW_TASK_TIMEOUT -> fireWorkflowTaskTimeout(m, row);
            case ExecutionStore.TIMER_WORKFLOW_RUN_TIMEOUT -> fireRunTimeout(m);
            default -> false;
        };
        if (changed) {
            commit(m, loaded.dbVersion());
        }
    }

    private boolean fireUserTimer(Mutation m, ExecutionStore.TimerRow row) throws SQLException {
        MutableState.TimerInfo ti = m.ms.timers.get(row.refText());
        if (ti == null || ti.startedEventId != row.refId()) {
            return false;
        }
        m.ms.timers.remove(ti.timerId);
        addOrBuffer(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_TIMER_FIRED)
                .setTimerFiredEventAttributes(TimerFiredEventAttributes.newBuilder()
                        .setTimerId(ti.timerId)
                        .setStartedEventId(ti.startedEventId)));
        return true;
    }

    private boolean fireActivityRetry(Mutation m, ExecutionStore.TimerRow row) throws SQLException {
        MutableState.ActivityInfo ai = m.ms.activities.get(row.refId());
        if (ai == null || ai.attempt != row.attempt() || ai.startedMs != 0) {
            return false;
        }
        ai.scheduledMs = m.nowMs;
        dispatchActivity(m, ai);
        return true;
    }

    private boolean fireActivityTimeout(Mutation m, ExecutionStore.TimerRow row) throws SQLException {
        MutableState.ActivityInfo ai = m.ms.activities.get(row.refId());
        if (ai == null) {
            return false;
        }
        TimeoutType type = TimeoutType.valueOf(row.refText());
        switch (type) {
            case TIMEOUT_TYPE_SCHEDULE_TO_START -> {
                if (ai.attempt != row.attempt() || ai.startedMs != 0) {
                    return false;
                }
            }
            case TIMEOUT_TYPE_START_TO_CLOSE -> {
                if (ai.attempt != row.attempt() || ai.startedMs == 0) {
                    return false;
                }
            }
            case TIMEOUT_TYPE_HEARTBEAT -> {
                if (ai.attempt != row.attempt() || ai.startedMs == 0) {
                    return false;
                }
                long last = Math.max(ai.lastHeartbeatMs, ai.startedMs);
                long remaining = last + ai.heartbeatTimeoutMs - m.nowMs;
                if (remaining > 0) {
                    timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId, type.name(), ai.attempt,
                            remaining);
                    return true;
                }
            }
            default -> {
            }
        }
        TimeoutFailureInfo.Builder info = TimeoutFailureInfo.newBuilder().setTimeoutType(type);
        if (ai.heartbeatDetails != null) {
            info.setLastHeartbeatDetails(parsePayloads(ai.heartbeatDetails));
        }
        Failure.Builder failure = Failure.newBuilder()
                .setMessage("activity " + timeoutName(type) + " timeout")
                .setTimeoutFailureInfo(info);
        if (ai.lastFailure != null && type == TimeoutType.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE) {
            failure.setCause(parseFailure(ai.lastFailure));
        }
        RetryState retryState = RetryState.RETRY_STATE_TIMEOUT;
        if (type == TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE || type == TimeoutType.TIMEOUT_TYPE_HEARTBEAT) {
            RetryDecision decision = retryDecision(ai, failure.build(), m.nowMs);
            if (decision.state() == RetryState.RETRY_STATE_IN_PROGRESS) {
                retryActivity(m, ai, failure.build(), decision.delayMs());
                return true;
            }
            retryState = decision.state();
        }
        Failure closeFailure = failure.build();
        RetryState finalRetryState = retryState;
        closeActivity(m, ai, startedId -> HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT)
                .setActivityTaskTimedOutEventAttributes(ActivityTaskTimedOutEventAttributes.newBuilder()
                        .setFailure(closeFailure)
                        .setScheduledEventId(ai.scheduledEventId)
                        .setStartedEventId(startedId)
                        .setRetryState(finalRetryState)));
        return true;
    }

    private static String timeoutName(TimeoutType type) {
        return switch (type) {
            case TIMEOUT_TYPE_START_TO_CLOSE -> "StartToClose";
            case TIMEOUT_TYPE_SCHEDULE_TO_START -> "ScheduleToStart";
            case TIMEOUT_TYPE_SCHEDULE_TO_CLOSE -> "ScheduleToClose";
            case TIMEOUT_TYPE_HEARTBEAT -> "Heartbeat";
            default -> type.name();
        };
    }

    private boolean fireWorkflowTaskTimeout(Mutation m, ExecutionStore.TimerRow row) throws SQLException {
        MutableState.WorkflowTaskInfo wt = m.ms.workflowTask;
        if (wt == null || wt.scheduledEventId != row.refId() || wt.attempt != row.attempt()
                || wt.startedEventId == 0) {
            return false;
        }
        add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT)
                .setWorkflowTaskTimedOutEventAttributes(WorkflowTaskTimedOutEventAttributes.newBuilder()
                        .setScheduledEventId(wt.scheduledEventId)
                        .setStartedEventId(wt.startedEventId)
                        .setTimeoutType(TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE)));
        m.ms.workflowTask = null;
        flushBuffered(m);
        scheduleWorkflowTask(m, wt.attempt + 1, workflowTaskRetryDelay(wt.attempt + 1));
        return true;
    }

    private boolean fireRunTimeout(Mutation m) throws SQLException {
        m.ms.workflowTask = null;
        flushBuffered(m);
        add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT)
                .setWorkflowExecutionTimedOutEventAttributes(WorkflowExecutionTimedOutEventAttributes.newBuilder()
                        .setRetryState(RetryState.RETRY_STATE_TIMEOUT)));
        close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT);
        return true;
    }

    // ---------------------------------------------------------------- reads

    public GetWorkflowExecutionHistoryResponse getHistory(String namespaceId, GetWorkflowExecutionHistoryRequest req,
                                                          long deadlineMs) throws InterruptedException {
        String runId = resolveRunId(namespaceId, req.getExecution());
        String key = Notifier.runKey(namespaceId, runId);
        boolean closeOnly = req.getHistoryEventFilterType()
                == HistoryEventFilterType.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT;
        long fromEventId = req.getNextPageToken().isEmpty() ? 1 : decodePageToken(req.getNextPageToken());
        while (true) {
            long seen = notifier.version(key);
            MutableState ms = db.read(tx -> {
                ExecutionStore.Loaded l = store.load(tx, namespaceId, runId, false);
                return l == null ? null : l.state();
            });
            if (ms == null) {
                throw Errors.notFound("workflow execution " + runId + " is not found");
            }
            long lastEventId = ms.nextEventId - 1;
            if (closeOnly) {
                if (!ms.isRunning()) {
                    List<HistoryEvent> close = db.read(tx -> store.readHistory(tx.connection(), namespaceId, runId,
                            lastEventId, lastEventId));
                    return GetWorkflowExecutionHistoryResponse.newBuilder()
                            .setHistory(History.newBuilder().addAllEvents(close))
                            .build();
                }
            } else if (!req.getWaitNewEvent() || lastEventId >= fromEventId || !ms.isRunning()) {
                return historyPage(namespaceId, runId, fromEventId, lastEventId, req.getMaximumPageSize(),
                        ms.isRunning() && req.getWaitNewEvent());
            }
            if (!req.getWaitNewEvent()) {
                return GetWorkflowExecutionHistoryResponse.getDefaultInstance();
            }
            long remaining = deadlineMs - System.currentTimeMillis();
            if (remaining <= 0) {
                // An empty page with a token makes the SDK poll again rather than give up.
                return GetWorkflowExecutionHistoryResponse.newBuilder()
                        .setNextPageToken(encodePageToken(fromEventId))
                        .build();
            }
            notifier.await(key, seen, Math.min(remaining, 1000));
        }
    }

    private GetWorkflowExecutionHistoryResponse historyPage(String namespaceId, String runId, long fromEventId,
                                                            long lastEventId, int pageSize, boolean waiting) {
        long to = pageSize > 0 ? Math.min(lastEventId, fromEventId + pageSize - 1) : lastEventId;
        List<HistoryEvent> events = db.read(tx -> store.readHistory(tx.connection(), namespaceId, runId,
                fromEventId, to));
        GetWorkflowExecutionHistoryResponse.Builder response = GetWorkflowExecutionHistoryResponse.newBuilder()
                .setHistory(History.newBuilder().addAllEvents(events));
        if (to < lastEventId || waiting) {
            response.setNextPageToken(encodePageToken(to + 1));
        }
        return response.build();
    }

    public DescribeWorkflowExecutionResponse describe(String namespaceId, WorkflowExecution execution) {
        String runId = resolveRunId(namespaceId, execution);
        MutableState ms = db.read(tx -> {
            ExecutionStore.Loaded l = store.load(tx, namespaceId, runId, false);
            return l == null ? null : l.state();
        });
        if (ms == null) {
            throw Errors.notFound("workflow execution " + runId + " is not found");
        }
        WorkflowExecutionInfo.Builder info = WorkflowExecutionInfo.newBuilder()
                .setExecution(execution(ms))
                .setType(WorkflowType.newBuilder().setName(ms.workflowType))
                .setStartTime(Timestamps.fromMillis(ms.startMs))
                .setExecutionTime(Timestamps.fromMillis(ms.startMs))
                .setStatus(WorkflowExecutionStatus.forNumber(ms.status))
                .setHistoryLength(ms.nextEventId - 1)
                .setTaskQueue(ms.taskQueue)
                .setFirstRunId(ms.firstRunId)
                .setMemo(Memo.newBuilder().putAllFields(payloadMap(ms.memo)))
                .setSearchAttributes(SearchAttributes.newBuilder()
                        .putAllIndexedFields(payloadMap(ms.searchAttributes)));
        if (ms.closeMs > 0) {
            info.setCloseTime(Timestamps.fromMillis(ms.closeMs));
        }
        DescribeWorkflowExecutionResponse.Builder response = DescribeWorkflowExecutionResponse.newBuilder()
                .setExecutionConfig(WorkflowExecutionConfig.newBuilder()
                        .setTaskQueue(normalQueue(ms.taskQueue))
                        .setWorkflowRunTimeout(Durations.fromMillis(ms.runTimeoutMs))
                        .setWorkflowExecutionTimeout(Durations.fromMillis(ms.executionTimeoutMs))
                        .setDefaultWorkflowTaskTimeout(Durations.fromMillis(ms.workflowTaskTimeoutMs)))
                .setWorkflowExecutionInfo(info);
        for (MutableState.ActivityInfo ai : ms.activities.values()) {
            PendingActivityInfo.Builder pending = PendingActivityInfo.newBuilder()
                    .setActivityId(ai.activityId)
                    .setActivityType(ActivityType.newBuilder().setName(ai.activityType))
                    .setState(ai.cancelRequested ? PendingActivityState.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED
                            : ai.startedMs != 0 ? PendingActivityState.PENDING_ACTIVITY_STATE_STARTED
                            : PendingActivityState.PENDING_ACTIVITY_STATE_SCHEDULED)
                    .setAttempt(ai.attempt)
                    .setMaximumAttempts(ai.maximumAttempts)
                    .setScheduledTime(Timestamps.fromMillis(ai.scheduledMs))
                    .setLastWorkerIdentity(ai.startedIdentity == null ? "" : ai.startedIdentity);
            if (ai.startedMs != 0) {
                pending.setLastStartedTime(Timestamps.fromMillis(ai.startedMs));
            }
            if (ai.lastHeartbeatMs != 0) {
                pending.setLastHeartbeatTime(Timestamps.fromMillis(ai.lastHeartbeatMs));
            }
            if (ai.heartbeatDetails != null) {
                pending.setHeartbeatDetails(parsePayloads(ai.heartbeatDetails));
            }
            if (ai.lastFailure != null) {
                pending.setLastFailure(parseFailure(ai.lastFailure));
            }
            response.addPendingActivities(pending);
        }
        return response.build();
    }

    private String resolveRunId(String namespaceId, WorkflowExecution execution) {
        if (!execution.getRunId().isEmpty()) {
            return execution.getRunId();
        }
        ExecutionStore.CurrentExecution current = db.read(tx -> store.current(tx, namespaceId,
                execution.getWorkflowId(), false));
        if (current == null) {
            throw Errors.notFound("workflow " + execution.getWorkflowId() + " is not found");
        }
        return current.runId();
    }

    // ---------------------------------------------------------------- mutation plumbing

    @FunctionalInterface
    private interface MutationFn<T> {
        T apply(Mutation m) throws SQLException;
    }

    @FunctionalInterface
    interface TimerHint {
        void timerAdded(long delayMs);
    }

    private <T> T mutate(String namespaceId, String runId, MutationFn<T> fn) {
        return db.inTx(tx -> {
            ExecutionStore.Loaded loaded = store.load(tx, namespaceId, runId, true);
            if (loaded == null) {
                throw Errors.notFound("workflow execution " + runId + " is not found");
            }
            Mutation m = new Mutation(tx, loaded.state());
            T result = fn.apply(m);
            commit(m, loaded.dbVersion());
            return result;
        });
    }

    private void commit(Mutation m, long dbVersion) throws SQLException {
        store.appendHistory(m.tx, m.ms.namespaceId, m.ms.runId, m.events);
        store.update(m.tx, m.ms, dbVersion);
        if (m.closed) {
            store.updateCurrentStatus(m.tx, m.ms);
        }
        afterCommit(m);
    }

    private void afterCommit(Mutation m) {
        String runKey = Notifier.runKey(m.ms.namespaceId, m.ms.runId);
        List<String> keys = new java.util.ArrayList<>(m.wakeKeys);
        long timerMs = m.earliestTimerMs;
        m.tx.afterCommit(() -> {
            notifier.signal(runKey);
            keys.forEach(notifier::signal);
            if (timerMs != Long.MAX_VALUE) {
                timerHint.timerAdded(timerMs);
            }
        });
    }

    private HistoryEvent add(Mutation m, HistoryEvent.Builder event) {
        MutableState ms = m.ms;
        event.setEventId(ms.nextEventId++);
        if (!event.hasEventTime()) {
            event.setEventTime(Timestamps.fromMillis(m.nowMs));
        }
        HistoryEvent built = event.build();
        m.events.add(built);
        return built;
    }

    private void addOrBuffer(Mutation m, HistoryEvent.Builder event) throws SQLException {
        if (m.ms.workflowTaskStarted()) {
            buffer(m, event);
        } else {
            add(m, event);
            ensureWorkflowTask(m);
        }
    }

    private void buffer(Mutation m, HistoryEvent.Builder event) {
        event.setEventTime(Timestamps.fromMillis(m.nowMs));
        m.ms.bufferedEvents.add(event.build().toByteArray());
    }

    private int flushBuffered(Mutation m) {
        List<byte[]> buffered = m.ms.bufferedEvents;
        int count = buffered.size();
        for (byte[] bytes : buffered) {
            HistoryEvent.Builder event;
            try {
                event = HistoryEvent.parseFrom(bytes).toBuilder();
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException("corrupt buffered event", e);
            }
            long previousId = m.ms.nextEventId - 1;
            switch (event.getEventType()) {
                case EVENT_TYPE_ACTIVITY_TASK_COMPLETED -> {
                    if (event.getActivityTaskCompletedEventAttributes().getStartedEventId() == STARTED_IS_PREVIOUS) {
                        event.getActivityTaskCompletedEventAttributesBuilder().setStartedEventId(previousId);
                    }
                }
                case EVENT_TYPE_ACTIVITY_TASK_FAILED -> {
                    if (event.getActivityTaskFailedEventAttributes().getStartedEventId() == STARTED_IS_PREVIOUS) {
                        event.getActivityTaskFailedEventAttributesBuilder().setStartedEventId(previousId);
                    }
                }
                case EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT -> {
                    if (event.getActivityTaskTimedOutEventAttributes().getStartedEventId() == STARTED_IS_PREVIOUS) {
                        event.getActivityTaskTimedOutEventAttributesBuilder().setStartedEventId(previousId);
                    }
                }
                case EVENT_TYPE_ACTIVITY_TASK_CANCELED -> {
                    if (event.getActivityTaskCanceledEventAttributes().getStartedEventId() == STARTED_IS_PREVIOUS) {
                        event.getActivityTaskCanceledEventAttributesBuilder().setStartedEventId(previousId);
                    }
                }
                default -> {
                }
            }
            add(m, event);
        }
        buffered.clear();
        return count;
    }

    private void task(Mutation m, String queue, int kind, long scheduledEventId, int attempt, long delayMs)
            throws SQLException {
        store.insertTask(m.tx, m.ms.namespaceId, queue, kind, m.ms.workflowId, m.ms.runId, scheduledEventId, attempt,
                m.ms.buildId, delayMs);
        m.wakeKeys.add(Notifier.queueKey(m.ms.namespaceId, queue, kind));
        if (delayMs > 0) {
            // Delayed tasks become visible without a commit; poll loops cap their waits so they see them.
            m.earliestTimerMs = Math.min(m.earliestTimerMs, delayMs);
        }
    }

    private void timer(Mutation m, int kind, long refId, String refText, int attempt, long delayMs)
            throws SQLException {
        store.insertTimer(m.tx, m.ms, kind, refId, refText, attempt, delayMs);
        m.earliestTimerMs = Math.min(m.earliestTimerMs, Math.max(0, delayMs));
    }

    // ---------------------------------------------------------------- helpers

    static TaskQueue normalQueue(String name) {
        return TaskQueue.newBuilder().setName(name).setKind(TaskQueueKind.TASK_QUEUE_KIND_NORMAL).build();
    }

    static WorkflowExecution execution(MutableState ms) {
        return WorkflowExecution.newBuilder().setWorkflowId(ms.workflowId).setRunId(ms.runId).build();
    }

    static long millis(com.google.protobuf.Duration duration) {
        return duration == null ? 0 : Durations.toMillis(duration);
    }

    private static ByteString encodePageToken(long nextEventId) {
        return ByteString.copyFrom(ByteBuffer.allocate(8).putLong(nextEventId).array());
    }

    private static long decodePageToken(ByteString token) {
        if (token.size() != 8) {
            throw Errors.invalidArgument("malformed page token");
        }
        return ByteBuffer.wrap(token.toByteArray()).getLong();
    }

    private static ActivityTaskScheduledEventAttributes parseScheduled(MutableState.ActivityInfo ai) {
        try {
            return ActivityTaskScheduledEventAttributes.parseFrom(ai.scheduledAttributes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt activity state", e);
        }
    }

    private static Payloads parsePayloads(byte[] bytes) {
        try {
            return Payloads.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt payloads", e);
        }
    }

    private static Failure parseFailure(byte[] bytes) {
        try {
            return Failure.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt failure", e);
        }
    }

    private static Map<String, Payload> payloadMap(Map<String, byte[]> raw) {
        Map<String, Payload> out = new java.util.TreeMap<>();
        raw.forEach((k, v) -> {
            try {
                out.put(k, Payload.parseFrom(v));
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException("corrupt payload " + k, e);
            }
        });
        return out;
    }
}
