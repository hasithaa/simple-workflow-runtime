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

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.ballerina.lib.workflow.engine.store.Database;
import io.ballerina.lib.workflow.engine.store.StoreException;
import io.ballerina.lib.workflow.engine.store.Tx;
import io.temporal.api.command.v1.Command;
import io.temporal.api.common.v1.ActivityType;
import io.temporal.api.common.v1.Memo;
import io.temporal.api.common.v1.Payload;
import io.temporal.api.common.v1.Payloads;
import io.temporal.api.common.v1.SearchAttributes;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.common.v1.WorkflowType;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.HistoryEventFilterType;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.api.enums.v1.PendingActivityState;
import io.temporal.api.enums.v1.QueryRejectCondition;
import io.temporal.api.enums.v1.RetryState;
import io.temporal.api.enums.v1.TimeoutType;
import io.temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage;
import io.temporal.api.enums.v1.VersioningBehavior;
import io.temporal.api.enums.v1.WorkerVersioningMode;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.enums.v1.WorkflowIdConflictPolicy;
import io.temporal.api.enums.v1.WorkflowIdReusePolicy;
import io.temporal.api.enums.v1.WorkflowTaskFailedCause;
import io.temporal.api.failure.v1.Failure;
import io.temporal.api.failure.v1.TimeoutFailureInfo;
import io.temporal.api.history.v1.ActivityTaskCanceledEventAttributes;
import io.temporal.api.history.v1.ActivityTaskCompletedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskFailedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskScheduledEventAttributes;
import io.temporal.api.history.v1.ActivityTaskStartedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskTimedOutEventAttributes;
import io.temporal.api.history.v1.History;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.TimerFiredEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionTimedOutEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskCompletedEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskFailedEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskStartedEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskTimedOutEventAttributes;
import io.temporal.api.protocol.v1.Message;
import io.temporal.api.query.v1.QueryRejected;
import io.temporal.api.update.v1.UpdateRef;
import io.temporal.api.workflow.v1.PendingActivityInfo;
import io.temporal.api.workflow.v1.PendingChildExecutionInfo;
import io.temporal.api.workflow.v1.WorkflowExecutionConfig;
import io.temporal.api.workflow.v1.WorkflowExecutionInfo;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest;
import io.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse;
import io.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse;
import io.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateRequest;
import io.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateResponse;
import io.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse;
import io.temporal.api.workflowservice.v1.QueryWorkflowRequest;
import io.temporal.api.workflowservice.v1.QueryWorkflowResponse;
import io.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest;
import io.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest;
import io.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest;
import io.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.TerminateWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.UpdateWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.UpdateWorkflowExecutionResponse;

import java.nio.ByteBuffer;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.LongFunction;
import java.util.function.Supplier;

// Temporal execution semantics: one method per state transition, each in one transaction on one execution.
public final class HistoryEngine {
    private static final long DEFAULT_STICKY_SCHEDULE_TO_START_MS = 5_000;
    // Long polls wake on notifications; re-reading the run is only a fallback for a lost one.
    private static final long MAX_WAIT_STEP_MS = 10_000;

    private final Database db;
    private final ExecutionStore store;
    private final Notifier notifier;
    private final Ops ops;
    private final Updates updates;
    private final Commands commands;
    private final CrossExecution cross;
    private final Queries queries;
    private final Reset reset;

    HistoryEngine(Database db, ExecutionStore store, Notifier notifier, Namespaces namespaces) {
        this.db = db;
        this.store = store;
        this.notifier = notifier;
        this.ops = new Ops(store, notifier);
        this.updates = new Updates(ops);
        this.commands = new Commands(ops, namespaces, updates);
        this.cross = new CrossExecution(ops);
        this.queries = new Queries(db, store, notifier);
        this.reset = new Reset(db, ops);
    }

    void setTimerHint(TimerHint hint) {
        ops.setTimerHint(hint);
    }

    void setStickyPolicy(java.util.function.Predicate<MutableState> policy) {
        ops.setStickyPolicy(policy);
    }

    @FunctionalInterface
    interface TimerHint {
        void timerAdded(long delayMs);
    }

    // ---------------------------------------------------------------- start

    public record StartResult(String runId, boolean started) {
    }

    public StartResult start(Namespaces.Namespace ns, StartWorkflowExecutionRequest req) {
        validateStart(req.getWorkflowId(), req.getWorkflowType().getName(), req.getTaskQueue().getName(),
                req.getCronSchedule());
        Ops.NewRun r = newRun(ns, req.getWorkflowId(), req.getWorkflowType(), req.getTaskQueue().getName());
        r.input = req.getInput();
        r.executionTimeout = req.getWorkflowExecutionTimeout();
        r.runTimeout = req.getWorkflowRunTimeout();
        r.taskTimeout = req.getWorkflowTaskTimeout();
        r.identity = req.getIdentity();
        r.header = req.getHeader();
        r.memo = req.getMemo();
        r.searchAttributes = req.getSearchAttributes();
        r.startDelayMs = Ops.millis(req.getWorkflowStartDelay());
        if (req.hasRetryPolicy()) {
            r.retryPolicy = req.getRetryPolicy();
        }
        return withStartRetry(() -> db.inTx(tx -> startRun(tx, r, req.getRequestId(), req.getWorkflowIdReusePolicy(),
                req.getWorkflowIdConflictPolicy(), null, null)));
    }

    public StartResult signalWithStart(Namespaces.Namespace ns, SignalWithStartWorkflowExecutionRequest req) {
        validateStart(req.getWorkflowId(), req.getWorkflowType().getName(), req.getTaskQueue().getName(),
                req.getCronSchedule());
        Ops.NewRun r = newRun(ns, req.getWorkflowId(), req.getWorkflowType(), req.getTaskQueue().getName());
        r.input = req.getInput();
        r.executionTimeout = req.getWorkflowExecutionTimeout();
        r.runTimeout = req.getWorkflowRunTimeout();
        r.taskTimeout = req.getWorkflowTaskTimeout();
        r.identity = req.getIdentity();
        r.header = req.getHeader();
        r.memo = req.getMemo();
        r.searchAttributes = req.getSearchAttributes();
        r.startDelayMs = Ops.millis(req.getWorkflowStartDelay());
        if (req.hasRetryPolicy()) {
            r.retryPolicy = req.getRetryPolicy();
        }
        Ops.MutationHook signal = m -> {
            if (Ops.firstSignal(m.ms, req.getRequestId())) {
                ops.signal(m, req.getSignalName(), req.getSignalInput(), req.getIdentity(), req.getHeader(), null);
            }
        };
        return withStartRetry(() -> db.inTx(tx -> startRun(tx, r, req.getRequestId(), req.getWorkflowIdReusePolicy(),
                req.getWorkflowIdConflictPolicy(), signal, signal)));
    }

    private static Ops.NewRun newRun(Namespaces.Namespace ns, String workflowId, WorkflowType type, String queue) {
        Ops.NewRun r = new Ops.NewRun();
        r.namespaceId = ns.id();
        r.namespaceName = ns.name();
        r.workflowId = workflowId;
        r.workflowType = type;
        r.taskQueue = queue;
        return r;
    }

    // Two engines inserting the same new workflow id: the loser retries and sees the winner's run.
    private StartResult withStartRetry(Supplier<StartResult> start) {
        for (int attempt = 1; ; attempt++) {
            try {
                return start.get();
            } catch (StoreException e) {
                if (attempt >= 3 || !db.dialect().isUniqueViolation(e.sqlException())) {
                    throw e;
                }
            }
        }
    }

    // onRunning: applied to the running execution instead of starting a new run (signal-with-start).
    private StartResult startRun(Tx tx, Ops.NewRun r, String requestId, WorkflowIdReusePolicy reuse,
                                 WorkflowIdConflictPolicy conflict, Ops.MutationHook beforeFirstTask,
                                 Ops.MutationHook onRunning) throws SQLException {
        ExecutionStore.CurrentExecution current = store.current(tx, r.namespaceId, r.workflowId, true);
        if (current != null) {
            if (!requestId.isEmpty() && requestId.equals(current.requestId())) {
                return new StartResult(current.runId(), true);
            }
            if (current.status() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE) {
                if (onRunning != null) {
                    mutateInTx(tx, r.namespaceId, current.runId(), m -> {
                        onRunning.apply(m);
                        return null;
                    });
                    return new StartResult(current.runId(), false);
                }
                if (conflict == WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING) {
                    return new StartResult(current.runId(), false);
                }
                if (conflict == WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING
                        || reuse == WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING) {
                    mutateInTx(tx, r.namespaceId, current.runId(), m -> {
                        ops.terminate(m, "terminated by a new start of the workflow id", null, r.identity);
                        return null;
                    });
                } else {
                    throw Errors.alreadyStarted(r.workflowId, current.requestId(), current.runId());
                }
            } else if (reuse == WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
                    || (reuse == WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY
                    && current.status() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED_VALUE)) {
                throw Errors.alreadyStarted(r.workflowId, current.requestId(), current.runId());
            }
        }
        Mutation m = ops.createRun(tx, r, beforeFirstTask);
        if (current == null) {
            store.insertCurrent(tx, m.ms, requestId);
        } else {
            store.replaceCurrent(tx, m.ms, requestId);
        }
        return new StartResult(m.ms.runId, true);
    }

    private static void validateStart(String workflowId, String type, String queue, String cron) {
        if (workflowId.isEmpty()) {
            throw Errors.invalidArgument("workflow id is required");
        }
        if (type.isEmpty()) {
            throw Errors.invalidArgument("workflow type is required");
        }
        if (queue.isEmpty()) {
            throw Errors.invalidArgument("task queue is required");
        }
        if (!cron.isEmpty()) {
            throw Errors.unimplemented("cron schedules are not supported");
        }
    }

    // ---------------------------------------------------------------- client operations on a running workflow

    public void signal(String namespaceId, SignalWorkflowExecutionRequest req) {
        String runId = resolveRunId(namespaceId, req.getWorkflowExecution());
        mutate(namespaceId, runId, m -> {
            requireRunning(m.ms);
            if (Ops.firstSignal(m.ms, req.getRequestId())) {
                ops.signal(m, req.getSignalName(), req.getInput(), req.getIdentity(), req.getHeader(), null);
            }
            return null;
        });
    }

    public void requestCancel(String namespaceId, RequestCancelWorkflowExecutionRequest req) {
        String runId = resolveRunId(namespaceId, req.getWorkflowExecution());
        mutate(namespaceId, runId, m -> {
            requireRunning(m.ms);
            ops.requestCancel(m, req.getReason(), req.getIdentity(), 0, null);
            return null;
        });
    }

    public void terminate(String namespaceId, TerminateWorkflowExecutionRequest req) {
        String runId = resolveRunId(namespaceId, req.getWorkflowExecution());
        mutate(namespaceId, runId, m -> {
            requireRunning(m.ms);
            ops.terminate(m, req.getReason(), req.hasDetails() ? req.getDetails() : null, req.getIdentity());
            return null;
        });
    }

    public void resetSticky(String namespaceId, WorkflowExecution execution) {
        String runId = resolveRunId(namespaceId, execution);
        mutate(namespaceId, runId, m -> {
            if (m.ms.isRunning()) {
                ops.resetSticky(m);
            }
            return null;
        });
    }

    // A worker shut down: tasks waiting on its sticky queue move to the normal queue now, not at the timeout.
    public void shutdownWorker(String namespaceId, String stickyQueue) {
        if (stickyQueue.isEmpty()) {
            return;
        }
        List<String> runs = db.read(tx -> store.runsWithTasks(tx, namespaceId, stickyQueue,
                ExecutionStore.TASK_WORKFLOW));
        for (String runId : runs) {
            mutate(namespaceId, runId, m -> {
                if (m.ms.isRunning() && stickyQueue.equals(m.ms.stickyQueue)) {
                    ops.resetSticky(m);
                }
                return null;
            });
        }
    }

    private static void requireRunning(MutableState ms) {
        if (!ms.isRunning()) {
            throw Errors.notFound("workflow execution already completed");
        }
    }

    // ---------------------------------------------------------------- reset

    public String reset(String namespaceId, ResetWorkflowExecutionRequest req) {
        return reset.reset(namespaceId, resolveRunId(namespaceId, req.getWorkflowExecution()), req);
    }

    // ---------------------------------------------------------------- queries

    public QueryWorkflowResponse query(String namespaceId, QueryWorkflowRequest req, long deadlineMs)
            throws InterruptedException {
        MutableState ms = loadForRead(namespaceId, resolveRunId(namespaceId, req.getExecution()));
        if (!ms.isRunning()) {
            QueryRejectCondition condition = req.getQueryRejectCondition();
            if (condition == QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_OPEN
                    || (condition == QueryRejectCondition.QUERY_REJECT_CONDITION_NOT_COMPLETED_CLEANLY
                    && ms.status != WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED_VALUE)) {
                return QueryWorkflowResponse.newBuilder()
                        .setQueryRejected(QueryRejected.newBuilder()
                                .setStatus(WorkflowExecutionStatus.forNumber(ms.status)))
                        .build();
            }
        }
        return queries.run(ms, req.getQuery(), deadlineMs);
    }

    PollWorkflowTaskQueueResponse dispatchQuery(Tx tx, ExecutionStore.TaskRow task) throws SQLException {
        return queries.dispatch(tx, task);
    }

    public void respondQuery(TaskToken token, RespondQueryTaskCompletedRequest req) {
        queries.respond(token, req);
    }

    // ---------------------------------------------------------------- updates

    public UpdateWorkflowExecutionResponse update(String namespaceId, UpdateWorkflowExecutionRequest req,
                                                  long deadlineMs) throws InterruptedException {
        String runId = resolveRunId(namespaceId, req.getWorkflowExecution());
        String updateId = req.getRequest().getMeta().getUpdateId();
        if (updateId.isEmpty()) {
            throw Errors.invalidArgument("update id is required");
        }
        MutableState current = loadForRead(namespaceId, runId);
        if (!current.updates.containsKey(updateId)) {
            mutate(namespaceId, runId, m -> {
                if (m.ms.updates.containsKey(updateId)) {
                    return null;
                }
                requireRunning(m.ms);
                MutableState.UpdateInfo u = new MutableState.UpdateInfo();
                u.updateId = updateId;
                u.request = req.getRequest().toByteArray();
                m.ms.updates.put(updateId, u);
                ops.ensureWorkflowTask(m);
                return null;
            });
        }
        UpdateWait wait = awaitUpdate(namespaceId, runId, updateId, req.getWaitPolicy().getLifecycleStage(),
                deadlineMs);
        UpdateWorkflowExecutionResponse.Builder response = UpdateWorkflowExecutionResponse.newBuilder()
                .setUpdateRef(wait.ref())
                .setStage(Updates.stage(wait.update()));
        if (wait.update().state == MutableState.UpdateInfo.COMPLETED) {
            response.setOutcome(Updates.outcome(wait.update()));
        }
        return response.build();
    }

    public PollWorkflowExecutionUpdateResponse pollUpdate(String namespaceId, PollWorkflowExecutionUpdateRequest req,
                                                          long deadlineMs) throws InterruptedException {
        UpdateRef ref = req.getUpdateRef();
        String runId = resolveRunId(namespaceId, ref.getWorkflowExecution());
        UpdateWait wait = awaitUpdate(namespaceId, runId, ref.getUpdateId(), req.getWaitPolicy().getLifecycleStage(),
                deadlineMs);
        PollWorkflowExecutionUpdateResponse.Builder response = PollWorkflowExecutionUpdateResponse.newBuilder()
                .setUpdateRef(wait.ref())
                .setStage(Updates.stage(wait.update()));
        if (wait.update().state == MutableState.UpdateInfo.COMPLETED) {
            response.setOutcome(Updates.outcome(wait.update()));
        }
        return response.build();
    }

    private record UpdateWait(MutableState.UpdateInfo update, UpdateRef ref) {
    }

    // Returns at the wanted stage, or at the deadline with the stage reached so far; the SDK then polls again.
    private UpdateWait awaitUpdate(String namespaceId, String runId, String updateId,
                                   UpdateWorkflowExecutionLifecycleStage wanted, long deadlineMs)
            throws InterruptedException {
        String key = Notifier.runKey(namespaceId, runId);
        while (true) {
            long seen = notifier.version(key);
            MutableState ms = loadForRead(namespaceId, runId);
            MutableState.UpdateInfo u = ms.updates.get(updateId);
            if (u == null) {
                throw Errors.notFound("update " + updateId + " is not found");
            }
            long remaining = deadlineMs - System.currentTimeMillis();
            if (Updates.reached(u, wanted) || remaining <= 0) {
                return new UpdateWait(u, UpdateRef.newBuilder()
                        .setWorkflowExecution(Ops.execution(ms))
                        .setUpdateId(updateId)
                        .build());
            }
            notifier.await(key, seen, Math.min(remaining, MAX_WAIT_STEP_MS));
        }
    }

    // ---------------------------------------------------------------- workflow tasks

    record WorkflowTaskStart(MutableState ms, TaskToken token, long startedEventId, long scheduledMs,
                             long startedMs, boolean sticky, List<Message> messages) {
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
                || wt.startedEventId != 0 || !task.taskQueue().equals(wt.taskQueue)
                || !java.util.Objects.equals(ms.buildId, task.buildId())) {
            return null;
        }
        Mutation m = new Mutation(tx, ms);
        wt.requestId = UUID.randomUUID().toString();
        HistoryEvent started = ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED)
                .setWorkflowTaskStartedEventAttributes(WorkflowTaskStartedEventAttributes.newBuilder()
                        .setScheduledEventId(wt.scheduledEventId)
                        .setIdentity(identity)
                        .setRequestId(wt.requestId)));
        wt.startedEventId = started.getEventId();
        wt.startedMs = m.nowMs;
        List<Message> messages = Updates.deliver(ms, wt.scheduledEventId);
        ops.timer(m, ExecutionStore.TIMER_WORKFLOW_TASK_TIMEOUT, wt.scheduledEventId, null, wt.attempt,
                ms.workflowTaskTimeoutMs);
        ops.commit(m, loaded.dbVersion());
        TaskToken token = new TaskToken(ExecutionStore.TASK_WORKFLOW, ms.namespaceId, ms.workflowId, ms.runId,
                wt.scheduledEventId, wt.startedEventId, wt.attempt);
        return new WorkflowTaskStart(ms, token, wt.startedEventId, wt.scheduledMs, wt.startedMs,
                wt.sticky && ms.previousStartedEventId > 0, messages);
    }

    // Reads history after the start committed; no event is appended while the task runs. A sticky worker holds
    // the workflow in its cache, so it only gets the events after its last completed task.
    PollWorkflowTaskQueueResponse workflowTaskResponse(WorkflowTaskStart start) {
        MutableState ms = start.ms();
        long from = start.sticky() ? ms.previousStartedEventId + 1 : 1;
        List<HistoryEvent> events = db.read(tx -> store.readHistory(tx.connection(), ms.namespaceId, ms.runId, from,
                start.startedEventId()));
        return PollWorkflowTaskQueueResponse.newBuilder()
                .setTaskToken(start.token().toByteString())
                .setWorkflowExecution(Ops.execution(ms))
                .setWorkflowType(WorkflowType.newBuilder().setName(ms.workflowType))
                .setPreviousStartedEventId(ms.previousStartedEventId)
                .setStartedEventId(start.startedEventId())
                .setAttempt(start.token().attempt())
                .setHistory(History.newBuilder().addAllEvents(events))
                .setWorkflowExecutionTaskQueue(Ops.normalQueue(ms.taskQueue))
                .setScheduledTime(Timestamps.fromMillis(start.scheduledMs()))
                .setStartedTime(Timestamps.fromMillis(start.startedMs()))
                .addAllMessages(start.messages())
                .build();
    }

    public void completeWorkflowTask(TaskToken token, RespondWorkflowTaskCompletedRequest req) {
        mutate(token.namespaceId(), token.runId(), m -> {
            MutableState ms = m.ms;
            MutableState.WorkflowTaskInfo wt = requireWorkflowTask(ms, token);
            boolean closes = req.getCommandsList().stream().anyMatch(Commands::isClose);
            if (closes && (!ms.bufferedEvents.isEmpty() || Updates.hasUndelivered(ms))) {
                // Signals or updates arrived while the worker decided to close; it must see them first.
                failWorkflowTask(m, wt, WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_UNHANDLED_COMMAND,
                        Failure.newBuilder().setMessage("unhandled events or updates arrived before the workflow"
                                + " closed").build(), req.getIdentity());
                return null;
            }
            HistoryEvent completed = ops.add(m, HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
                    .setWorkflowTaskCompletedEventAttributes(WorkflowTaskCompletedEventAttributes.newBuilder()
                            .setScheduledEventId(wt.scheduledEventId)
                            .setStartedEventId(wt.startedEventId)
                            .setIdentity(req.getIdentity())
                            .setSdkMetadata(req.getSdkMetadata())
                            .setMeteringMetadata(req.getMeteringMetadata())));
            ms.previousStartedEventId = wt.startedEventId;
            ms.workflowTask = null;
            pin(ms, req);
            // A query held while this task ran is now eligible; wake a poller of the normal queue for it.
            m.wakeKeys.add(Notifier.queueKey(ms.namespaceId, ms.taskQueue, ExecutionStore.TASK_WORKFLOW));
            if (req.hasStickyAttributes() && !req.getStickyAttributes().getWorkerTaskQueue().getName().isEmpty()) {
                ms.stickyQueue = req.getStickyAttributes().getWorkerTaskQueue().getName();
                long timeout = Ops.millis(req.getStickyAttributes().getScheduleToStartTimeout());
                ms.stickyScheduleToStartMs = timeout > 0 ? timeout : DEFAULT_STICKY_SCHEDULE_TO_START_MS;
            } else {
                ms.stickyQueue = null;
            }
            Map<String, Message> messages = new LinkedHashMap<>();
            req.getMessagesList().forEach(msg -> messages.put(msg.getId(), msg));
            boolean needsTask = false;
            for (Command command : req.getCommandsList()) {
                if (!ms.isRunning()) {
                    break;
                }
                needsTask |= commands.apply(m, command, completed.getEventId(), req.getIdentity(), messages);
            }
            if (ms.isRunning()) {
                for (Message message : messages.values()) {
                    updates.process(m, message, completed.getEventId());
                }
                Updates.undeliver(ms);
                needsTask |= ops.flushBuffered(m) > 0;
                needsTask |= Updates.hasUndelivered(ms);
                if (needsTask || req.getForceCreateNewWorkflowTask()) {
                    ops.scheduleWorkflowTask(m, 1, 0);
                }
            }
            return null;
        });
    }

    // A versioned worker reports the run's behavior with each completed task: PINNED keeps the run's tasks (and
    // its activities and queries) on that build; AUTO_UPGRADE sends them to the current version.
    private static void pin(MutableState ms, RespondWorkflowTaskCompletedRequest req) {
        var options = req.getDeploymentOptions();
        if (options.getWorkerVersioningMode() != WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED
                || options.getBuildId().isEmpty()) {
            return;
        }
        ms.deploymentName = options.getDeploymentName();
        ms.versioningBehavior = req.getVersioningBehaviorValue();
        ms.stickyBuildId = options.getBuildId();
        if (req.getVersioningBehavior() == VersioningBehavior.VERSIONING_BEHAVIOR_PINNED) {
            if (ms.buildId == null) {
                ms.buildId = options.getBuildId();
            }
        } else if (req.getVersioningBehavior() == VersioningBehavior.VERSIONING_BEHAVIOR_AUTO_UPGRADE) {
            ms.buildId = null;
        }
    }

    // Safe upgrade: moves a run pinned to one version onto another, if it has not changed since its history was
    // verified there. Waiting tasks are queued again for the new version; rows for the old one turn stale.
    boolean repin(String namespaceId, String runId, String fromBuild, String toBuild, long verifiedNextEventId) {
        return mutate(namespaceId, runId, m -> {
            MutableState ms = m.ms;
            if (!ms.isRunning() || !fromBuild.equals(ms.buildId) || ms.nextEventId != verifiedNextEventId
                    || ms.workflowTaskStarted()) {
                return false;
            }
            ms.buildId = toBuild;
            MutableState.WorkflowTaskInfo wt = ms.workflowTask;
            boolean wasSticky = wt != null && wt.sticky;
            ops.resetSticky(m);
            if (wt != null && !wasSticky && wt.startedEventId == 0) {
                ops.task(m, wt.taskQueue, ExecutionStore.TASK_WORKFLOW, wt.scheduledEventId, wt.attempt, 0);
            }
            for (MutableState.ActivityInfo ai : ms.activities.values()) {
                if (ai.startedMs == 0) {
                    ops.task(m, ai.taskQueue, ExecutionStore.TASK_ACTIVITY, ai.scheduledEventId, ai.attempt, 0);
                }
            }
            return true;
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
        ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED)
                .setWorkflowTaskFailedEventAttributes(WorkflowTaskFailedEventAttributes.newBuilder()
                        .setScheduledEventId(wt.scheduledEventId)
                        .setStartedEventId(wt.startedEventId)
                        .setCause(cause)
                        .setFailure(failure)
                        .setIdentity(identity)));
        retryWorkflowTask(m, wt);
    }

    // The retry goes to the normal queue with full history: the worker that failed dropped its cached state.
    private void retryWorkflowTask(Mutation m, MutableState.WorkflowTaskInfo wt) throws SQLException {
        m.ms.workflowTask = null;
        m.ms.stickyQueue = null;
        Updates.undeliver(m.ms);
        ops.flushBuffered(m);
        ops.scheduleWorkflowTask(m, wt.attempt + 1, workflowTaskRetryDelay(wt.attempt + 1));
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

    // ---------------------------------------------------------------- activities

    // Called by matching inside the claim transaction; null when the task row is stale.
    PollActivityTaskQueueResponse recordActivityTaskStarted(Tx tx, ExecutionStore.TaskRow task, String identity,
                                                            String namespaceName) throws SQLException {
        ExecutionStore.Loaded loaded = store.load(tx, task.namespaceId(), task.runId(), true);
        if (loaded == null || !loaded.state().isRunning()) {
            return null;
        }
        MutableState ms = loaded.state();
        MutableState.ActivityInfo ai = ms.activities.get(task.scheduledEventId());
        if (ai == null || ai.attempt != task.attempt() || ai.startedMs != 0
                || !java.util.Objects.equals(ms.buildId, task.buildId())) {
            return null;
        }
        Mutation m = new Mutation(tx, ms);
        ai.startedMs = m.nowMs;
        ai.startedIdentity = identity;
        ai.requestId = UUID.randomUUID().toString();
        ai.lastHeartbeatMs = 0;
        ops.timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId,
                TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE.name(), ai.attempt, ai.startToCloseMs);
        if (ai.heartbeatTimeoutMs > 0) {
            ops.timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId,
                    TimeoutType.TIMEOUT_TYPE_HEARTBEAT.name(), ai.attempt, ai.heartbeatTimeoutMs);
        }
        ops.commit(m, loaded.dbVersion());

        ActivityTaskScheduledEventAttributes attrs = parseScheduled(ai);
        PollActivityTaskQueueResponse.Builder response = PollActivityTaskQueueResponse.newBuilder()
                .setTaskToken(new TaskToken(ExecutionStore.TASK_ACTIVITY, ms.namespaceId, ms.workflowId, ms.runId,
                        ai.scheduledEventId, 0, ai.attempt).toByteString())
                .setWorkflowNamespace(namespaceName)
                .setWorkflowType(WorkflowType.newBuilder().setName(ms.workflowType))
                .setWorkflowExecution(Ops.execution(ms))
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
        ops.timer(m, ExecutionStore.TIMER_ACTIVITY_RETRY, ai.scheduledEventId, null, ai.attempt, delayMs);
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
            delay = Ops.millis(failure.getApplicationFailureInfo().getNextRetryDelay());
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
                ops.buffer(m, started);
            }
            ops.buffer(m, close.apply(started != null ? Ops.STARTED_IS_PREVIOUS : 0));
            return;
        }
        long startedId = started != null ? ops.add(m, started).getEventId() : 0;
        ops.add(m, close.apply(startedId));
        ops.ensureWorkflowTask(m);
    }

    // ---------------------------------------------------------------- timers and outbox

    // Whether a due timer still matters for the run's current state; most timeouts are obsolete when they fire,
    // and those are deleted without locking the run.
    static boolean timerRelevant(ExecutionStore.TimerRow row, MutableState ms) {
        if (ms == null) {
            return false;
        }
        if (!ms.isRunning()) {
            return row.kind() == ExecutionStore.TIMER_CHILD_CLOSED;
        }
        return switch (row.kind()) {
            case ExecutionStore.TIMER_USER -> {
                MutableState.TimerInfo ti = ms.timers.get(row.refText());
                yield ti != null && ti.startedEventId == row.refId();
            }
            case ExecutionStore.TIMER_ACTIVITY_TIMEOUT -> {
                MutableState.ActivityInfo ai = ms.activities.get(row.refId());
                yield ai != null && (row.attempt() == 0 || ai.attempt == row.attempt());
            }
            case ExecutionStore.TIMER_ACTIVITY_RETRY -> {
                MutableState.ActivityInfo ai = ms.activities.get(row.refId());
                yield ai != null && ai.attempt == row.attempt() && ai.startedMs == 0;
            }
            case ExecutionStore.TIMER_WORKFLOW_TASK_TIMEOUT -> {
                MutableState.WorkflowTaskInfo wt = ms.workflowTask;
                yield wt != null && wt.scheduledEventId == row.refId() && wt.attempt == row.attempt();
            }
            default -> true;
        };
    }

    void fireTimer(Tx tx, ExecutionStore.TimerRow row) throws SQLException {
        ExecutionStore.Loaded loaded = store.load(tx, row.namespaceId(), row.runId(), true);
        if ((loaded == null || !loaded.state().isRunning()) && row.kind() == ExecutionStore.TIMER_CHILD_CLOSED) {
            // The parent was reset after starting the child; the reset run keeps the child and takes the result.
            ExecutionStore.CurrentExecution current = store.current(tx, row.namespaceId(), row.workflowId(), false);
            if (current != null && !current.runId().equals(row.runId())) {
                loaded = store.load(tx, row.namespaceId(), current.runId(), true);
            }
        }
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
            case ExecutionStore.TIMER_START_CHILD -> cross.startChild(m, row);
            case ExecutionStore.TIMER_CHILD_CLOSED -> cross.childClosed(m, row);
            case ExecutionStore.TIMER_SIGNAL_EXTERNAL -> cross.signalExternal(m, row);
            case ExecutionStore.TIMER_CANCEL_EXTERNAL -> cross.cancelExternal(m, row);
            case ExecutionStore.TIMER_PARENT_CLOSE_POLICY -> cross.parentClosePolicy(m, row);
            default -> false;
        };
        if (changed) {
            ops.commit(m, loaded.dbVersion());
        }
    }

    private boolean fireUserTimer(Mutation m, ExecutionStore.TimerRow row) throws SQLException {
        MutableState.TimerInfo ti = m.ms.timers.get(row.refText());
        if (ti == null || ti.startedEventId != row.refId()) {
            return false;
        }
        m.ms.timers.remove(ti.timerId);
        ops.addOrBuffer(m, HistoryEvent.newBuilder()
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
        Commands.dispatchActivity(ops, m, ai);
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
                    ops.timer(m, ExecutionStore.TIMER_ACTIVITY_TIMEOUT, ai.scheduledEventId, type.name(), ai.attempt,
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
        if (wt == null || wt.scheduledEventId != row.refId() || wt.attempt != row.attempt()) {
            return false;
        }
        if (Ops.STICKY_SCHEDULE_TO_START.equals(row.refText())) {
            // The sticky worker did not pick the task up; any worker may take it from the normal queue.
            if (!wt.sticky || wt.startedEventId != 0) {
                return false;
            }
            ops.resetSticky(m);
            return true;
        }
        if (wt.startedEventId == 0) {
            return false;
        }
        ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT)
                .setWorkflowTaskTimedOutEventAttributes(WorkflowTaskTimedOutEventAttributes.newBuilder()
                        .setScheduledEventId(wt.scheduledEventId)
                        .setStartedEventId(wt.startedEventId)
                        .setTimeoutType(TimeoutType.TIMEOUT_TYPE_START_TO_CLOSE)));
        retryWorkflowTask(m, wt);
        return true;
    }

    // A run timeout is retried like a failure when the start's retry policy allows it, as in Temporal.
    private boolean fireRunTimeout(Mutation m) throws SQLException {
        m.ms.workflowTask = null;
        ops.flushBuffered(m);
        Ops.WorkflowRetry retry = Ops.workflowRetry(m.ms, null, m.nowMs);
        String newRunId = retry.retries() ? UUID.randomUUID().toString() : null;
        var timedOut = WorkflowExecutionTimedOutEventAttributes.newBuilder()
                .setRetryState(retry.retries() || retry.state() == RetryState.RETRY_STATE_RETRY_POLICY_NOT_SET
                        ? retry.state() : RetryState.RETRY_STATE_TIMEOUT);
        if (newRunId != null) {
            timedOut.setNewExecutionRunId(newRunId);
        }
        ops.add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT)
                .setWorkflowExecutionTimedOutEventAttributes(timedOut));
        ops.close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT, newRunId != null);
        if (newRunId != null) {
            ops.startRetry(m, newRunId, retry, null);
        }
        return true;
    }

    // ---------------------------------------------------------------- reads

    // The run that retries a failed or timed-out run, or null.
    private static String retriedAs(HistoryEvent close) {
        String next = switch (close.getEventType()) {
            case EVENT_TYPE_WORKFLOW_EXECUTION_FAILED -> close.getWorkflowExecutionFailedEventAttributes()
                    .getNewExecutionRunId();
            case EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT -> close.getWorkflowExecutionTimedOutEventAttributes()
                    .getNewExecutionRunId();
            default -> "";
        };
        return next.isEmpty() ? null : next;
    }

    public GetWorkflowExecutionHistoryResponse getHistory(String namespaceId, GetWorkflowExecutionHistoryRequest req,
                                                          long deadlineMs) throws InterruptedException {
        String runId = resolveRunId(namespaceId, req.getExecution());
        boolean closeOnly = req.getHistoryEventFilterType()
                == HistoryEventFilterType.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT;
        // A wait for the workflow's outcome without a run id follows its retries to the last attempt.
        boolean followRetries = closeOnly && req.getWaitNewEvent() && req.getExecution().getRunId().isEmpty();
        return getHistory(namespaceId, req, runId, closeOnly, followRetries, deadlineMs);
    }

    private GetWorkflowExecutionHistoryResponse getHistory(String namespaceId, GetWorkflowExecutionHistoryRequest req,
            String runId, boolean closeOnly, boolean followRetries, long deadlineMs) throws InterruptedException {
        String key = Notifier.runKey(namespaceId, runId);
        long fromEventId = req.getNextPageToken().isEmpty() ? 1 : decodePageToken(req.getNextPageToken());
        while (true) {
            long seen = notifier.version(key);
            MutableState ms = loadForRead(namespaceId, runId);
            long lastEventId = ms.nextEventId - 1;
            if (closeOnly) {
                if (!ms.isRunning()) {
                    List<HistoryEvent> close = db.read(tx -> store.readHistory(tx.connection(), namespaceId, runId,
                            lastEventId, lastEventId));
                    String next = followRetries && !close.isEmpty() ? retriedAs(close.get(0)) : null;
                    if (next != null) {
                        return getHistory(namespaceId, req, next, true, true, deadlineMs);
                    }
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
            notifier.await(key, seen, Math.min(remaining, MAX_WAIT_STEP_MS));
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
        MutableState ms = loadForRead(namespaceId, resolveRunId(namespaceId, execution));
        WorkflowExecutionInfo info = Visibility.info(ms);
        DescribeWorkflowExecutionResponse.Builder response = DescribeWorkflowExecutionResponse.newBuilder()
                .setExecutionConfig(WorkflowExecutionConfig.newBuilder()
                        .setTaskQueue(Ops.normalQueue(ms.taskQueue))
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
        for (MutableState.ChildInfo ci : ms.children.values()) {
            response.addPendingChildren(PendingChildExecutionInfo.newBuilder()
                    .setWorkflowId(ci.workflowId)
                    .setRunId(ci.runId == null ? "" : ci.runId)
                    .setWorkflowTypeName(ci.workflowType)
                    .setInitiatedId(ci.initiatedEventId)
                    .setParentClosePolicy(ParentClosePolicy.forNumber(ci.parentClosePolicy)));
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

    private MutableState loadForRead(String namespaceId, String runId) {
        MutableState ms = db.read(tx -> {
            ExecutionStore.Loaded l = store.load(tx, namespaceId, runId, false);
            return l == null ? null : l.state();
        });
        if (ms == null) {
            throw Errors.notFound("workflow execution " + runId + " is not found");
        }
        return ms;
    }

    // ---------------------------------------------------------------- mutation plumbing

    @FunctionalInterface
    private interface MutationFn<T> {
        T apply(Mutation m) throws SQLException;
    }

    private <T> T mutate(String namespaceId, String runId, MutationFn<T> fn) {
        return db.inTx(tx -> mutateInTx(tx, namespaceId, runId, fn));
    }

    private <T> T mutateInTx(Tx tx, String namespaceId, String runId, MutationFn<T> fn) throws SQLException {
        ExecutionStore.Loaded loaded = store.load(tx, namespaceId, runId, true);
        if (loaded == null) {
            throw Errors.notFound("workflow execution " + runId + " is not found");
        }
        Mutation m = new Mutation(tx, loaded.state());
        T result = fn.apply(m);
        ops.commit(m, loaded.dbVersion());
        return result;
    }

    // ---------------------------------------------------------------- helpers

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

    static Map<String, Payload> payloadMap(Map<String, byte[]> raw) {
        Map<String, Payload> out = new TreeMap<>();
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
