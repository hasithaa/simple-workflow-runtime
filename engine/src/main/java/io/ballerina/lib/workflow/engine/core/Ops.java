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

import com.google.protobuf.Duration;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.ballerina.lib.workflow.engine.store.Tx;
import io.temporal.api.common.v1.Header;
import io.temporal.api.common.v1.Memo;
import io.temporal.api.common.v1.Payloads;
import io.temporal.api.common.v1.RetryPolicy;
import io.temporal.api.common.v1.SearchAttributes;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.common.v1.WorkflowType;
import io.temporal.api.enums.v1.ContinueAsNewInitiator;
import io.temporal.api.enums.v1.RetryState;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.api.enums.v1.TaskQueueKind;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.enums.v1.WorkflowTaskFailedCause;
import io.temporal.api.failure.v1.ApplicationFailureInfo;
import io.temporal.api.failure.v1.Failure;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.WorkflowExecutionCancelRequestedEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionSignaledEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionStartedEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionTerminatedEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskFailedEventAttributes;
import io.temporal.api.history.v1.WorkflowTaskScheduledEventAttributes;
import io.temporal.api.taskqueue.v1.TaskQueue;
import io.temporal.api.update.v1.Outcome;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

// Building blocks every state transition uses: events, buffering, tasks, timers, outbox rows, closing and new runs.
final class Ops {
    // Retries arrive within seconds; older ids only grow the state.
    private static final int MAX_SIGNAL_REQUEST_IDS = 1000;

    // Marks a buffered close event whose started event gets its id when the buffer is flushed.
    static final long STARTED_IS_PREVIOUS = -1;
    static final String STICKY_SCHEDULE_TO_START = "SCHEDULE_TO_START";
    static final long DEFAULT_WORKFLOW_TASK_TIMEOUT_MS = 10_000;
    static final long MAX_WORKFLOW_TASK_TIMEOUT_MS = 120_000;
    static final Failure UPDATE_FAILED_ON_CLOSE = Failure.newBuilder()
            .setMessage("Workflow Update failed because the Workflow completed before the Update completed.")
            .setApplicationFailureInfo(ApplicationFailureInfo.newBuilder()
                    .setType("AcceptedUpdateCompletedWorkflow")
                    .setNonRetryable(true))
            .build();

    final ExecutionStore store;
    private final Notifier notifier;
    private volatile HistoryEngine.TimerHint timerHint = delayMs -> { };
    // Whether the run's sticky worker runs the version its next task belongs to (set by versioning).
    private volatile java.util.function.Predicate<MutableState> stickyUsable = ms -> true;

    Ops(ExecutionStore store, Notifier notifier) {
        this.store = store;
        this.notifier = notifier;
    }

    void setStickyPolicy(java.util.function.Predicate<MutableState> policy) {
        this.stickyUsable = policy;
    }

    void setTimerHint(HistoryEngine.TimerHint hint) {
        this.timerHint = hint;
    }

    // ---------------------------------------------------------------- events

    HistoryEvent add(Mutation m, HistoryEvent.Builder event) {
        MutableState ms = m.ms;
        event.setEventId(ms.nextEventId++);
        if (!event.hasEventTime()) {
            event.setEventTime(Timestamps.fromMillis(m.nowMs));
        }
        HistoryEvent built = event.build();
        m.events.add(built);
        return built;
    }

    // Returns the appended event, or null when it was buffered behind a running workflow task.
    HistoryEvent addOrBuffer(Mutation m, HistoryEvent.Builder event) throws SQLException {
        if (m.ms.workflowTaskStarted()) {
            buffer(m, event);
            return null;
        }
        HistoryEvent added = add(m, event);
        ensureWorkflowTask(m);
        return added;
    }

    void buffer(Mutation m, HistoryEvent.Builder event) {
        event.setEventTime(Timestamps.fromMillis(m.nowMs));
        m.ms.bufferedEvents.add(event.build().toByteArray());
    }

    int flushBuffered(Mutation m) {
        MutableState ms = m.ms;
        List<byte[]> buffered = ms.bufferedEvents;
        int count = buffered.size();
        Map<Long, Long> childStarted = new HashMap<>();
        for (byte[] bytes : buffered) {
            HistoryEvent.Builder event;
            try {
                event = HistoryEvent.parseFrom(bytes).toBuilder();
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException("corrupt buffered event", e);
            }
            long previousId = ms.nextEventId - 1;
            switch (event.getEventType()) {
                case EVENT_TYPE_ACTIVITY_TASK_COMPLETED -> {
                    var a = event.getActivityTaskCompletedEventAttributesBuilder();
                    if (a.getStartedEventId() == STARTED_IS_PREVIOUS) {
                        a.setStartedEventId(previousId);
                    }
                }
                case EVENT_TYPE_ACTIVITY_TASK_FAILED -> {
                    var a = event.getActivityTaskFailedEventAttributesBuilder();
                    if (a.getStartedEventId() == STARTED_IS_PREVIOUS) {
                        a.setStartedEventId(previousId);
                    }
                }
                case EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT -> {
                    var a = event.getActivityTaskTimedOutEventAttributesBuilder();
                    if (a.getStartedEventId() == STARTED_IS_PREVIOUS) {
                        a.setStartedEventId(previousId);
                    }
                }
                case EVENT_TYPE_ACTIVITY_TASK_CANCELED -> {
                    var a = event.getActivityTaskCanceledEventAttributesBuilder();
                    if (a.getStartedEventId() == STARTED_IS_PREVIOUS) {
                        a.setStartedEventId(previousId);
                    }
                }
                case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED -> {
                    long initiated = event.getChildWorkflowExecutionStartedEventAttributes().getInitiatedEventId();
                    childStarted.put(initiated, ms.nextEventId);
                    MutableState.ChildInfo ci = ms.children.get(initiated);
                    if (ci != null && ci.startedEventId == STARTED_IS_PREVIOUS) {
                        ci.startedEventId = ms.nextEventId;
                    }
                }
                case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED -> {
                    var a = event.getChildWorkflowExecutionCompletedEventAttributesBuilder();
                    if (a.getStartedEventId() == STARTED_IS_PREVIOUS) {
                        a.setStartedEventId(childStarted.getOrDefault(a.getInitiatedEventId(), 0L));
                    }
                }
                case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED -> {
                    var a = event.getChildWorkflowExecutionFailedEventAttributesBuilder();
                    if (a.getStartedEventId() == STARTED_IS_PREVIOUS) {
                        a.setStartedEventId(childStarted.getOrDefault(a.getInitiatedEventId(), 0L));
                    }
                }
                case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED -> {
                    var a = event.getChildWorkflowExecutionCanceledEventAttributesBuilder();
                    if (a.getStartedEventId() == STARTED_IS_PREVIOUS) {
                        a.setStartedEventId(childStarted.getOrDefault(a.getInitiatedEventId(), 0L));
                    }
                }
                case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT -> {
                    var a = event.getChildWorkflowExecutionTimedOutEventAttributesBuilder();
                    if (a.getStartedEventId() == STARTED_IS_PREVIOUS) {
                        a.setStartedEventId(childStarted.getOrDefault(a.getInitiatedEventId(), 0L));
                    }
                }
                case EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED -> {
                    var a = event.getChildWorkflowExecutionTerminatedEventAttributesBuilder();
                    if (a.getStartedEventId() == STARTED_IS_PREVIOUS) {
                        a.setStartedEventId(childStarted.getOrDefault(a.getInitiatedEventId(), 0L));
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

    // ---------------------------------------------------------------- tasks and timers

    // Goes to the sticky queue of the worker that ran the last task, with a timeout back to the normal queue.
    void scheduleWorkflowTask(Mutation m, int attempt, long delayMs) throws SQLException {
        MutableState ms = m.ms;
        boolean sticky = ms.stickyQueue != null && stickyUsable.test(ms);
        TaskQueue queue = sticky
                ? TaskQueue.newBuilder().setName(ms.stickyQueue).setKind(TaskQueueKind.TASK_QUEUE_KIND_STICKY)
                        .setNormalName(ms.taskQueue).build()
                : normalQueue(ms.taskQueue);
        HistoryEvent scheduled = add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
                .setWorkflowTaskScheduledEventAttributes(WorkflowTaskScheduledEventAttributes.newBuilder()
                        .setTaskQueue(queue)
                        .setStartToCloseTimeout(Durations.fromMillis(ms.workflowTaskTimeoutMs))
                        .setAttempt(attempt)));
        MutableState.WorkflowTaskInfo wt = new MutableState.WorkflowTaskInfo();
        wt.scheduledEventId = scheduled.getEventId();
        wt.attempt = attempt;
        wt.taskQueue = queue.getName();
        wt.sticky = sticky;
        wt.scheduledMs = m.nowMs + Math.max(0, delayMs);
        ms.workflowTask = wt;
        task(m, wt.taskQueue, ExecutionStore.TASK_WORKFLOW, wt.scheduledEventId, attempt, delayMs);
        if (sticky) {
            timer(m, ExecutionStore.TIMER_WORKFLOW_TASK_TIMEOUT, wt.scheduledEventId, STICKY_SCHEDULE_TO_START,
                    attempt, Math.max(0, delayMs) + ms.stickyScheduleToStartMs);
        }
    }

    void ensureWorkflowTask(Mutation m) throws SQLException {
        if (m.ms.isRunning() && m.ms.workflowTask == null) {
            scheduleWorkflowTask(m, 1, 0);
        }
    }

    // Stops using the sticky queue; a task waiting there is re-queued on the normal queue with full history.
    void resetSticky(Mutation m) throws SQLException {
        MutableState ms = m.ms;
        ms.stickyQueue = null;
        MutableState.WorkflowTaskInfo wt = ms.workflowTask;
        if (wt != null && wt.sticky && wt.startedEventId == 0) {
            // A dead worker's sticky queue is never polled again, so its row would stay until retention.
            store.deleteTask(m.tx, ms.namespaceId, wt.taskQueue, ExecutionStore.TASK_WORKFLOW, ms.runId,
                    wt.scheduledEventId);
            wt.sticky = false;
            wt.taskQueue = ms.taskQueue;
            task(m, ms.taskQueue, ExecutionStore.TASK_WORKFLOW, wt.scheduledEventId, wt.attempt, 0);
        }
    }

    void task(Mutation m, String queue, int kind, long scheduledEventId, int attempt, long delayMs)
            throws SQLException {
        store.insertTask(m.tx, m.ms.namespaceId, queue, kind, m.ms.workflowId, m.ms.runId, scheduledEventId, attempt,
                m.ms.buildId, delayMs);
        m.wakeKeys.add(Notifier.queueKey(m.ms.namespaceId, queue, kind));
        if (delayMs > 0) {
            m.earliestTimerMs = Math.min(m.earliestTimerMs, delayMs);
        }
    }

    void timer(Mutation m, int kind, long refId, String refText, int attempt, long delayMs) throws SQLException {
        store.insertTimer(m.tx, m.ms, kind, refId, refText, attempt, delayMs);
        m.earliestTimerMs = Math.min(m.earliestTimerMs, Math.max(0, delayMs));
    }

    // An effect on another execution, applied by the timer processor in its own transaction.
    void outbox(Mutation m, String namespaceId, String workflowId, String runId, int kind, long refId, String refText)
            throws SQLException {
        store.insertTimer(m.tx, namespaceId, workflowId, runId, kind, refId, refText, 0, 0);
        m.earliestTimerMs = 0;
    }

    // ---------------------------------------------------------------- lifecycle

    void close(Mutation m, WorkflowExecutionStatus status) throws SQLException {
        close(m, status, status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW);
    }

    // continues: a new run of the workflow follows (continue-as-new or a retry), so a parent hears only of the last.
    void close(Mutation m, WorkflowExecutionStatus status, boolean continues) throws SQLException {
        MutableState ms = m.ms;
        ms.status = status.getNumber();
        ms.closeMs = m.nowMs;
        ms.workflowTask = null;
        ms.activities.clear();
        ms.timers.clear();
        ms.bufferedEvents.clear();
        m.closed = true;
        byte[] failed = Outcome.newBuilder().setFailure(UPDATE_FAILED_ON_CLOSE).build().toByteArray();
        for (MutableState.UpdateInfo u : ms.updates.values()) {
            if (u.state != MutableState.UpdateInfo.COMPLETED) {
                u.state = MutableState.UpdateInfo.COMPLETED;
                u.outcome = failed;
            }
        }
        for (MutableState.ChildInfo ci : ms.children.values()) {
            if (ci.runId != null && ci.parentClosePolicy != ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON_VALUE) {
                outbox(m, ci.namespaceId, ci.workflowId, ci.runId, ExecutionStore.TIMER_PARENT_CLOSE_POLICY,
                        ci.parentClosePolicy, ms.runId);
            }
        }
        ms.children.clear();
        ms.externalSignals.clear();
        ms.externalCancels.clear();
        if (ms.parentRunId != null && !continues) {
            outbox(m, ms.parentNamespaceId, ms.parentWorkflowId, ms.parentRunId, ExecutionStore.TIMER_CHILD_CLOSED,
                    ms.parentInitiatedEventId, ms.namespaceId + "|" + ms.runId);
        }
    }

    void terminate(Mutation m, String reason, Payloads details, String identity) throws SQLException {
        MutableState ms = m.ms;
        MutableState.WorkflowTaskInfo wt = ms.workflowTask;
        if (wt != null && wt.startedEventId != 0) {
            add(m, HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED)
                    .setWorkflowTaskFailedEventAttributes(WorkflowTaskFailedEventAttributes.newBuilder()
                            .setScheduledEventId(wt.scheduledEventId)
                            .setStartedEventId(wt.startedEventId)
                            .setCause(WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND)
                            .setIdentity(identity)));
        }
        ms.workflowTask = null;
        flushBuffered(m);
        WorkflowExecutionTerminatedEventAttributes.Builder attrs = WorkflowExecutionTerminatedEventAttributes
                .newBuilder()
                .setReason(reason)
                .setIdentity(identity);
        if (details != null) {
            attrs.setDetails(details);
        }
        add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED)
                .setWorkflowExecutionTerminatedEventAttributes(attrs));
        close(m, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED);
    }

    void requestCancel(Mutation m, String cause, String identity, long externalInitiatedEventId,
                       WorkflowExecution external) throws SQLException {
        if (m.ms.cancelRequested) {
            return;
        }
        m.ms.cancelRequested = true;
        WorkflowExecutionCancelRequestedEventAttributes.Builder attrs = WorkflowExecutionCancelRequestedEventAttributes
                .newBuilder()
                .setCause(cause)
                .setIdentity(identity)
                .setExternalInitiatedEventId(externalInitiatedEventId);
        if (external != null) {
            attrs.setExternalWorkflowExecution(external);
        }
        addOrBuffer(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED)
                .setWorkflowExecutionCancelRequestedEventAttributes(attrs));
    }

    // Records a signal's request id; false if this run already applied a signal with it (a client retry).
    static boolean firstSignal(MutableState ms, String requestId) {
        if (requestId == null || requestId.isEmpty()) {
            return true;
        }
        if (!ms.signalRequestIds.add(requestId)) {
            return false;
        }
        while (ms.signalRequestIds.size() > MAX_SIGNAL_REQUEST_IDS) {
            ms.signalRequestIds.remove(ms.signalRequestIds.iterator().next());
        }
        return true;
    }

    void signal(Mutation m, String name, Payloads input, String identity, Header header, WorkflowExecution external)
            throws SQLException {
        WorkflowExecutionSignaledEventAttributes.Builder attrs = WorkflowExecutionSignaledEventAttributes.newBuilder()
                .setSignalName(name)
                .setInput(input)
                .setIdentity(identity)
                .setHeader(header);
        if (external != null) {
            attrs.setExternalWorkflowExecution(external);
        }
        addOrBuffer(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
                .setWorkflowExecutionSignaledEventAttributes(attrs));
    }

    // What the start's retry policy says about a failed or timed-out run (failure is null for a timeout).
    record WorkflowRetry(RetryState state, long delayMs) {
        boolean retries() {
            return state == RetryState.RETRY_STATE_IN_PROGRESS;
        }
    }

    // Temporal's rules: no policy, a non-retryable failure, the last attempt, or a backoff past the execution
    // expiration ends the workflow; otherwise the next attempt starts after the backoff.
    static WorkflowRetry workflowRetry(MutableState ms, Failure failure, long nowMs) {
        if (ms.retryPolicy == null) {
            return new WorkflowRetry(RetryState.RETRY_STATE_RETRY_POLICY_NOT_SET, 0);
        }
        RetryPolicy policy;
        try {
            policy = RetryPolicy.parseFrom(ms.retryPolicy);
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            throw new IllegalStateException("unreadable retry policy of run " + ms.runId, e);
        }
        if (failure != null && failure.hasApplicationFailureInfo()) {
            var info = failure.getApplicationFailureInfo();
            if (info.getNonRetryable() || policy.getNonRetryableErrorTypesList().contains(info.getType())) {
                return new WorkflowRetry(RetryState.RETRY_STATE_NON_RETRYABLE_FAILURE, 0);
            }
        }
        if (policy.getMaximumAttempts() > 0 && ms.attempt >= policy.getMaximumAttempts()) {
            return new WorkflowRetry(RetryState.RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED, 0);
        }
        long initial = policy.hasInitialInterval() ? millis(policy.getInitialInterval()) : 1000;
        double coefficient = policy.getBackoffCoefficient() > 0 ? policy.getBackoffCoefficient() : 2.0;
        long maximum = policy.hasMaximumInterval() ? millis(policy.getMaximumInterval()) : 100 * initial;
        long delay = (long) Math.min(maximum, initial * Math.pow(coefficient, ms.attempt - 1));
        if (failure != null && failure.hasApplicationFailureInfo()
                && failure.getApplicationFailureInfo().hasNextRetryDelay()) {
            delay = millis(failure.getApplicationFailureInfo().getNextRetryDelay());
        }
        if (ms.executionExpirationMs > 0 && nowMs + delay >= ms.executionExpirationMs) {
            return new WorkflowRetry(RetryState.RETRY_STATE_TIMEOUT, 0);
        }
        return new WorkflowRetry(RetryState.RETRY_STATE_IN_PROGRESS, delay);
    }

    // Starts the next attempt as newRunId, from the closed run's start event; the caller closed the run.
    void startRetry(Mutation m, String newRunId, WorkflowRetry retry, Failure failure) throws SQLException {
        MutableState ms = m.ms;
        var started = store.readHistory(m.tx.connection(), ms.namespaceId, ms.runId, 1, 1).get(0)
                .getWorkflowExecutionStartedEventAttributes();
        NewRun r = new NewRun();
        r.namespaceId = ms.namespaceId;
        r.namespaceName = ms.namespaceName;
        r.workflowId = ms.workflowId;
        r.runId = newRunId;
        r.firstRunId = ms.firstRunId;
        r.continuedFromRunId = ms.runId;
        r.initiator = ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_RETRY;
        r.workflowType = started.getWorkflowType();
        r.taskQueue = ms.taskQueue;
        r.input = started.getInput();
        r.executionTimeout = started.getWorkflowExecutionTimeout();
        r.runTimeout = started.getWorkflowRunTimeout();
        r.taskTimeout = started.getWorkflowTaskTimeout();
        r.executionExpirationMs = ms.executionExpirationMs;
        r.startDelayMs = retry.delayMs();
        r.identity = started.getIdentity();
        r.header = started.getHeader();
        r.memo = Memo.newBuilder().putAllFields(HistoryEngine.payloadMap(ms.memo)).build();
        r.searchAttributes = SearchAttributes.newBuilder()
                .putAllIndexedFields(HistoryEngine.payloadMap(ms.searchAttributes)).build();
        r.retryPolicy = started.getRetryPolicy();
        r.attempt = ms.attempt + 1;
        r.continuedFailure = failure;
        r.buildId = ms.buildId;
        r.deploymentName = ms.deploymentName;
        r.parentNamespaceId = ms.parentNamespaceId;
        r.parentNamespaceName = ms.parentNamespaceName;
        r.parentWorkflowId = ms.parentWorkflowId;
        r.parentRunId = ms.parentRunId;
        r.parentInitiatedEventId = ms.parentInitiatedEventId;
        r.rootWorkflowId = ms.rootWorkflowId;
        r.rootRunId = ms.rootRunId;
        Mutation next = createRun(m.tx, r, null);
        store.replaceCurrent(m.tx, next.ms, null);
    }

    // Everything a new run needs; start, signal-with-start, continue-as-new and child start fill it.
    static final class NewRun {
        String namespaceId;
        String namespaceName;
        String workflowId;
        String runId;
        String firstRunId;
        String continuedFromRunId;
        WorkflowType workflowType;
        String taskQueue;
        Payloads input = Payloads.getDefaultInstance();
        Duration executionTimeout = Duration.getDefaultInstance();
        Duration runTimeout = Duration.getDefaultInstance();
        Duration taskTimeout = Duration.getDefaultInstance();
        long executionExpirationMs;
        long startDelayMs;
        String identity = "";
        Header header = Header.getDefaultInstance();
        Memo memo = Memo.getDefaultInstance();
        SearchAttributes searchAttributes = SearchAttributes.getDefaultInstance();
        RetryPolicy retryPolicy;
        int attempt = 1;
        // A child on its parent's task queue starts pinned to the parent's version.
        String buildId;
        String deploymentName;
        ContinueAsNewInitiator initiator;
        Failure continuedFailure;
        Payloads lastCompletionResult;
        String parentNamespaceId;
        String parentNamespaceName;
        String parentWorkflowId;
        String parentRunId;
        long parentInitiatedEventId;
        String rootWorkflowId;
        String rootRunId;
    }

    @FunctionalInterface
    interface MutationHook {
        void apply(Mutation m) throws SQLException;
    }

    // Inserts a new run (execution row and history); the caller owns the current-execution row.
    Mutation createRun(Tx tx, NewRun r, MutationHook beforeFirstTask) throws SQLException {
        MutableState ms = new MutableState();
        ms.namespaceId = r.namespaceId;
        ms.namespaceName = r.namespaceName;
        ms.workflowId = r.workflowId;
        ms.runId = r.runId != null ? r.runId : UUID.randomUUID().toString();
        ms.firstRunId = r.firstRunId != null ? r.firstRunId : ms.runId;
        ms.workflowType = r.workflowType.getName();
        ms.taskQueue = r.taskQueue;
        ms.startMs = System.currentTimeMillis();
        ms.executionTimeoutMs = millis(r.executionTimeout);
        ms.executionExpirationMs = r.executionExpirationMs > 0 ? r.executionExpirationMs
                : ms.executionTimeoutMs > 0 ? ms.startMs + ms.executionTimeoutMs : 0;
        ms.runTimeoutMs = millis(r.runTimeout);
        if (ms.executionExpirationMs > 0) {
            long remaining = Math.max(1, ms.executionExpirationMs - ms.startMs);
            ms.runTimeoutMs = ms.runTimeoutMs <= 0 ? remaining : Math.min(ms.runTimeoutMs, remaining);
        }
        long taskTimeout = millis(r.taskTimeout);
        ms.workflowTaskTimeoutMs = taskTimeout <= 0 ? DEFAULT_WORKFLOW_TASK_TIMEOUT_MS
                : Math.min(taskTimeout, MAX_WORKFLOW_TASK_TIMEOUT_MS);
        ms.parentNamespaceId = r.parentNamespaceId;
        ms.parentNamespaceName = r.parentNamespaceName;
        ms.parentWorkflowId = r.parentWorkflowId;
        ms.parentRunId = r.parentRunId;
        ms.parentInitiatedEventId = r.parentInitiatedEventId;
        ms.rootWorkflowId = r.rootWorkflowId;
        ms.rootRunId = r.rootRunId;
        ms.buildId = r.buildId;
        ms.deploymentName = r.deploymentName;
        ms.attempt = r.attempt;
        ms.retryPolicy = r.retryPolicy == null ? null : r.retryPolicy.toByteArray();
        SearchAttributeIndex.upsert(ms, r.searchAttributes.getIndexedFieldsMap());
        r.memo.getFieldsMap().forEach((k, v) -> ms.memo.put(k, v.toByteArray()));

        Mutation m = new Mutation(tx, ms);
        WorkflowExecutionStartedEventAttributes.Builder started = WorkflowExecutionStartedEventAttributes.newBuilder()
                .setWorkflowType(r.workflowType)
                .setTaskQueue(normalQueue(ms.taskQueue))
                .setInput(r.input)
                .setWorkflowExecutionTimeout(r.executionTimeout)
                .setWorkflowRunTimeout(Durations.fromMillis(ms.runTimeoutMs))
                .setWorkflowTaskTimeout(Durations.fromMillis(ms.workflowTaskTimeoutMs))
                .setOriginalExecutionRunId(ms.runId)
                .setFirstExecutionRunId(ms.firstRunId)
                .setIdentity(r.identity)
                .setAttempt(r.attempt)
                .setHeader(r.header)
                .setMemo(r.memo)
                .setSearchAttributes(r.searchAttributes)
                .setWorkflowId(ms.workflowId);
        if (r.retryPolicy != null) {
            started.setRetryPolicy(r.retryPolicy);
        }
        if (r.startDelayMs > 0) {
            started.setFirstWorkflowTaskBackoff(Durations.fromMillis(r.startDelayMs));
        }
        if (ms.executionExpirationMs > 0) {
            started.setWorkflowExecutionExpirationTime(Timestamps.fromMillis(ms.executionExpirationMs));
        }
        if (r.continuedFromRunId != null) {
            started.setContinuedExecutionRunId(r.continuedFromRunId);
            started.setInitiator(r.initiator != null ? r.initiator
                    : ContinueAsNewInitiator.CONTINUE_AS_NEW_INITIATOR_WORKFLOW);
        }
        if (r.continuedFailure != null) {
            started.setContinuedFailure(r.continuedFailure);
        }
        if (r.lastCompletionResult != null) {
            started.setLastCompletionResult(r.lastCompletionResult);
        }
        if (r.parentRunId != null) {
            started.setParentWorkflowNamespace(r.parentNamespaceName)
                    .setParentWorkflowNamespaceId(r.parentNamespaceId)
                    .setParentWorkflowExecution(WorkflowExecution.newBuilder()
                            .setWorkflowId(r.parentWorkflowId).setRunId(r.parentRunId))
                    .setParentInitiatedEventId(r.parentInitiatedEventId);
        }
        if (r.rootRunId != null) {
            started.setRootWorkflowExecution(WorkflowExecution.newBuilder()
                    .setWorkflowId(r.rootWorkflowId).setRunId(r.rootRunId));
        }
        add(m, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
                .setWorkflowExecutionStartedEventAttributes(started));
        if (beforeFirstTask != null) {
            beforeFirstTask.apply(m);
        }
        scheduleWorkflowTask(m, 1, r.startDelayMs);
        if (ms.runTimeoutMs > 0) {
            timer(m, ExecutionStore.TIMER_WORKFLOW_RUN_TIMEOUT, 0, null, 0, ms.runTimeoutMs);
        }
        store.insert(tx, ms);
        store.appendHistory(tx, ms.namespaceId, ms.runId, m.events);
        if (!ms.searchAttributes.isEmpty()) {
            SearchAttributeIndex.reindex(tx, ms);
        }
        afterCommit(m);
        return m;
    }

    // ---------------------------------------------------------------- commit

    void commit(Mutation m, long dbVersion) throws SQLException {
        store.appendHistory(m.tx, m.ms.namespaceId, m.ms.runId, m.events);
        store.update(m.tx, m.ms, dbVersion);
        if (m.searchAttributesChanged) {
            SearchAttributeIndex.reindex(m.tx, m.ms);
        }
        if (m.closed) {
            store.updateCurrentStatus(m.tx, m.ms);
        }
        afterCommit(m);
    }

    void afterCommit(Mutation m) {
        String runKey = Notifier.runKey(m.ms.namespaceId, m.ms.runId);
        List<String> keys = new ArrayList<>(m.wakeKeys);
        long timerMs = m.earliestTimerMs;
        HistoryEngine.TimerHint hint = timerHint;
        m.tx.publish(runKey);
        keys.forEach(m.tx::publish);
        if (timerMs == 0) {
            // Outbox rows are due at once; other engines' timer processors may take them.
            m.tx.publish(Notifier.TIMERS_KEY);
        }
        if (timerMs != Long.MAX_VALUE) {
            m.tx.afterCommit(() -> hint.timerAdded(timerMs));
        }
    }

    // ---------------------------------------------------------------- helpers

    static TaskQueue normalQueue(String name) {
        return TaskQueue.newBuilder().setName(name).setKind(TaskQueueKind.TASK_QUEUE_KIND_NORMAL).build();
    }

    static WorkflowExecution execution(MutableState ms) {
        return WorkflowExecution.newBuilder().setWorkflowId(ms.workflowId).setRunId(ms.runId).build();
    }

    static long millis(Duration duration) {
        return duration == null ? 0 : Durations.toMillis(duration);
    }
}
