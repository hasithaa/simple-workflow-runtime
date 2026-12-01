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

import com.google.protobuf.InvalidProtocolBufferException;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.common.v1.WorkflowType;
import io.temporal.api.enums.v1.CancelExternalWorkflowExecutionFailedCause;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.api.enums.v1.SignalExternalWorkflowExecutionFailedCause;
import io.temporal.api.enums.v1.StartChildWorkflowExecutionFailedCause;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.enums.v1.WorkflowIdReusePolicy;
import io.temporal.api.history.v1.ChildWorkflowExecutionCanceledEventAttributes;
import io.temporal.api.history.v1.ChildWorkflowExecutionCompletedEventAttributes;
import io.temporal.api.history.v1.ChildWorkflowExecutionFailedEventAttributes;
import io.temporal.api.history.v1.ChildWorkflowExecutionStartedEventAttributes;
import io.temporal.api.history.v1.ChildWorkflowExecutionTerminatedEventAttributes;
import io.temporal.api.history.v1.ChildWorkflowExecutionTimedOutEventAttributes;
import io.temporal.api.history.v1.ExternalWorkflowExecutionCancelRequestedEventAttributes;
import io.temporal.api.history.v1.ExternalWorkflowExecutionSignaledEventAttributes;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.RequestCancelExternalWorkflowExecutionFailedEventAttributes;
import io.temporal.api.history.v1.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes;
import io.temporal.api.history.v1.SignalExternalWorkflowExecutionFailedEventAttributes;
import io.temporal.api.history.v1.SignalExternalWorkflowExecutionInitiatedEventAttributes;
import io.temporal.api.history.v1.StartChildWorkflowExecutionFailedEventAttributes;
import io.temporal.api.history.v1.StartChildWorkflowExecutionInitiatedEventAttributes;

import java.sql.SQLException;
import java.util.List;

// Applies outbox rows: effects of one execution on another, each in the timer processor's own transaction.
// control is deprecated in the API but older SDKs still send it, so it is passed through.
@SuppressWarnings("deprecation")
final class CrossExecution {
    private final Ops ops;
    private final ExecutionStore store;

    CrossExecution(Ops ops) {
        this.ops = ops;
        this.store = ops.store;
    }

    boolean startChild(Mutation parent, ExecutionStore.TimerRow row) throws SQLException {
        MutableState ms = parent.ms;
        MutableState.ChildInfo ci = ms.children.get(row.refId());
        if (ci == null || ci.runId != null) {
            return false;
        }
        StartChildWorkflowExecutionInitiatedEventAttributes attrs = parse(ci.attributes);
        ExecutionStore.CurrentExecution current = store.current(parent.tx, ci.namespaceId, ci.workflowId, true);
        if (current != null && !reusable(current.status(), attrs.getWorkflowIdReusePolicy())) {
            ms.children.remove(ci.initiatedEventId);
            ops.addOrBuffer(parent, HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED)
                    .setStartChildWorkflowExecutionFailedEventAttributes(
                            StartChildWorkflowExecutionFailedEventAttributes.newBuilder()
                                    .setNamespace(ci.namespaceName)
                                    .setNamespaceId(ci.namespaceId)
                                    .setWorkflowId(ci.workflowId)
                                    .setWorkflowType(attrs.getWorkflowType())
                                    .setCause(StartChildWorkflowExecutionFailedCause
                                            .START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS)
                                    .setControl(attrs.getControl())
                                    .setInitiatedEventId(ci.initiatedEventId)
                                    .setWorkflowTaskCompletedEventId(attrs.getWorkflowTaskCompletedEventId())));
            return true;
        }
        Ops.NewRun r = new Ops.NewRun();
        r.namespaceId = ci.namespaceId;
        r.namespaceName = ci.namespaceName;
        r.workflowId = ci.workflowId;
        r.workflowType = attrs.getWorkflowType();
        r.taskQueue = attrs.getTaskQueue().getName().isEmpty() ? ms.taskQueue : attrs.getTaskQueue().getName();
        r.input = attrs.getInput();
        r.executionTimeout = attrs.getWorkflowExecutionTimeout();
        r.runTimeout = attrs.getWorkflowRunTimeout();
        r.taskTimeout = attrs.getWorkflowTaskTimeout();
        r.header = attrs.getHeader();
        r.memo = attrs.getMemo();
        r.searchAttributes = attrs.getSearchAttributes();
        if (attrs.hasRetryPolicy()) {
            r.retryPolicy = attrs.getRetryPolicy();
        }
        r.parentNamespaceId = ms.namespaceId;
        r.parentNamespaceName = ms.namespaceName;
        r.parentWorkflowId = ms.workflowId;
        r.parentRunId = ms.runId;
        r.parentInitiatedEventId = ci.initiatedEventId;
        if (ms.buildId != null && r.taskQueue.equals(ms.taskQueue)) {
            r.buildId = ms.buildId;
            r.deploymentName = ms.deploymentName;
        }
        r.rootWorkflowId = ms.rootRunId != null ? ms.rootWorkflowId : ms.workflowId;
        r.rootRunId = ms.rootRunId != null ? ms.rootRunId : ms.runId;
        Mutation child = ops.createRun(parent.tx, r, null);
        if (current == null) {
            store.insertCurrent(parent.tx, child.ms, null);
        } else {
            store.replaceCurrent(parent.tx, child.ms, null);
        }
        ci.runId = child.ms.runId;
        HistoryEvent started = ops.addOrBuffer(parent, HistoryEvent.newBuilder()
                .setEventType(EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED)
                .setChildWorkflowExecutionStartedEventAttributes(ChildWorkflowExecutionStartedEventAttributes
                        .newBuilder()
                        .setNamespace(ci.namespaceName)
                        .setNamespaceId(ci.namespaceId)
                        .setInitiatedEventId(ci.initiatedEventId)
                        .setWorkflowExecution(Ops.execution(child.ms))
                        .setWorkflowType(attrs.getWorkflowType())
                        .setHeader(attrs.getHeader())));
        ci.startedEventId = started != null ? started.getEventId() : Ops.STARTED_IS_PREVIOUS;
        return true;
    }

    private static boolean reusable(int status, WorkflowIdReusePolicy policy) {
        if (status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE
                || policy == WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE) {
            return false;
        }
        return policy != WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY
                || status != WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED_VALUE;
    }

    boolean childClosed(Mutation parent, ExecutionStore.TimerRow row) throws SQLException {
        MutableState ms = parent.ms;
        MutableState.ChildInfo ci = ms.children.get(row.refId());
        if (ci == null) {
            return false;
        }
        String[] ref = row.refText().split("\\|", 2);
        ExecutionStore.Loaded child = store.load(parent.tx, ref[0], ref[1], false);
        if (child == null || !child.state().workflowId.equals(ci.workflowId)) {
            return false;
        }
        long lastId = child.state().nextEventId - 1;
        List<HistoryEvent> last = store.readHistory(parent.tx.connection(), ref[0], ref[1], lastId, lastId);
        if (last.isEmpty()) {
            return false;
        }
        HistoryEvent close = last.get(0);
        WorkflowExecution execution = WorkflowExecution.newBuilder()
                .setWorkflowId(ci.workflowId).setRunId(ref[1]).build();
        WorkflowType type = WorkflowType.newBuilder().setName(ci.workflowType).build();
        HistoryEvent.Builder event = HistoryEvent.newBuilder();
        switch (close.getEventType()) {
            case EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED -> event
                    .setEventType(EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED)
                    .setChildWorkflowExecutionCompletedEventAttributes(ChildWorkflowExecutionCompletedEventAttributes
                            .newBuilder()
                            .setResult(close.getWorkflowExecutionCompletedEventAttributes().getResult())
                            .setNamespace(ci.namespaceName).setNamespaceId(ci.namespaceId)
                            .setWorkflowExecution(execution).setWorkflowType(type)
                            .setInitiatedEventId(ci.initiatedEventId).setStartedEventId(ci.startedEventId));
            case EVENT_TYPE_WORKFLOW_EXECUTION_FAILED -> event
                    .setEventType(EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_FAILED)
                    .setChildWorkflowExecutionFailedEventAttributes(ChildWorkflowExecutionFailedEventAttributes
                            .newBuilder()
                            .setFailure(close.getWorkflowExecutionFailedEventAttributes().getFailure())
                            .setRetryState(close.getWorkflowExecutionFailedEventAttributes().getRetryState())
                            .setNamespace(ci.namespaceName).setNamespaceId(ci.namespaceId)
                            .setWorkflowExecution(execution).setWorkflowType(type)
                            .setInitiatedEventId(ci.initiatedEventId).setStartedEventId(ci.startedEventId));
            case EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED -> event
                    .setEventType(EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_CANCELED)
                    .setChildWorkflowExecutionCanceledEventAttributes(ChildWorkflowExecutionCanceledEventAttributes
                            .newBuilder()
                            .setDetails(close.getWorkflowExecutionCanceledEventAttributes().getDetails())
                            .setNamespace(ci.namespaceName).setNamespaceId(ci.namespaceId)
                            .setWorkflowExecution(execution).setWorkflowType(type)
                            .setInitiatedEventId(ci.initiatedEventId).setStartedEventId(ci.startedEventId));
            case EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT -> event
                    .setEventType(EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TIMED_OUT)
                    .setChildWorkflowExecutionTimedOutEventAttributes(ChildWorkflowExecutionTimedOutEventAttributes
                            .newBuilder()
                            .setRetryState(close.getWorkflowExecutionTimedOutEventAttributes().getRetryState())
                            .setNamespace(ci.namespaceName).setNamespaceId(ci.namespaceId)
                            .setWorkflowExecution(execution).setWorkflowType(type)
                            .setInitiatedEventId(ci.initiatedEventId).setStartedEventId(ci.startedEventId));
            case EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED -> event
                    .setEventType(EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_TERMINATED)
                    .setChildWorkflowExecutionTerminatedEventAttributes(
                            ChildWorkflowExecutionTerminatedEventAttributes.newBuilder()
                                    .setNamespace(ci.namespaceName).setNamespaceId(ci.namespaceId)
                                    .setWorkflowExecution(execution).setWorkflowType(type)
                                    .setInitiatedEventId(ci.initiatedEventId).setStartedEventId(ci.startedEventId));
            default -> {
                return false;
            }
        }
        ms.children.remove(ci.initiatedEventId);
        ops.addOrBuffer(parent, event);
        return true;
    }

    boolean signalExternal(Mutation source, ExecutionStore.TimerRow row) throws SQLException {
        MutableState ms = source.ms;
        MutableState.ExternalInfo ei = ms.externalSignals.remove(row.refId());
        if (ei == null) {
            return false;
        }
        SignalExternalWorkflowExecutionInitiatedEventAttributes attrs;
        try {
            attrs = SignalExternalWorkflowExecutionInitiatedEventAttributes.parseFrom(ei.attributes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt external signal", e);
        }
        WorkflowExecution target = resolve(source, ei.namespaceId, attrs.getWorkflowExecution());
        boolean delivered = false;
        if (target != null) {
            WorkflowExecution from = Ops.execution(ms);
            if (ei.namespaceId.equals(ms.namespaceId) && target.getRunId().equals(ms.runId)) {
                ops.signal(source, attrs.getSignalName(), attrs.getInput(), "", attrs.getHeader(), from);
                delivered = true;
            } else {
                ExecutionStore.Loaded t = store.load(source.tx, ei.namespaceId, target.getRunId(), true);
                if (t != null && t.state().isRunning()
                        && (!attrs.getChildWorkflowOnly() || ms.runId.equals(t.state().parentRunId))) {
                    Mutation tm = new Mutation(source.tx, t.state());
                    ops.signal(tm, attrs.getSignalName(), attrs.getInput(), "", attrs.getHeader(), from);
                    ops.commit(tm, t.dbVersion());
                    delivered = true;
                }
            }
        }
        WorkflowExecution reported = target != null ? target : attrs.getWorkflowExecution();
        if (delivered) {
            ops.addOrBuffer(source, HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED)
                    .setExternalWorkflowExecutionSignaledEventAttributes(
                            ExternalWorkflowExecutionSignaledEventAttributes.newBuilder()
                                    .setInitiatedEventId(ei.initiatedEventId)
                                    .setNamespace(ei.namespaceName).setNamespaceId(ei.namespaceId)
                                    .setWorkflowExecution(reported)
                                    .setControl(attrs.getControl())));
        } else {
            ops.addOrBuffer(source, HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED)
                    .setSignalExternalWorkflowExecutionFailedEventAttributes(
                            SignalExternalWorkflowExecutionFailedEventAttributes.newBuilder()
                                    .setCause(SignalExternalWorkflowExecutionFailedCause
                                            .SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
                                    .setWorkflowTaskCompletedEventId(attrs.getWorkflowTaskCompletedEventId())
                                    .setNamespace(ei.namespaceName).setNamespaceId(ei.namespaceId)
                                    .setWorkflowExecution(reported)
                                    .setInitiatedEventId(ei.initiatedEventId)
                                    .setControl(attrs.getControl())));
        }
        return true;
    }

    boolean cancelExternal(Mutation source, ExecutionStore.TimerRow row) throws SQLException {
        MutableState ms = source.ms;
        MutableState.ExternalInfo ei = ms.externalCancels.remove(row.refId());
        if (ei == null) {
            return false;
        }
        RequestCancelExternalWorkflowExecutionInitiatedEventAttributes attrs;
        try {
            attrs = RequestCancelExternalWorkflowExecutionInitiatedEventAttributes.parseFrom(ei.attributes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt external cancel", e);
        }
        WorkflowExecution target = resolve(source, ei.namespaceId, attrs.getWorkflowExecution());
        boolean delivered = false;
        if (target != null) {
            WorkflowExecution from = Ops.execution(ms);
            if (ei.namespaceId.equals(ms.namespaceId) && target.getRunId().equals(ms.runId)) {
                ops.requestCancel(source, attrs.getReason(), "", ei.initiatedEventId, from);
                delivered = true;
            } else {
                ExecutionStore.Loaded t = store.load(source.tx, ei.namespaceId, target.getRunId(), true);
                if (t != null && t.state().isRunning()
                        && (!attrs.getChildWorkflowOnly() || ms.runId.equals(t.state().parentRunId))) {
                    Mutation tm = new Mutation(source.tx, t.state());
                    ops.requestCancel(tm, attrs.getReason(), "", ei.initiatedEventId, from);
                    ops.commit(tm, t.dbVersion());
                    delivered = true;
                }
            }
        }
        WorkflowExecution reported = target != null ? target : attrs.getWorkflowExecution();
        if (delivered) {
            ops.addOrBuffer(source, HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED)
                    .setExternalWorkflowExecutionCancelRequestedEventAttributes(
                            ExternalWorkflowExecutionCancelRequestedEventAttributes.newBuilder()
                                    .setInitiatedEventId(ei.initiatedEventId)
                                    .setNamespace(ei.namespaceName).setNamespaceId(ei.namespaceId)
                                    .setWorkflowExecution(reported)));
        } else {
            ops.addOrBuffer(source, HistoryEvent.newBuilder()
                    .setEventType(EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED)
                    .setRequestCancelExternalWorkflowExecutionFailedEventAttributes(
                            RequestCancelExternalWorkflowExecutionFailedEventAttributes.newBuilder()
                                    .setCause(CancelExternalWorkflowExecutionFailedCause
                                            .CANCEL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
                                    .setWorkflowTaskCompletedEventId(attrs.getWorkflowTaskCompletedEventId())
                                    .setNamespace(ei.namespaceName).setNamespaceId(ei.namespaceId)
                                    .setWorkflowExecution(reported)
                                    .setInitiatedEventId(ei.initiatedEventId)
                                    .setControl(attrs.getControl())));
        }
        return true;
    }

    boolean parentClosePolicy(Mutation child, ExecutionStore.TimerRow row) throws SQLException {
        if (row.refId() == ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE_VALUE) {
            ops.terminate(child, "by parent close policy", null, "");
            return true;
        }
        if (row.refId() == ParentClosePolicy.PARENT_CLOSE_POLICY_REQUEST_CANCEL_VALUE) {
            ops.requestCancel(child, "by parent close policy", "", 0, null);
            return true;
        }
        return false;
    }

    // The target run: the given run id, or the current run of the workflow id; null when there is none.
    private WorkflowExecution resolve(Mutation source, String namespaceId, WorkflowExecution execution)
            throws SQLException {
        if (!execution.getRunId().isEmpty()) {
            return execution;
        }
        ExecutionStore.CurrentExecution current = store.current(source.tx, namespaceId, execution.getWorkflowId(),
                false);
        return current == null ? null : execution.toBuilder().setRunId(current.runId()).build();
    }

    private static StartChildWorkflowExecutionInitiatedEventAttributes parse(byte[] bytes) {
        try {
            return StartChildWorkflowExecutionInitiatedEventAttributes.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt child workflow state", e);
        }
    }
}
