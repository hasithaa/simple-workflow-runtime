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

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.ballerina.lib.workflow.engine.store.Database;
import io.ballerina.lib.workflow.engine.store.Tx;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.temporal.api.common.v1.Payloads;
import io.temporal.api.common.v1.WorkflowType;
import io.temporal.api.enums.v1.QueryResultType;
import io.temporal.api.errordetails.v1.QueryFailedFailure;
import io.temporal.api.failure.v1.Failure;
import io.temporal.api.history.v1.History;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.query.v1.WorkflowQuery;
import io.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse;
import io.temporal.api.workflowservice.v1.QueryWorkflowResponse;
import io.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest;

import java.sql.SQLException;
import java.util.List;

// Queries are rows: any engine whose worker polls the workflow's task queue can answer them, and the caller's
// engine waits for the answer in the database. A query waits while a workflow task is pending, so it sees every
// event recorded before it was asked.
final class Queries {
    private static final long DEFER_WHILE_TASK_PENDING_MS = 50;
    private static final long MAX_WAIT_STEP_MS = 5000;

    private final Database db;
    private final ExecutionStore store;
    private final Notifier notifier;

    Queries(Database db, ExecutionStore store, Notifier notifier) {
        this.db = db;
        this.store = store;
        this.notifier = notifier;
    }

    static String queryKey(long id) {
        return "query|" + id;
    }

    QueryWorkflowResponse run(MutableState ms, WorkflowQuery query, long deadlineMs) throws InterruptedException {
        long id = db.inTx(tx -> {
            long queryId = store.insertQuery(tx, ms.namespaceId, ms.runId, query.toByteArray());
            // A pinned run's query must run on its version's code.
            store.insertTask(tx, ms.namespaceId, ms.taskQueue, ExecutionStore.TASK_QUERY, ms.workflowId, ms.runId,
                    queryId, 0, ms.buildId, 0);
            String queueKey = Notifier.queueKey(ms.namespaceId, ms.taskQueue, ExecutionStore.TASK_WORKFLOW);
            tx.publish(queueKey);
            return queryId;
        });
        String key = queryKey(id);
        try {
            while (true) {
                long seen = notifier.version(key);
                ExecutionStore.QueryRow row = db.read(tx -> store.loadQuery(tx, id, false));
                if (row == null) {
                    throw Errors.notFound("query was dropped");
                }
                if (row.state() == ExecutionStore.QUERY_ANSWERED) {
                    QueryWorkflowResponse.Builder response = QueryWorkflowResponse.newBuilder();
                    if (row.result() != null) {
                        response.setQueryResult(Payloads.parseFrom(row.result()));
                    }
                    return response.build();
                }
                if (row.state() == ExecutionStore.QUERY_FAILED) {
                    throw queryFailed(Failure.parseFrom(row.result()));
                }
                long remaining = deadlineMs - System.currentTimeMillis();
                if (remaining <= 0) {
                    throw Status.DEADLINE_EXCEEDED.withDescription("query was not answered in time")
                            .asRuntimeException();
                }
                notifier.await(key, seen, Math.min(remaining, MAX_WAIT_STEP_MS));
            }
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt query result", e);
        } finally {
            db.inTx(tx -> {
                store.deleteQuery(tx, id);
                return null;
            });
        }
    }

    // Called by matching inside the claim transaction; null when the row is stale or deferred.
    PollWorkflowTaskQueueResponse dispatch(Tx tx, ExecutionStore.TaskRow task) throws SQLException {
        long id = task.scheduledEventId();
        ExecutionStore.QueryRow query = store.loadQuery(tx, id, true);
        if (query == null || query.state() != ExecutionStore.QUERY_PENDING) {
            return null;
        }
        ExecutionStore.Loaded loaded = store.load(tx, task.namespaceId(), task.runId(), true);
        if (loaded == null) {
            store.setQueryState(tx, id, ExecutionStore.QUERY_PENDING, ExecutionStore.QUERY_FAILED,
                    Failure.newBuilder().setMessage("workflow execution not found").build().toByteArray());
            String key = queryKey(id);
            tx.publish(key);
            return null;
        }
        MutableState ms = loaded.state();
        // A scheduled task carries events the worker has not applied yet; answer once it completes. A run pinned
        // (or moved) after the query was queued gets it queued again for its version.
        boolean wrongVersion = !java.util.Objects.equals(ms.buildId, task.buildId());
        if ((ms.isRunning() && ms.workflowTask != null) || wrongVersion) {
            store.insertTask(tx, task.namespaceId(), task.taskQueue(), ExecutionStore.TASK_QUERY, ms.workflowId,
                    ms.runId, id, 0, ms.buildId, wrongVersion ? 0 : DEFER_WHILE_TASK_PENDING_MS);
            if (wrongVersion) {
                tx.publish(Notifier.queueKey(ms.namespaceId, ms.taskQueue, ExecutionStore.TASK_WORKFLOW));
            }
            return null;
        }
        store.setQueryState(tx, id, ExecutionStore.QUERY_PENDING, ExecutionStore.QUERY_DISPATCHED, null);
        List<HistoryEvent> events = store.readHistory(tx.connection(), ms.namespaceId, ms.runId, 1,
                ms.nextEventId - 1);
        WorkflowQuery workflowQuery;
        try {
            workflowQuery = WorkflowQuery.parseFrom(query.request());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt query request", e);
        }
        return PollWorkflowTaskQueueResponse.newBuilder()
                .setTaskToken(new TaskToken(ExecutionStore.TASK_QUERY, ms.namespaceId, ms.workflowId, ms.runId, id,
                        0, 0).toByteString())
                .setWorkflowExecution(Ops.execution(ms))
                .setWorkflowType(WorkflowType.newBuilder().setName(ms.workflowType))
                .setPreviousStartedEventId(ms.previousStartedEventId)
                .setStartedEventId(0)
                .setAttempt(1)
                .setHistory(History.newBuilder().addAllEvents(events))
                .setQuery(workflowQuery)
                .setWorkflowExecutionTaskQueue(Ops.normalQueue(ms.taskQueue))
                .build();
    }

    void respond(TaskToken token, RespondQueryTaskCompletedRequest req) {
        boolean answered = req.getCompletedType() == QueryResultType.QUERY_RESULT_TYPE_ANSWERED;
        byte[] result;
        if (answered) {
            result = req.getQueryResult().toByteArray();
        } else {
            Failure failure = req.hasFailure() ? req.getFailure()
                    : Failure.newBuilder().setMessage(req.getErrorMessage()).build();
            result = failure.toByteArray();
        }
        boolean updated = db.inTx(tx -> {
            boolean changed = store.setQueryState(tx, token.scheduledEventId(), ExecutionStore.QUERY_DISPATCHED,
                    answered ? ExecutionStore.QUERY_ANSWERED : ExecutionStore.QUERY_FAILED, result);
            String key = queryKey(token.scheduledEventId());
            tx.publish(key);
            return changed;
        });
        if (!updated) {
            throw Errors.notFound("query not found");
        }
    }

    private static StatusRuntimeException queryFailed(Failure failure) {
        com.google.rpc.Status status = com.google.rpc.Status.newBuilder()
                .setCode(Status.Code.INVALID_ARGUMENT.value())
                .setMessage(failure.getMessage())
                .addDetails(Any.pack(QueryFailedFailure.newBuilder().setFailure(failure).build()))
                .build();
        return StatusProto.toStatusRuntimeException(status);
    }
}
