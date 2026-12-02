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
import io.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse;
import io.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse;

import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

// Long polls: claim a task row, or wait for a local wake-up or the next database poll.
public final class Matching {
    private static final int STALE_ROWS_PER_TX = 32;
    private static final long MIN_POLL_MS = 25;
    // Wake-ups arrive in-process (SQLite, one engine) or by LISTEN/NOTIFY (Postgres), so the database poll is only a
    // fallback: for a lost notification and for tasks delayed into the future (retry backoff, start delay).
    private static final long MAX_POLL_MS = 5000;

    private final Database db;
    private final ExecutionStore store;
    private final HistoryEngine history;
    private final Notifier notifier;
    // Workflow task queues polled through this engine since it started.
    private final java.util.Set<String> polledQueues = java.util.concurrent.ConcurrentHashMap.newKeySet();

    Matching(Database db, ExecutionStore store, HistoryEngine history, Notifier notifier) {
        this.db = db;
        this.store = store;
        this.history = history;
        this.notifier = notifier;
    }

    boolean polledSinceStart(String namespaceId, String taskQueue) {
        return polledQueues.contains(Notifier.queueKey(namespaceId, taskQueue, ExecutionStore.TASK_WORKFLOW));
    }

    // A poll whose caller has gone stops before claiming, so no task is started for a dead connection.
    public PollWorkflowTaskQueueResponse pollWorkflowTask(String namespaceId, String taskQueue, String identity,
                                                          long deadlineMs, BooleanSupplier cancelled,
                                                          Supplier<ExecutionStore.BuildFilter> build)
            throws InterruptedException {
        String key = Notifier.queueKey(namespaceId, taskQueue, ExecutionStore.TASK_WORKFLOW);
        polledQueues.add(key);
        long wait = MIN_POLL_MS;
        boolean signalled = false;
        while (true) {
            if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("poll cancelled");
            }
            // Query tasks share the workflow task queue: the SDK answers them through the same poller. The filter is
            // read each round: a promotion during a long poll changes whether this poller is current.
            ExecutionStore.BuildFilter filter = build.get();
            Object claimed = db.inTx(tx -> {
                for (int i = 0; i < STALE_ROWS_PER_TX; i++) {
                    ExecutionStore.TaskRow row = store.claimTask(tx, namespaceId, taskQueue,
                            ExecutionStore.TASK_WORKFLOW, ExecutionStore.TASK_QUERY, filter);
                    if (row == null) {
                        return null;
                    }
                    Object task = row.kind() == ExecutionStore.TASK_QUERY ? history.dispatchQuery(tx, row)
                            : history.recordWorkflowTaskStarted(tx, row, identity);
                    if (task != null) {
                        return task;
                    }
                }
                return null;
            });
            if (claimed != null) {
                notifier.signalOne(key);
            } else if (signalled) {
                notifier.passOn(key);
            }
            if (claimed instanceof PollWorkflowTaskQueueResponse query) {
                return query;
            }
            if (claimed instanceof HistoryEngine.WorkflowTaskStart start) {
                return history.workflowTaskResponse(start);
            }
            long remaining = deadlineMs - System.currentTimeMillis();
            if (remaining <= 0) {
                return PollWorkflowTaskQueueResponse.getDefaultInstance();
            }
            signalled = notifier.awaitOne(key, Math.min(remaining, wait));
            wait = Math.min(MAX_POLL_MS, wait * 2);
        }
    }

    public PollActivityTaskQueueResponse pollActivityTask(String namespaceId, String namespaceName, String taskQueue,
                                                          String identity, long deadlineMs, BooleanSupplier cancelled,
                                                          Supplier<ExecutionStore.BuildFilter> build)
            throws InterruptedException {
        String key = Notifier.queueKey(namespaceId, taskQueue, ExecutionStore.TASK_ACTIVITY);
        long wait = MIN_POLL_MS;
        boolean signalled = false;
        while (true) {
            if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("poll cancelled");
            }
            ExecutionStore.BuildFilter filter = build.get();
            PollActivityTaskQueueResponse response = db.inTx(tx -> {
                for (int i = 0; i < STALE_ROWS_PER_TX; i++) {
                    ExecutionStore.TaskRow row = store.claimTask(tx, namespaceId, taskQueue,
                            ExecutionStore.TASK_ACTIVITY, ExecutionStore.TASK_ACTIVITY, filter);
                    if (row == null) {
                        return null;
                    }
                    PollActivityTaskQueueResponse r = history.recordActivityTaskStarted(tx, row, identity,
                            namespaceName);
                    if (r != null) {
                        return r;
                    }
                }
                return null;
            });
            if (response != null) {
                notifier.signalOne(key);
                return response;
            }
            if (signalled) {
                notifier.passOn(key);
            }
            long remaining = deadlineMs - System.currentTimeMillis();
            if (remaining <= 0) {
                return PollActivityTaskQueueResponse.getDefaultInstance();
            }
            signalled = notifier.awaitOne(key, Math.min(remaining, wait));
            wait = Math.min(MAX_POLL_MS, wait * 2);
        }
    }
}
