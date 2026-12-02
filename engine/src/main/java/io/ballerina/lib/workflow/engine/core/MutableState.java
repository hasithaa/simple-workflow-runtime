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

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

// Per-run state the history does not carry; stored as JSON on the execution row.
public final class MutableState extends Extensible {
    public String namespaceId;
    public String namespaceName;
    public String workflowId;
    public String runId;
    public String firstRunId;
    public String workflowType;
    public String taskQueue;
    public int status = WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE;
    public long nextEventId = 1;
    public long startMs;
    public long closeMs;
    public long workflowTaskTimeoutMs;
    public long runTimeoutMs;
    public long executionTimeoutMs;
    // Started event id of the last completed workflow task (previous_started_event_id for the SDK).
    public long previousStartedEventId;
    public String stickyQueue;
    // Build of the worker that owns the sticky queue.
    public String stickyBuildId;
    public long stickyScheduleToStartMs;
    // Build id the run is pinned to; null while unpinned or auto-upgrading (its tasks go to the current version).
    public String buildId;
    public String deploymentName;
    public int versioningBehavior;
    public long executionExpirationMs;
    // The start's retry policy (serialized RetryPolicy) and this run's attempt under it.
    public byte[] retryPolicy;
    public int attempt = 1;
    public boolean cancelRequested;
    public String parentNamespaceId;
    public String parentNamespaceName;
    public String parentWorkflowId;
    public String parentRunId;
    public long parentInitiatedEventId;
    public String rootWorkflowId;
    public String rootRunId;
    public WorkflowTaskInfo workflowTask;
    public Map<Long, ChildInfo> children = new TreeMap<>();
    public Map<Long, ExternalInfo> externalSignals = new TreeMap<>();
    public Map<Long, ExternalInfo> externalCancels = new TreeMap<>();
    public Map<String, UpdateInfo> updates = new LinkedHashMap<>();
    public Map<Long, ActivityInfo> activities = new TreeMap<>();
    public Map<String, TimerInfo> timers = new TreeMap<>();
    // Events that arrived while a workflow task was running; serialized HistoryEvents without ids.
    public List<byte[]> bufferedEvents = new ArrayList<>();
    public Map<String, byte[]> searchAttributes = new TreeMap<>();
    public Map<String, byte[]> memo = new TreeMap<>();
    // Request ids of signals already applied: a client retry of a signal that committed is not applied twice.
    public java.util.LinkedHashSet<String> signalRequestIds = new java.util.LinkedHashSet<>();

    @JsonIgnore
    public boolean isRunning() {
        return status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE;
    }

    @JsonIgnore
    public boolean workflowTaskStarted() {
        return workflowTask != null && workflowTask.startedEventId != 0;
    }

    public static final class WorkflowTaskInfo extends Extensible {
        public long scheduledEventId;
        public long startedEventId;
        public int attempt = 1;
        public String taskQueue;
        public boolean sticky;
        public long scheduledMs;
        public long startedMs;
        public String requestId;
    }

    public static final class ActivityInfo extends Extensible {
        public long scheduledEventId;
        public String activityId;
        public String activityType;
        public String taskQueue;
        public int attempt = 1;
        public long firstScheduledMs;
        public long scheduledMs;
        public long startedMs;
        public String startedIdentity;
        public String requestId;
        public boolean cancelRequested;
        public long cancelRequestedEventId;
        public long lastHeartbeatMs;
        public byte[] heartbeatDetails;
        public byte[] lastFailure;
        public long scheduleToCloseMs;
        public long scheduleToStartMs;
        public long startToCloseMs;
        public long heartbeatTimeoutMs;
        public long initialIntervalMs;
        public double backoffCoefficient;
        public long maximumIntervalMs;
        public int maximumAttempts;
        public List<String> nonRetryableErrorTypes = new ArrayList<>();
        // Serialized ActivityTaskScheduledEventAttributes, used to build poll responses.
        public byte[] scheduledAttributes;
    }

    public static final class ChildInfo extends Extensible {
        public long initiatedEventId;
        // 0 until the child starts; -1 while the started event is buffered.
        public long startedEventId;
        public String namespaceId;
        public String namespaceName;
        public String workflowId;
        public String runId;
        public String workflowType;
        public int parentClosePolicy;
        // Serialized StartChildWorkflowExecutionInitiatedEventAttributes.
        public byte[] attributes;
    }

    // A signal or cancel request this workflow sent to another workflow.
    public static final class ExternalInfo extends Extensible {
        public long initiatedEventId;
        public String namespaceId;
        public String namespaceName;
        public byte[] attributes;
    }

    public static final class UpdateInfo extends Extensible {
        public static final int REQUESTED = 1;
        public static final int SENT = 2;
        public static final int ACCEPTED = 3;
        public static final int COMPLETED = 4;

        public String updateId;
        public int state = REQUESTED;
        // Serialized temporal.api.update.v1.Request.
        public byte[] request;
        public long acceptedEventId;
        // Serialized temporal.api.update.v1.Outcome once completed or rejected.
        public byte[] outcome;
    }

    public static final class TimerInfo extends Extensible {
        public String timerId;
        public long startedEventId;
        public long fireMs;
    }
}
