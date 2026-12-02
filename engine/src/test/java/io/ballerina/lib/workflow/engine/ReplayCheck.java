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

package io.ballerina.lib.workflow.engine;

import com.google.protobuf.ByteString;
import io.temporal.api.workflow.v1.WorkflowExecutionInfo;
import io.temporal.api.workflowservice.v1.ListWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListWorkflowExecutionsResponse;
import io.temporal.common.WorkflowExecutionHistory;
import io.temporal.testing.WorkflowReplayer;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

// Replays every history the engine wrote during a test with Temporal's own WorkflowReplayer and the same workflow
// code: a history the SDK cannot replay is one the engine got wrong, whatever the test itself checked.
final class ReplayCheck {
    private ReplayCheck() {
    }

    // Fails with every run started at or after sinceMs whose history does not replay; returns how many replayed.
    static int assertReplays(SdkHarness sdk, long sinceMs, List<Class<?>> implementations) {
        Map<String, Class<?>> byType = typeNames(implementations);
        Class<?> first = implementations.get(0);
        Class<?>[] rest = implementations.subList(1, implementations.size()).toArray(new Class<?>[0]);
        List<String> failures = new ArrayList<>();
        int replayed = 0;
        for (WorkflowExecutionInfo run : runsSince(sdk, sinceMs)) {
            if (!byType.containsKey(run.getType().getName())) {
                continue;
            }
            String where = run.getType().getName() + " " + run.getExecution().getWorkflowId() + "/"
                    + run.getExecution().getRunId();
            try {
                WorkflowExecutionHistory history = withoutExternalClose(sdk.client.fetchHistory(
                        run.getExecution().getWorkflowId(), run.getExecution().getRunId()));
                WorkflowReplayer.replayWorkflowExecution(history, first, rest);
                replayed++;
            } catch (Exception e) {
                failures.add(where + ": " + e);
            }
        }
        if (!failures.isEmpty()) {
            throw new AssertionError("histories that do not replay:\n  " + String.join("\n  ", failures));
        }
        return replayed;
    }

    // The SDK's replayer refuses a final TERMINATED or TIMED_OUT event, also in histories Temporal's own test server
    // writes; the workflow code never saw that event, so the history before it is what replays.
    private static WorkflowExecutionHistory withoutExternalClose(WorkflowExecutionHistory history) {
        List<io.temporal.api.history.v1.HistoryEvent> events = history.getEvents();
        io.temporal.api.enums.v1.EventType last = events.get(events.size() - 1).getEventType();
        if (last != io.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED
                && last != io.temporal.api.enums.v1.EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT) {
            return history;
        }
        return new WorkflowExecutionHistory(io.temporal.api.history.v1.History.newBuilder()
                .addAllEvents(events.subList(0, events.size() - 1)).build(), history.getWorkflowExecution().getWorkflowId());
    }

    private static List<WorkflowExecutionInfo> runsSince(SdkHarness sdk, long sinceMs) {
        List<WorkflowExecutionInfo> runs = new ArrayList<>();
        ByteString token = ByteString.EMPTY;
        do {
            ListWorkflowExecutionsResponse page = sdk.stubs.blockingStub().listWorkflowExecutions(
                    ListWorkflowExecutionsRequest.newBuilder().setNamespace("default").setPageSize(1000)
                            .setNextPageToken(token).build());
            for (WorkflowExecutionInfo info : page.getExecutionsList()) {
                long started = info.getStartTime().getSeconds() * 1000 + info.getStartTime().getNanos() / 1_000_000;
                if (started >= sinceMs) {
                    runs.add(info);
                }
            }
            token = page.getNextPageToken();
        } while (!token.isEmpty());
        return runs;
    }

    // Workflow type names as the SDK registers them: the interface name, unless @WorkflowMethod names it.
    private static Map<String, Class<?>> typeNames(List<Class<?>> implementations) {
        Map<String, Class<?>> names = new HashMap<>();
        for (Class<?> impl : implementations) {
            for (Class<?> iface : impl.getInterfaces()) {
                if (!iface.isAnnotationPresent(WorkflowInterface.class)) {
                    continue;
                }
                String name = iface.getSimpleName();
                for (java.lang.reflect.Method m : iface.getMethods()) {
                    WorkflowMethod wm = m.getAnnotation(WorkflowMethod.class);
                    if (wm != null && !wm.name().isEmpty()) {
                        name = wm.name();
                    }
                }
                names.put(name, impl);
            }
        }
        return names;
    }
}
