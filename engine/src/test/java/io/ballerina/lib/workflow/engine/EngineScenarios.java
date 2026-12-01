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

package io.ballerina.lib.workflow.engine;

import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowExecutionAlreadyStarted;
import io.temporal.client.WorkflowFailedException;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.worker.Worker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

// SDK-driven scenarios every supported database must pass.
@Timeout(value = 60, unit = TimeUnit.SECONDS)
abstract class EngineScenarios {
    protected Engine engine;
    protected SdkHarness sdk;
    protected String taskQueue;

    protected abstract Engine newEngine(String engineId);

    @BeforeEach
    void startEngine() {
        engine = newEngine("engine-a").start();
        taskQueue = "tq-" + UUID.randomUUID();
        sdk = new SdkHarness(engine).worker(taskQueue, EngineScenarios::registerAll);
    }

    @AfterEach
    void stopEngine() {
        if (sdk != null) {
            sdk.close();
        }
        if (engine != null) {
            engine.close();
        }
    }

    static void registerAll(Worker worker) {
        worker.registerWorkflowImplementationTypes(TestWorkflows.GreeterImpl.class, TestWorkflows.FanOutImpl.class);
        worker.registerActivitiesImplementations(new TestWorkflows.GreetingsImpl());
    }

    protected <T> T newStub(Class<T> type, String workflowId) {
        return sdk.client.newWorkflowStub(type, WorkflowOptions.newBuilder()
                .setTaskQueue(taskQueue)
                .setWorkflowId(workflowId)
                .build());
    }

    protected static String newId() {
        return "wf-" + UUID.randomUUID();
    }

    @Test
    void runsTimerAndActivity() {
        String id = newId();
        String result = newStub(TestWorkflows.Greeter.class, id).greet("Ann");
        assertEquals("Hello Ann (attempt 1)", result);

        List<EventType> types = history(id).stream().map(HistoryEvent::getEventType).toList();
        assertEquals(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, types.get(0));
        assertTrue(types.contains(EventType.EVENT_TYPE_TIMER_FIRED), types::toString);
        assertTrue(types.contains(EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED), types::toString);
        assertEquals(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, types.get(types.size() - 1));
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED, describe(id).getStatus());
    }

    @Test
    void retriesFailedActivity() {
        String id = newId();
        TestWorkflows.FAILURES_BEFORE_SUCCESS.put(id, 2);
        assertEquals("Hello Bob (attempt 3)", newStub(TestWorkflows.Greeter.class, id).greet("Bob"));
        // Retries do not grow the history: one scheduled, one started, one completed.
        long started = history(id).stream()
                .filter(e -> e.getEventType() == EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED).count();
        assertEquals(1, started);
    }

    @Test
    void retriesAfterStartToCloseTimeout() {
        String id = newId();
        TestWorkflows.FIRST_ATTEMPT_SLEEP_MS.put(id, 4000L);
        assertEquals("Hello Cy (attempt 2)", newStub(TestWorkflows.Greeter.class, id).greet("Cy"));
    }

    @Test
    void failsWorkflowOnNonRetryableActivityFailure() {
        String id = newId();
        TestWorkflows.FAILURES_BEFORE_SUCCESS.put(id, -1);
        TestWorkflows.Greeter stub = newStub(TestWorkflows.Greeter.class, id);
        WorkflowFailedException e = assertThrows(WorkflowFailedException.class, () -> stub.greet("Dee"));
        ActivityFailure activityFailure = assertInstanceOf(ActivityFailure.class, e.getCause());
        ApplicationFailure cause = assertInstanceOf(ApplicationFailure.class, activityFailure.getCause());
        assertEquals("Rejected", cause.getType());
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED, describe(id).getStatus());
    }

    @Test
    void runsParallelActivities() {
        String id = newId();
        List<String> names = List.of("a", "b", "c", "d", "e");
        List<String> results = newStub(TestWorkflows.FanOut.class, id).greetAll(names);
        assertEquals(names.size(), results.size());
        for (int i = 0; i < names.size(); i++) {
            assertEquals("Hello " + names.get(i) + " (attempt 1)", results.get(i));
        }
    }

    @Test
    void runsManyWorkflowsConcurrently() throws Exception {
        List<CompletableFuture<String>> results = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            TestWorkflows.Greeter stub = newStub(TestWorkflows.Greeter.class, newId());
            WorkflowClient.start(stub::greet, "n" + i);
            results.add(WorkflowStub.fromTyped(stub).getResultAsync(String.class));
        }
        for (int i = 0; i < results.size(); i++) {
            assertEquals("Hello n" + i + " (attempt 1)", results.get(i).get(45, TimeUnit.SECONDS));
        }
    }

    @Test
    void rejectsDuplicateRunningWorkflowId() {
        String id = newId();
        TestWorkflows.Greeter first = newStub(TestWorkflows.Greeter.class, id);
        WorkflowClient.start(first::greet, "Eve");
        TestWorkflows.Greeter second = newStub(TestWorkflows.Greeter.class, id);
        assertThrows(WorkflowExecutionAlreadyStarted.class, () -> WorkflowClient.start(second::greet, "Eve"));
        assertEquals("Hello Eve (attempt 1)", WorkflowStub.fromTyped(first).getResult(String.class));
    }

    protected List<HistoryEvent> history(String workflowId) {
        return sdk.client.fetchHistory(workflowId).getHistory().getEventsList();
    }

    protected io.temporal.api.workflow.v1.WorkflowExecutionInfo describe(String workflowId) {
        return sdk.stubs.blockingStub().describeWorkflowExecution(DescribeWorkflowExecutionRequest.newBuilder()
                .setNamespace("default")
                .setExecution(WorkflowExecution.newBuilder().setWorkflowId(workflowId))
                .build()).getWorkflowExecutionInfo();
    }
}
