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
import io.temporal.api.enums.v1.TaskQueueKind;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowExecutionAlreadyStarted;
import io.temporal.client.WorkflowFailedException;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.client.WorkflowUpdateException;
import io.temporal.failure.CanceledFailure;
import io.temporal.failure.TerminatedFailure;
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
        worker.registerWorkflowImplementationTypes(TestWorkflows.GreeterImpl.class, TestWorkflows.FanOutImpl.class,
                InteractionWorkflows.ApprovalImpl.class, InteractionWorkflows.ParentImpl.class,
                InteractionWorkflows.SleeperImpl.class, InteractionWorkflows.CountdownImpl.class,
                InteractionWorkflows.NotifierImpl.class, InteractionWorkflows.StepsImpl.class);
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

    @Test
    void deliversSignalsAndAnswersQueries() {
        String id = newId();
        InteractionWorkflows.Approval stub = newStub(InteractionWorkflows.Approval.class, id);
        WorkflowClient.start(stub::collect);
        stub.approve("ann");
        stub.approve("bob");
        assertEquals(List.of("ann", "bob"), stub.approvals());
        stub.approve("done");
        assertEquals(List.of("ann", "bob", "done"), WorkflowStub.fromTyped(stub).getResult(List.class));
        // A closed workflow is still queryable by replaying its history.
        assertEquals(List.of("ann", "bob", "done"), stub.approvals());
    }

    @Test
    void completesAndRejectsUpdates() {
        String id = newId();
        InteractionWorkflows.Approval stub = newStub(InteractionWorkflows.Approval.class, id);
        WorkflowClient.start(stub::collect);
        assertEquals(1, stub.approveAndCount("ann"));
        assertEquals(2, stub.approveAndCount("bob"));
        assertThrows(WorkflowUpdateException.class, () -> stub.approveAndCount(" "));
        stub.approve("done");
        assertEquals(List.of("ann", "bob", "done"), WorkflowStub.fromTyped(stub).getResult(List.class));
        List<EventType> types = history(id).stream().map(HistoryEvent::getEventType).toList();
        assertEquals(2, types.stream().filter(t -> t == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED)
                .count(), types::toString);
        assertEquals(2, types.stream().filter(t -> t == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED)
                .count(), types::toString);
    }

    @Test
    void signalWithStartStartsThenSignals() {
        String id = newId();
        InteractionWorkflows.Approval stub = newStub(InteractionWorkflows.Approval.class, id);
        WorkflowStub untyped = WorkflowStub.fromTyped(stub);
        untyped.signalWithStart("approve", new Object[]{"ann"}, new Object[]{});
        WorkflowStub again = sdk.client.newUntypedWorkflowStub("Approval", WorkflowOptions.newBuilder()
                .setTaskQueue(taskQueue).setWorkflowId(id).build());
        again.signalWithStart("approve", new Object[]{"done"}, new Object[]{});
        assertEquals(List.of("ann", "done"), untyped.getResult(List.class));
    }

    @Test
    void runsChildWorkflow() {
        String id = newId();
        String result = newStub(InteractionWorkflows.Parent.class, id).run("Kid", false);
        assertEquals("parent got: Hello Kid (attempt 1)", result);
        List<EventType> types = history(id).stream().map(HistoryEvent::getEventType).toList();
        assertTrue(types.contains(EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED), types::toString);
        assertTrue(types.contains(EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_COMPLETED), types::toString);
        assertEquals(id, describeInfo(id + "-child").getParentExecution().getWorkflowId());
    }

    @Test
    void terminatesChildWhenParentCloses() throws Exception {
        String id = newId();
        assertEquals("left " + id + "-sleeper", newStub(InteractionWorkflows.Parent.class, id).run("x", true));
        long deadline = System.currentTimeMillis() + 10_000;
        while (describe(id + "-sleeper").getStatus() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED,
                describe(id + "-sleeper").getStatus());
    }

    @Test
    void followsContinueAsNewChain() {
        String id = newId();
        assertEquals(3, newStub(InteractionWorkflows.Countdown.class, id).count(3, 0));
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED, describe(id).getStatus());
    }

    @Test
    void cancelsWorkflow() {
        String id = newId();
        InteractionWorkflows.Approval stub = newStub(InteractionWorkflows.Approval.class, id);
        WorkflowClient.start(stub::collect);
        WorkflowStub untyped = WorkflowStub.fromTyped(stub);
        untyped.cancel();
        WorkflowFailedException e = assertThrows(WorkflowFailedException.class, () -> untyped.getResult(List.class));
        assertInstanceOf(CanceledFailure.class, e.getCause());
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED, describe(id).getStatus());
    }

    @Test
    void terminatesWorkflow() {
        String id = newId();
        InteractionWorkflows.Approval stub = newStub(InteractionWorkflows.Approval.class, id);
        WorkflowClient.start(stub::collect);
        WorkflowStub untyped = WorkflowStub.fromTyped(stub);
        untyped.terminate("stop");
        WorkflowFailedException e = assertThrows(WorkflowFailedException.class, () -> untyped.getResult(List.class));
        assertInstanceOf(TerminatedFailure.class, e.getCause());
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED, describe(id).getStatus());
    }

    @Test
    void signalsAnotherWorkflow() {
        String target = newId();
        InteractionWorkflows.Approval approval = newStub(InteractionWorkflows.Approval.class, target);
        WorkflowClient.start(approval::collect);
        newStub(InteractionWorkflows.Notifier.class, newId()).notify(target, "from-workflow");
        approval.approve("done");
        assertEquals(List.of("from-workflow", "done"), WorkflowStub.fromTyped(approval).getResult(List.class));
    }

    @Test
    void routesLaterTasksToStickyQueue() {
        String id = newId();
        newStub(InteractionWorkflows.Steps.class, id).run(3);
        boolean sticky = history(id).stream()
                .filter(e -> e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
                .anyMatch(e -> e.getWorkflowTaskScheduledEventAttributes().getTaskQueue().getKind()
                        == TaskQueueKind.TASK_QUEUE_KIND_STICKY);
        assertTrue(sticky, "no workflow task went to the sticky queue");
    }

    protected List<HistoryEvent> history(String workflowId) {
        return sdk.client.fetchHistory(workflowId).getHistory().getEventsList();
    }

    protected io.temporal.api.workflow.v1.WorkflowExecutionInfo describeInfo(String workflowId) {
        return describe(workflowId);
    }

    protected io.temporal.api.workflow.v1.WorkflowExecutionInfo describe(String workflowId) {
        return sdk.stubs.blockingStub().describeWorkflowExecution(DescribeWorkflowExecutionRequest.newBuilder()
                .setNamespace("default")
                .setExecution(WorkflowExecution.newBuilder().setWorkflowId(workflowId))
                .build()).getWorkflowExecutionInfo();
    }
}
