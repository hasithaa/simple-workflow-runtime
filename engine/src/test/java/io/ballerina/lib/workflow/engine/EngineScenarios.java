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

import io.ballerina.lib.workflow.engine.core.Namespaces;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest;
import io.temporal.api.enums.v1.IndexedValueType;
import io.temporal.api.enums.v1.TaskQueueKind;
import io.temporal.api.enums.v1.WorkflowTaskFailedCause;
import io.temporal.api.operatorservice.v1.AddSearchAttributesRequest;
import io.temporal.api.workflowservice.v1.CountWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListClosedWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListOpenWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListWorkflowExecutionsResponse;
import io.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest;
import io.temporal.common.SearchAttributeKey;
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

    // An engine builder on this test's database.
    protected abstract Engine.Builder builder(String engineId);

    protected Engine newEngine(String engineId, long retentionMs) {
        return builder(engineId).retention(retentionMs).build();
    }

    protected Engine newEngine(String engineId) {
        return newEngine(engineId, java.util.concurrent.TimeUnit.DAYS.toMillis(30));
    }

    // Every workflow implementation the scenarios run, for the replay check.
    static final List<Class<?>> IMPLEMENTATIONS = implementations();
    private long testStartMs;

    // False runs every scenario on workers without a workflow cache, so each workflow task replays all history.
    protected boolean workflowCache() {
        return true;
    }

    @BeforeEach
    void startEngine() {
        testStartMs = System.currentTimeMillis();
        engine = newEngine("engine-a").start();
        taskQueue = "tq-" + UUID.randomUUID();
        SdkHarness harness = new SdkHarness(engine);
        sdk = (workflowCache() ? harness : harness.withoutCache()).worker(taskQueue, EngineScenarios::registerAll);
    }

    @AfterEach
    void stopEngine() {
        try {
            if (engine != null) {
                try (SdkHarness check = new SdkHarness(engine)) {
                    ReplayCheck.assertReplays(check, testStartMs, IMPLEMENTATIONS);
                }
            }
        } finally {
            if (sdk != null) {
                sdk.close();
            }
            if (engine != null) {
                engine.close();
            }
        }
    }

    private static List<Class<?>> implementations() {
        List<Class<?>> all = new java.util.ArrayList<>(List.of(TestWorkflows.GreeterImpl.class,
                TestWorkflows.FanOutImpl.class, InteractionWorkflows.ApprovalImpl.class,
                InteractionWorkflows.ParentImpl.class, InteractionWorkflows.SleeperImpl.class,
                InteractionWorkflows.CountdownImpl.class, InteractionWorkflows.NotifierImpl.class,
                InteractionWorkflows.StepsImpl.class, InteractionWorkflows.TaggedImpl.class));
        all.addAll(List.of(MoreWorkflows.IMPLEMENTATIONS));
        return List.copyOf(all);
    }

    static void registerAll(Worker worker) {
        worker.registerWorkflowImplementationTypes(IMPLEMENTATIONS.toArray(new Class<?>[0]));
        worker.registerActivitiesImplementations(new MoreWorkflows.ActsImpl());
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
        org.junit.jupiter.api.Assumptions.assumeTrue(workflowCache(), "sticky queues need a workflow cache");
        String id = newId();
        newStub(InteractionWorkflows.Steps.class, id).run(3);
        boolean sticky = history(id).stream()
                .filter(e -> e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
                .anyMatch(e -> e.getWorkflowTaskScheduledEventAttributes().getTaskQueue().getKind()
                        == TaskQueueKind.TASK_QUEUE_KIND_STICKY);
        assertTrue(sticky, "no workflow task went to the sticky queue");
    }

    static final SearchAttributeKey<String> KIND = SearchAttributeKey.forKeyword("WorkflowKind");

    private void registerSearchAttributes() {
        io.grpc.ManagedChannel channel = engine.newChannel();
        try {
            io.temporal.api.operatorservice.v1.OperatorServiceGrpc.newBlockingStub(channel)
                    .addSearchAttributes(AddSearchAttributesRequest.newBuilder()
                            .setNamespace("default")
                            .putSearchAttributes("WorkflowKind", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD)
                            .putSearchAttributes("Stage", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD)
                            .build());
        } finally {
            channel.shutdownNow();
        }
    }

    private long count(String query) {
        return sdk.stubs.blockingStub().countWorkflowExecutions(CountWorkflowExecutionsRequest.newBuilder()
                .setNamespace("default").setQuery("TaskQueue = '" + taskQueue + "' AND (" + query + ")").build())
                .getCount();
    }

    private ListWorkflowExecutionsResponse list(String query, int pageSize, com.google.protobuf.ByteString token) {
        return sdk.stubs.blockingStub().listWorkflowExecutions(ListWorkflowExecutionsRequest.newBuilder()
                .setNamespace("default").setQuery(query).setPageSize(pageSize).setNextPageToken(token).build());
    }

    @Test
    void listsAndCountsWithQueries() {
        registerSearchAttributes();
        java.time.Instant before = java.time.Instant.now().minusSeconds(1);
        List<String> ids = new java.util.ArrayList<>();
        for (int i = 0; i < 5; i++) {
            String id = newId();
            ids.add(id);
            WorkflowOptions.Builder options = WorkflowOptions.newBuilder().setTaskQueue(taskQueue).setWorkflowId(id);
            if (i < 3) {
                options.setTypedSearchAttributes(io.temporal.common.SearchAttributes.newBuilder()
                        .set(KIND, i == 0 ? "Agent" : "Workflow").build());
            }
            InteractionWorkflows.Tagged stub = sdk.client.newWorkflowStub(InteractionWorkflows.Tagged.class,
                    options.build());
            WorkflowClient.start(stub::run);
        }
        InteractionWorkflows.Tagged first = sdk.client.newWorkflowStub(InteractionWorkflows.Tagged.class, ids.get(0));
        first.finish();
        WorkflowStub.fromTyped(first).getResult(String.class);
        awaitCount("Stage = 'started'", 4);

        assertEquals(5, count("WorkflowType = 'Tagged'"));
        assertEquals(2, count("WorkflowKind STARTS_WITH 'W'"));
        assertEquals(2, count("WorkflowKind IS NULL"));
        assertEquals(3, count("WorkflowKind IN ('Agent', 'Workflow')"));
        assertEquals(4, count("ExecutionStatus = 'Running'"));
        assertEquals(1, count("ExecutionStatus = \"Completed\" AND Stage = 'done'"));
        assertEquals(1, count("(WorkflowKind = 'Agent' OR WorkflowKind IS NULL) AND CloseTime IS NOT NULL"));
        assertEquals(5, count("StartTime >= '" + before + "'"));
        assertEquals(0, count("StartTime < '" + before + "'"));
        assertEquals(1, count("WorkflowId = '" + ids.get(2) + "'"));
        assertThrows(io.grpc.StatusRuntimeException.class, () -> count("Unknown = 'x'"));

        // Newest first, two per page.
        String query = "TaskQueue = '" + taskQueue + "'";
        List<String> paged = new java.util.ArrayList<>();
        com.google.protobuf.ByteString token = com.google.protobuf.ByteString.EMPTY;
        int pages = 0;
        do {
            ListWorkflowExecutionsResponse page = list(query, 2, token);
            page.getExecutionsList().forEach(e -> paged.add(e.getExecution().getWorkflowId()));
            token = page.getNextPageToken();
            pages++;
        } while (!token.isEmpty());
        assertEquals(3, pages);
        assertEquals(new java.util.HashSet<>(ids), new java.util.HashSet<>(paged));
        assertEquals(5, paged.size());
        List<String> ascending = list(query + " ORDER BY StartTime ASC", 10, com.google.protobuf.ByteString.EMPTY)
                .getExecutionsList().stream().map(e -> e.getExecution().getWorkflowId()).toList();
        assertEquals(ids.get(0), ascending.get(0));

        long open = sdk.stubs.blockingStub().listOpenWorkflowExecutions(ListOpenWorkflowExecutionsRequest.newBuilder()
                .setNamespace("default").setMaximumPageSize(100)
                .setTypeFilter(io.temporal.api.filter.v1.WorkflowTypeFilter.newBuilder().setName("Tagged")).build())
                .getExecutionsList().stream().filter(e -> ids.contains(e.getExecution().getWorkflowId())).count();
        assertEquals(4, open);
        long closed = sdk.stubs.blockingStub().listClosedWorkflowExecutions(ListClosedWorkflowExecutionsRequest
                        .newBuilder().setNamespace("default").setMaximumPageSize(100)
                        .setExecutionFilter(io.temporal.api.filter.v1.WorkflowExecutionFilter.newBuilder()
                                .setWorkflowId(ids.get(0))).build())
                .getExecutionsCount();
        assertEquals(1, closed);
        for (String id : ids.subList(1, ids.size())) {
            sdk.client.newWorkflowStub(InteractionWorkflows.Tagged.class, id).finish();
        }
    }

    private void awaitCount(String query, long expected) {
        long deadline = System.currentTimeMillis() + 10_000;
        while (count(query) != expected && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        assertEquals(expected, count(query));
    }

    private long firstCompletedTaskEventId(String workflowId) {
        return history(workflowId).stream()
                .filter(e -> e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
                .findFirst().orElseThrow().getEventId();
    }

    private String reset(String workflowId, long finishEventId) {
        return sdk.stubs.blockingStub().resetWorkflowExecution(ResetWorkflowExecutionRequest.newBuilder()
                .setNamespace("default")
                .setWorkflowExecution(WorkflowExecution.newBuilder().setWorkflowId(workflowId))
                .setReason("test reset")
                .setWorkflowTaskFinishEventId(finishEventId)
                .setRequestId(java.util.UUID.randomUUID().toString())
                .build()).getRunId();
    }

    @Test
    void resetsRunningWorkflowAndReappliesSignals() {
        String id = newId();
        InteractionWorkflows.Approval stub = newStub(InteractionWorkflows.Approval.class, id);
        WorkflowExecution base = WorkflowClient.start(stub::collect);
        stub.approve("ann");
        stub.approve("bob");
        assertEquals(List.of("ann", "bob"), stub.approvals());

        String newRun = reset(id, firstCompletedTaskEventId(id));
        assertTrue(!newRun.equals(base.getRunId()));
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED,
                describeRun(id, base.getRunId()).getStatus());
        InteractionWorkflows.Approval current = sdk.client.newWorkflowStub(InteractionWorkflows.Approval.class, id);
        assertEquals(List.of("ann", "bob"), current.approvals());
        current.approve("done");
        assertEquals(List.of("ann", "bob", "done"), sdk.client.newUntypedWorkflowStub(id).getResult(List.class));
        assertEquals(newRun, describe(id).getExecution().getRunId());
    }

    @Test
    void resetsCompletedWorkflowAndRerunsPendingWork() {
        String id = newId();
        assertEquals("Hello Ann (attempt 1)", newStub(TestWorkflows.Greeter.class, id).greet("Ann"));
        String newRun = reset(id, firstCompletedTaskEventId(id));
        assertEquals("Hello Ann (attempt 1)", sdk.client.newUntypedWorkflowStub(id).getResult(String.class));
        List<HistoryEvent> events = history(id);
        assertEquals(newRun, describe(id).getExecution().getRunId());
        assertTrue(events.stream().anyMatch(e -> e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED
                && e.getWorkflowTaskFailedEventAttributes().getCause()
                == WorkflowTaskFailedCause.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW));
        assertEquals(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, events.get(events.size() - 1).getEventType());
    }

    @Test
    void deletesClosedRunsPastRetention() throws InterruptedException {
        String closed = newId();
        assertEquals("Hello Ann (attempt 1)", newStub(TestWorkflows.Greeter.class, closed).greet("Ann"));
        String open = newId();
        InteractionWorkflows.Approval running = newStub(InteractionWorkflows.Approval.class, open);
        WorkflowClient.start(running::collect);
        running.approve("ann");
        assertEquals(0, engine.sweepRetention());

        // A restart with a shorter retention applies it to runs that already closed.
        sdk.close();
        engine.close();
        engine = newEngine("engine-a", 1).start();
        sdk = new SdkHarness(engine).worker(taskQueue, EngineScenarios::registerAll);
        Thread.sleep(5);
        assertTrue(engine.sweepRetention() >= 1);

        io.grpc.StatusRuntimeException gone = org.junit.jupiter.api.Assertions.assertThrows(
                io.grpc.StatusRuntimeException.class, () -> describe(closed));
        assertEquals(io.grpc.Status.Code.NOT_FOUND, gone.getStatus().getCode());
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING, describe(open).getStatus());
        InteractionWorkflows.Approval again = sdk.client.newWorkflowStub(InteractionWorkflows.Approval.class, open);
        again.approve("done");
        assertEquals(List.of("ann", "done"), sdk.client.newUntypedWorkflowStub(open).getResult(List.class));
    }

    @Test
    void refusesNamespaceOfAnotherIntegration() {
        sdk.close();
        sdk = null;
        engine.close();
        String ns = "owned-" + UUID.randomUUID();
        long day = java.util.concurrent.TimeUnit.DAYS.toMillis(1);
        builder("engine-a").namespace(ns).owner("smoke/orders").retention(day).build().start().close();

        Engine billing = builder("engine-b").namespace(ns).owner("smoke/billing").retention(2 * day).build();
        Namespaces.NamespaceOwnedException refused = org.junit.jupiter.api.Assertions.assertThrows(
                Namespaces.NamespaceOwnedException.class, billing::start);
        assertTrue(refused.getMessage().contains("smoke/orders"), refused.getMessage());

        // Another version of the same integration shares it, and the refused engine changed nothing.
        engine = builder("engine-c").namespace(ns).owner("smoke/orders").retention(day).build().start();
        assertEquals(day, engine.namespace(ns).retentionMs());
    }

    // A client retry of a signal that already committed (its response was lost) must not deliver it twice.
    @Test
    void appliesRetriedSignalOnce() {
        String id = newId();
        InteractionWorkflows.Approval stub = newStub(InteractionWorkflows.Approval.class, id);
        WorkflowClient.start(stub::collect);
        io.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest signal =
                io.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest.newBuilder()
                        .setNamespace("default")
                        .setWorkflowExecution(WorkflowExecution.newBuilder().setWorkflowId(id))
                        .setSignalName("approve")
                        .setInput(io.temporal.common.converter.DefaultDataConverter.STANDARD_INSTANCE
                                .toPayloads("ann").orElseThrow())
                        .setRequestId(UUID.randomUUID().toString())
                        .build();
        sdk.stubs.blockingStub().signalWorkflowExecution(signal);
        sdk.stubs.blockingStub().signalWorkflowExecution(signal);
        assertEquals(List.of("ann"), stub.approvals());
        stub.approve("done");
        assertEquals(List.of("ann", "done"), WorkflowStub.fromTyped(stub).getResult(List.class));
        assertEquals(2, history(id).stream()
                .filter(e -> e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED).count());
    }

    // ---------------------------------------------------------------- scenarios beyond the basics

    // Temporal ids are case-sensitive; databases with case-insensitive text would make these one workflow.
    @Test
    void keepsIdsThatDifferOnlyInCase() {
        String base = newId();
        assertEquals("Hello Upper (attempt 1)", newStub(TestWorkflows.Greeter.class, base + "-Order").greet("Upper"));
        assertEquals("Hello Lower (attempt 1)", newStub(TestWorkflows.Greeter.class, base + "-order").greet("Lower"));
        assertTrue(!describe(base + "-Order").getExecution().getRunId()
                .equals(describe(base + "-order").getExecution().getRunId()));
    }

    @Test
    void recordsEveryMarkerKind() {
        String id = newId();
        assertEquals("local sum=10 mutable=7 version=1 random=true uuid=true",
                newStub(MoreWorkflows.Markers.class, id).run(5));
        long markers = history(id).stream().filter(e -> e.getEventType() == EventType.EVENT_TYPE_MARKER_RECORDED)
                .count();
        assertTrue(markers >= 8, "markers: " + markers);
    }

    // More events than one history page: fetching, replaying and (without a cache) every workflow task page through.
    @Test
    void pagesLongHistories() {
        String id = newId();
        int n = 1200;
        assertEquals("local sum=" + (n * (n - 1) / 2) + " mutable=7 version=1 random=true uuid=true",
                newStub(MoreWorkflows.Markers.class, id).run(n));
        assertTrue(history(id).size() > n, "events: " + history(id).size());
    }

    @Test
    void cancelsAwaitsAndRacesTimers() throws InterruptedException {
        String id = newId();
        MoreWorkflows.Timers stub = newStub(MoreWorkflows.Timers.class, id);
        WorkflowExecution run = WorkflowClient.start(stub::run);
        Thread.sleep(1500);
        stub.poke();
        assertEquals("cancelled=true timedOut=true signalled=true fastFirst=true",
                sdk.client.newUntypedWorkflowStub(run.getWorkflowId()).getResult(String.class));
        assertTrue(history(id).stream().anyMatch(e -> e.getEventType() == EventType.EVENT_TYPE_TIMER_CANCELED));
    }

    @Test
    void cancelsRunningActivityAndWaitsForIt() {
        String id = newId();
        assertEquals("cancelled", newStub(MoreWorkflows.CancelActivity.class, id).run());
        List<EventType> types = history(id).stream().map(HistoryEvent::getEventType).toList();
        assertTrue(types.contains(EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED), types::toString);
        assertTrue(types.contains(EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED), types::toString);
    }

    @Test
    void retriesActivityAfterHeartbeatTimeout() throws InterruptedException {
        String id = newId();
        MoreWorkflows.HeartbeatTimeout stub = newStub(MoreWorkflows.HeartbeatTimeout.class, id);
        WorkflowClient.start(stub::run);
        int pending = 0;
        for (int i = 0; i < 50 && pending == 0; i++) {
            Thread.sleep(100);
            pending = sdk.stubs.blockingStub().describeWorkflowExecution(DescribeWorkflowExecutionRequest.newBuilder()
                    .setNamespace("default").setExecution(WorkflowExecution.newBuilder().setWorkflowId(id))
                    .build()).getPendingActivitiesCount();
        }
        assertEquals(1, pending);
        assertEquals("attempt 2", sdk.client.newUntypedWorkflowStub(id).getResult(String.class));
    }

    @Test
    void timesOutActivityNobodyPolls() {
        String id = newId();
        assertEquals("timeout TIMEOUT_TYPE_SCHEDULE_TO_START",
                newStub(MoreWorkflows.ScheduleToStart.class, id).run("unserved-" + UUID.randomUUID()));
    }

    @Test
    void retriesFailedWorkflowAsNewRun() {
        String id = newId();
        MoreWorkflows.Retried stub = sdk.client.newWorkflowStub(MoreWorkflows.Retried.class,
                WorkflowOptions.newBuilder().setTaskQueue(taskQueue).setWorkflowId(id)
                        .setRetryOptions(io.temporal.common.RetryOptions.newBuilder()
                                .setInitialInterval(java.time.Duration.ofMillis(100)).setMaximumAttempts(3).build())
                        .build());
        WorkflowExecution first = WorkflowClient.start(stub::run);
        // The started run fails and names its retry; waiting on the workflow (no run id) gets the last attempt.
        WorkflowFailedException failed = org.junit.jupiter.api.Assertions.assertThrows(WorkflowFailedException.class,
                () -> sdk.client.newUntypedWorkflowStub(id, java.util.Optional.of(first.getRunId()),
                        java.util.Optional.empty()).getResult(String.class));
        assertEquals(io.temporal.api.enums.v1.RetryState.RETRY_STATE_IN_PROGRESS, failed.getRetryState());
        assertEquals("attempt 2", sdk.client.newUntypedWorkflowStub(id).getResult(String.class));
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED, describeRun(id, first.getRunId())
                .getStatus());
    }

    @Test
    void propagatesChildFailureToParent() {
        assertEquals("child failed: boom", newStub(MoreWorkflows.ChildFailure.class, newId()).run());
    }

    @Test
    void cancelsChildFromParent() {
        assertEquals("child cancelled", newStub(MoreWorkflows.ChildCancel.class, newId()).run());
    }

    // A signal accepted while the workflow task that completes the workflow runs must still reach the workflow.
    @Test
    void neverLosesSignalsThatRaceCompletion() {
        for (int round = 0; round < 10; round++) {
            String id = newId();
            MoreWorkflows.Collector stub = newStub(MoreWorkflows.Collector.class, id);
            WorkflowClient.start(stub::run);
            List<String> accepted = new java.util.ArrayList<>();
            for (String value : List.of("a", "b", "c")) {
                try {
                    stub.add(value);
                    accepted.add(value);
                } catch (RuntimeException e) {
                    // The workflow had already closed: a refused signal is not a lost one.
                }
            }
            List<?> seen = sdk.client.newUntypedWorkflowStub(id).getResult(List.class);
            assertTrue(seen.containsAll(accepted), "round " + round + ": accepted " + accepted + ", seen " + seen);
        }
    }

    // Every accepted signal is recorded exactly once in the chain of runs. (Whether the workflow code counts it is the
    // SDK's business: a signal handled in the same task after the code decided to continue as new is lost to it,
    // which is why Temporal workflows drain signals before continuing as new.)
    @Test
    void keepsSignalsAcrossContinueAsNew() throws InterruptedException {
        String id = newId();
        MoreWorkflows.Counter stub = newStub(MoreWorkflows.Counter.class, id);
        WorkflowClient.start(stub::run, 0, 3, 1_000);
        for (int i = 0; i < 20; i++) {
            sdk.client.newUntypedWorkflowStub(id).signal("add", 1);
        }
        // Signals are recorded when accepted; the runs continue as new as their workflow tasks complete.
        long recorded = 0;
        int continued = 0;
        int runCount = 0;
        for (int wait = 0; wait < 50; wait++) {
            recorded = 0;
            continued = 0;
            var runs = sdk.stubs.blockingStub().listWorkflowExecutions(
                    io.temporal.api.workflowservice.v1.ListWorkflowExecutionsRequest.newBuilder()
                            .setNamespace("default").setQuery("WorkflowId = '" + id + "'").setPageSize(100).build())
                    .getExecutionsList();
            runCount = runs.size();
            for (var info : runs) {
                recorded += sdk.client.fetchHistory(id, info.getExecution().getRunId()).getEvents().stream()
                        .filter(ev -> ev.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED).count();
                if (info.getStatus() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW) {
                    continued++;
                }
            }
            if (continued >= 1 && recorded == 20) {
                break;
            }
            Thread.sleep(200);
        }
        assertEquals(20, recorded);
        assertTrue(continued >= 1, "runs: " + runCount);
        assertEquals(runCount - 1, continued);
        WorkflowStub.fromTyped(stub).terminate("done");
    }

    @Test
    void runsCleanupWhenCancelled() throws InterruptedException {
        String id = newId();
        MoreWorkflows.CleanupOnCancel stub = newStub(MoreWorkflows.CleanupOnCancel.class, id);
        WorkflowClient.start(stub::run);
        Thread.sleep(500);
        WorkflowStub.fromTyped(stub).cancel();
        WorkflowFailedException failed = org.junit.jupiter.api.Assertions.assertThrows(WorkflowFailedException.class,
                () -> sdk.client.newUntypedWorkflowStub(id).getResult(String.class));
        assertTrue(failed.getCause() instanceof io.temporal.failure.CanceledFailure, failed::toString);
        assertEquals(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED, describe(id).getStatus());
        assertTrue(history(id).stream().anyMatch(e -> e.getEventType() == EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED));
    }

    @Test
    void carriesLargePayloads() {
        String big = "x".repeat(1_500_000);
        assertEquals(big.length(), newStub(MoreWorkflows.Echo.class, newId()).run(big).length());
    }

    @Test
    void upsertsMemo() throws InterruptedException {
        String id = newId();
        MoreWorkflows.MemoWorkflow stub = newStub(MoreWorkflows.MemoWorkflow.class, id);
        WorkflowClient.start(stub::run);
        boolean updated = false;
        for (int i = 0; i < 50 && !updated; i++) {
            Thread.sleep(100);
            updated = describeInfo(id).getMemo().getFieldsMap().containsKey("stage");
        }
        assertTrue(updated, "memo was not updated");
        stub.finish();
        assertEquals("done", sdk.client.newUntypedWorkflowStub(id).getResult(String.class));
    }

    @Test
    void rejectsUnknownQueriesAndUpdatesOnClosedWorkflows() {
        String id = newId();
        InteractionWorkflows.Approval stub = newStub(InteractionWorkflows.Approval.class, id);
        WorkflowClient.start(stub::collect);
        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class,
                () -> sdk.client.newUntypedWorkflowStub(id).query("noSuchQuery", String.class));
        stub.approve("done");
        WorkflowStub.fromTyped(stub).getResult(List.class);
        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, () -> stub.approveAndCount("late"));
    }

    // Cron is not supported; a cron start must fail instead of running once.
    @Test
    void rejectsCronStart() {
        TestWorkflows.Greeter stub = sdk.client.newWorkflowStub(TestWorkflows.Greeter.class, WorkflowOptions
                .newBuilder().setTaskQueue(taskQueue).setWorkflowId(newId()).setCronSchedule("* * * * *").build());
        org.junit.jupiter.api.Assertions.assertThrows(RuntimeException.class, () -> WorkflowClient.start(stub::greet,
                "cron"));
    }

    protected io.temporal.api.workflow.v1.WorkflowExecutionInfo describeRun(String workflowId, String runId) {
        return sdk.stubs.blockingStub().describeWorkflowExecution(DescribeWorkflowExecutionRequest.newBuilder()
                .setNamespace("default")
                .setExecution(WorkflowExecution.newBuilder().setWorkflowId(workflowId).setRunId(runId))
                .build()).getWorkflowExecutionInfo();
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
