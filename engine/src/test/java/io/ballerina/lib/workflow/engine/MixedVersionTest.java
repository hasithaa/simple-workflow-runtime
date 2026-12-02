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

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.client.WorkflowOptions;
import io.temporal.common.converter.DefaultDataConverter;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.worker.WorkerFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

// Two engine versions on one database during a rolling update of the runtime itself: SWR_OLD_ENGINE is the address
// of an older engine server (for example the previous release, started with --postgres on SWR_PG_URL); this test runs
// the current engine in-process on the same database, with a worker on each, and mixes them on every call.
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class MixedVersionTest {
    static final String OLD = System.getenv().getOrDefault("SWR_OLD_ENGINE", "");

    private Engine engine;
    private SdkHarness current;
    private ManagedChannel oldChannel;
    private WorkflowServiceStubs oldStubs;
    private WorkflowClient old;
    private WorkerFactory oldWorkers;
    private final String queue = "mixed-" + UUID.randomUUID();
    private long startMs;

    @BeforeAll
    void start() {
        Assumptions.assumeTrue(!OLD.isEmpty() && !PostgresEngineTest.URL.isEmpty(),
                "set SWR_OLD_ENGINE and SWR_PG_URL to run the mixed-version test");
        startMs = System.currentTimeMillis();
        engine = Engine.builder().postgres(PostgresEngineTest.URL, PostgresEngineTest.USER, PostgresEngineTest.PASSWORD)
                .engineId("current").build().start();
        current = new SdkHarness(engine).worker(queue, EngineScenarios::registerAll);
        oldChannel = ManagedChannelBuilder.forTarget(OLD).usePlaintext().build();
        oldStubs = WorkflowServiceStubs.newServiceStubs(WorkflowServiceStubsOptions.newBuilder()
                .setChannel(oldChannel).build());
        old = WorkflowClient.newInstance(oldStubs, WorkflowClientOptions.newBuilder().setNamespace("default").build());
        oldWorkers = WorkerFactory.newInstance(old);
        EngineScenarios.registerAll(oldWorkers.newWorker(queue));
        oldWorkers.start();
    }

    @AfterAll
    void stop() {
        if (current == null) {
            return;
        }
        try {
            ReplayCheck.assertReplays(current, startMs, EngineScenarios.IMPLEMENTATIONS);
        } finally {
            stopOld();
            current.close();
            engine.close();
        }
    }

    private void stopOld() {
        if (oldWorkers != null) {
            oldWorkers.shutdownNow();
            oldStubs.shutdownNow();
            oldChannel.shutdownNow();
            oldWorkers = null;
        }
    }

    private <T> T stub(WorkflowClient client, Class<T> type, String id) {
        return client.newWorkflowStub(type, WorkflowOptions.newBuilder().setTaskQueue(queue).setWorkflowId(id).build());
    }

    // Started on either version, run by whichever version's worker takes each task.
    @Test
    void runsWorkflowsStartedOnEitherVersion() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            String id = "mixed-greet-" + UUID.randomUUID();
            WorkflowClient.start(stub(i % 2 == 0 ? old : current.client, TestWorkflows.Greeter.class, id)::greet,
                    "n" + i);
            ids.add(id);
        }
        for (int i = 0; i < ids.size(); i++) {
            WorkflowClient reader = i % 2 == 0 ? current.client : old;
            assertEquals("Hello n" + i + " (attempt 1)", reader.newUntypedWorkflowStub(ids.get(i))
                    .getResult(String.class));
        }
    }

    // Signals, an update and a query cross from one version to the other.
    @Test
    void crossesSignalsUpdatesAndQueries() {
        String id = "mixed-approval-" + UUID.randomUUID();
        InteractionWorkflows.Approval onOld = stub(old, InteractionWorkflows.Approval.class, id);
        InteractionWorkflows.Approval onCurrent = current.client.newWorkflowStub(InteractionWorkflows.Approval.class, id);
        WorkflowClient.start(onOld::collect);
        onCurrent.approve("ann");
        assertEquals(2, old.newWorkflowStub(InteractionWorkflows.Approval.class, id).approveAndCount("bob"));
        assertEquals(List.of("ann", "bob"), onCurrent.approvals());
        onOld.approve("done");
        assertEquals(List.of("ann", "bob", "done"), current.client.newUntypedWorkflowStub(id).getResult(List.class));
    }

    // The current engine records a signal's request id in the run's state; after the old engine rewrites that state,
    // a retry of the signal must still be applied only once.
    @Test
    void keepsNewStateFieldsThroughTheOldVersion() {
        String id = "mixed-dedupe-" + UUID.randomUUID();
        InteractionWorkflows.Approval onCurrent = stub(current.client, InteractionWorkflows.Approval.class, id);
        WorkflowClient.start(onCurrent::collect);
        SignalWorkflowExecutionRequest signal = SignalWorkflowExecutionRequest.newBuilder()
                .setNamespace("default")
                .setWorkflowExecution(WorkflowExecution.newBuilder().setWorkflowId(id))
                .setSignalName("approve")
                .setInput(DefaultDataConverter.STANDARD_INSTANCE.toPayloads("ann").orElseThrow())
                .setRequestId(UUID.randomUUID().toString())
                .build();
        current.stubs.blockingStub().signalWorkflowExecution(signal);
        // The old engine changes the run (a signal and its workflow task) and writes its state back.
        old.newWorkflowStub(InteractionWorkflows.Approval.class, id).approve("bob");
        assertEquals(List.of("ann", "bob"), old.newWorkflowStub(InteractionWorkflows.Approval.class, id).approvals());
        current.stubs.blockingStub().signalWorkflowExecution(signal);
        onCurrent.approve("done");
        assertEquals(List.of("ann", "bob", "done"), current.client.newUntypedWorkflowStub(id).getResult(List.class));
        assertEquals(3, current.client.fetchHistory(id).getEvents().stream()
                .filter(e -> e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED).count());
    }

    // The old version goes away mid-run, as at the end of a rollout; the current one finishes its workflows.
    @Test
    @Order(Integer.MAX_VALUE)
    void finishesWorkOnceTheOldVersionIsGone() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            String id = "mixed-handover-" + UUID.randomUUID();
            WorkflowClient.start(stub(old, InteractionWorkflows.Approval.class, id)::collect);
            old.newWorkflowStub(InteractionWorkflows.Approval.class, id).approve("ann");
            ids.add(id);
        }
        stopOld();
        for (String id : ids) {
            current.client.newWorkflowStub(InteractionWorkflows.Approval.class, id).approve("done");
            assertEquals(List.of("ann", "done"), current.client.newUntypedWorkflowStub(id).getResult(List.class));
        }
    }
}
