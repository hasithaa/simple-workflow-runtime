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

import io.temporal.api.enums.v1.EventType;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

// Runs each scenario on the engine and on Temporal's own test server with the same workflow code and client calls,
// then compares what each server recorded: close event, result and the events of the history. Workflow task events
// are left out (how many tasks a run takes depends on timing on any server).
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class TemporalParityTest {
    @TempDir
    static Path dir;

    private Engine engine;
    private SdkHarness engineSdk;
    private TestWorkflowEnvironment temporal;
    private final String queue = "parity";

    // A scenario drives one workflow through a client and returns its id; ignored lists event types where the test
    // server is known to differ from Temporal's server (and the engine follows the server).
    record Scenario(String name, BiFunction<WorkflowClient, String, String> run, java.util.Set<EventType> ignored) {
        Scenario(String name, BiFunction<WorkflowClient, String, String> run) {
            this(name, run, java.util.Set.of());
        }

        @Override
        public String toString() {
            return name;
        }
    }

    @BeforeAll
    void start() {
        engine = Engine.builder().sqlite(dir.resolve("parity.db").toString()).engineId("parity").build().start();
        engineSdk = new SdkHarness(engine).worker(queue, EngineScenarios::registerAll);
        temporal = TestWorkflowEnvironment.newInstance();
        Worker worker = temporal.newWorker(queue);
        EngineScenarios.registerAll(worker);
        temporal.start();
    }

    @AfterAll
    void stop() {
        temporal.close();
        engineSdk.close();
        engine.close();
    }

    static Stream<Scenario> scenarios() {
        return Stream.of(
                new Scenario("timer and activity", (c, q) -> {
                    String id = id();
                    stub(c, q, id, TestWorkflows.Greeter.class).greet("Ann");
                    return id;
                }),
                new Scenario("parallel activities", (c, q) -> {
                    String id = id();
                    stub(c, q, id, TestWorkflows.FanOut.class).greetAll(List.of("a", "b", "c"));
                    return id;
                }),
                new Scenario("markers", (c, q) -> {
                    String id = id();
                    stub(c, q, id, MoreWorkflows.Markers.class).run(5);
                    return id;
                }),
                new Scenario("signals, update, query", (c, q) -> {
                    String id = id();
                    InteractionWorkflows.Approval s = stub(c, q, id, InteractionWorkflows.Approval.class);
                    WorkflowClient.start(s::collect);
                    s.approve("ann");
                    s.approveAndCount("bob");
                    s.approvals();
                    s.approve("done");
                    WorkflowStub.fromTyped(s).getResult(List.class);
                    return id;
                }),
                new Scenario("child workflow failure", (c, q) -> {
                    String id = id();
                    stub(c, q, id, MoreWorkflows.ChildFailure.class).run();
                    return id;
                }),
                new Scenario("child workflow cancelled by parent", (c, q) -> {
                    String id = id();
                    stub(c, q, id, MoreWorkflows.ChildCancel.class).run();
                    return id;
                }),
                // The test server skips the started event of a cancelled activity while its cancelled event still
                // points at one; Temporal's server writes it, as the engine does.
                new Scenario("activity cancelled by workflow", (c, q) -> {
                    String id = id();
                    stub(c, q, id, MoreWorkflows.CancelActivity.class).run();
                    return id;
                }, java.util.Set.of(EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED)),
                new Scenario("schedule-to-start timeout", (c, q) -> {
                    String id = id();
                    stub(c, q, id, MoreWorkflows.ScheduleToStart.class).run("unserved-" + UUID.randomUUID());
                    return id;
                }),
                new Scenario("workflow cancelled with cleanup", (c, q) -> {
                    String id = id();
                    MoreWorkflows.CleanupOnCancel s = stub(c, q, id, MoreWorkflows.CleanupOnCancel.class);
                    WorkflowClient.start(s::run);
                    sleep(500);
                    WorkflowStub.fromTyped(s).cancel();
                    try {
                        WorkflowStub.fromTyped(s).getResult(String.class);
                    } catch (RuntimeException expected) {
                        // Cancelled, as intended.
                    }
                    return id;
                }),
                new Scenario("terminated", (c, q) -> {
                    String id = id();
                    InteractionWorkflows.Approval s = stub(c, q, id, InteractionWorkflows.Approval.class);
                    WorkflowClient.start(s::collect);
                    s.approve("ann");
                    s.approvals();
                    WorkflowStub.fromTyped(s).terminate("parity");
                    return id;
                }));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void recordsWhatTemporalRecords(Scenario scenario) {
        String onEngine = scenario.run().apply(engineSdk.client, queue);
        String onTemporal = scenario.run().apply(temporal.getWorkflowClient(), queue);
        List<HistoryEvent> engineEvents = engineSdk.client.fetchHistory(onEngine).getEvents();
        List<HistoryEvent> temporalEvents = temporal.getWorkflowClient().fetchHistory(onTemporal).getEvents();
        assertEquals(closeEvent(temporalEvents), closeEvent(engineEvents), "close event");
        Map<EventType, Integer> expected = eventCounts(temporalEvents);
        Map<EventType, Integer> actual = eventCounts(engineEvents);
        scenario.ignored().forEach(t -> {
            expected.remove(t);
            actual.remove(t);
        });
        assertEquals(expected, actual, "events (counts by type)");
    }

    // The close event without ids and times: its type and, for a completion, the result payload.
    private static String closeEvent(List<HistoryEvent> events) {
        HistoryEvent last = events.get(events.size() - 1);
        String result = last.hasWorkflowExecutionCompletedEventAttributes()
                ? last.getWorkflowExecutionCompletedEventAttributes().getResult().toString() : "";
        return last.getEventType() + " " + result;
    }

    private static Map<EventType, Integer> eventCounts(List<HistoryEvent> events) {
        Map<EventType, Integer> counts = new TreeMap<>();
        for (HistoryEvent e : events) {
            switch (e.getEventType()) {
                case EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, EVENT_TYPE_WORKFLOW_TASK_STARTED,
                     EVENT_TYPE_WORKFLOW_TASK_COMPLETED, EVENT_TYPE_WORKFLOW_TASK_FAILED,
                     EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT -> {
                }
                default -> counts.merge(e.getEventType(), 1, Integer::sum);
            }
        }
        return counts;
    }

    private static <T> T stub(WorkflowClient client, String queue, String id, Class<T> type) {
        return client.newWorkflowStub(type, WorkflowOptions.newBuilder().setTaskQueue(queue).setWorkflowId(id)
                .build());
    }

    private static String id() {
        return "parity-" + UUID.randomUUID();
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
