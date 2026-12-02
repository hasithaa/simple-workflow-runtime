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

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

// Scenarios for databases several engines share: each runs on Postgres, MySQL and Oracle.
abstract class ClusterScenarios extends EngineScenarios {
    // A plain connection to the test database, for setup the engine does not do.
    protected abstract java.sql.Connection connect() throws java.sql.SQLException;

    // Pods of a new deployment start together on an empty schema; each must start, whichever creates the tables.
    @Test
    void enginesStartTogetherOnEmptySchema() throws Exception {
        sdk.close();
        sdk = null;
        engine.close();
        engine = null;
        dropSchema();
        int engines = 4;
        CountDownLatch go = new CountDownLatch(1);
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(engines);
        java.util.List<java.util.concurrent.Future<Engine>> started = new java.util.ArrayList<>();
        for (int i = 0; i < engines; i++) {
            String id = "fresh-" + i;
            started.add(pool.submit(() -> {
                go.await();
                return builder(id).build().start();
            }));
        }
        go.countDown();
        try {
            for (java.util.concurrent.Future<Engine> one : started) {
                one.get(120, TimeUnit.SECONDS).close();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private void dropSchema() throws java.sql.SQLException {
        try (java.sql.Connection c = connect(); java.sql.Statement st = c.createStatement()) {
            // Catalogs that ignore case return the same table for both patterns.
            java.util.Set<String> tables = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            // The escape for "_" differs per driver (Oracle's is "/").
            String esc = c.getMetaData().getSearchStringEscape();
            for (String pattern : new String[]{"wf" + esc + "_%", "WF" + esc + "_%"}) {
                try (java.sql.ResultSet rs = c.getMetaData().getTables(c.getCatalog(), c.getSchema(), pattern,
                        new String[]{"TABLE"})) {
                    while (rs.next()) {
                        tables.add(rs.getString("TABLE_NAME"));
                    }
                }
            }
            assertTrue(!tables.isEmpty(), "no engine tables found to drop");
            for (String table : tables) {
                st.execute("DROP TABLE " + table);
            }
        }
    }

    // A second engine on the same database with its own worker, as a second pod.
    @Test
    void secondEngineServesWorkflowsStartedOnFirst() {
        try (Engine other = builder("engine-b").build().start();
             SdkHarness otherSdk = new SdkHarness(other)) {
            String id = newId();
            TestWorkflows.Greeter stub = otherSdk.client.newWorkflowStub(TestWorkflows.Greeter.class,
                    io.temporal.client.WorkflowOptions.newBuilder().setTaskQueue(taskQueue).setWorkflowId(id).build());
            assertEquals("Hello Fay (attempt 1)", stub.greet("Fay"));
        }
    }

    // Engine B has no worker: its queries and updates are answered by engine A's worker through the database.
    @Test
    void queriesAndUpdatesThroughAnotherEngine() {
        try (Engine other = builder("engine-b").build().start();
             SdkHarness otherSdk = new SdkHarness(other)) {
            String id = newId();
            InteractionWorkflows.Approval stub = otherSdk.client.newWorkflowStub(InteractionWorkflows.Approval.class,
                    io.temporal.client.WorkflowOptions.newBuilder().setTaskQueue(taskQueue).setWorkflowId(id).build());
            io.temporal.client.WorkflowClient.start(stub::collect);
            stub.approve("ann");
            assertEquals(java.util.List.of("ann"), stub.approvals());
            assertEquals(2, stub.approveAndCount("bob"));
            stub.approve("done");
            assertEquals(java.util.List.of("ann", "bob", "done"),
                    io.temporal.client.WorkflowStub.fromTyped(stub).getResult(java.util.List.class));
        }
    }

    // Pod A dies mid-activity; pod B's engine fires the timeout and B's worker finishes the workflow.
    @Test
    void survivesEngineCrashMidActivity() throws Exception {
        sdk.close();
        sdk = null;
        String queue = "tq-crash-" + java.util.UUID.randomUUID();
        SdkHarness podA = new SdkHarness(engine).worker(queue, w -> {
            w.registerWorkflowImplementationTypes(CrashWorkflowImpl.class);
            w.registerActivitiesImplementations(new CrashActivitiesImpl());
        });
        String id = newId();
        CrashWorkflow stub = podA.client.newWorkflowStub(CrashWorkflow.class,
                io.temporal.client.WorkflowOptions.newBuilder().setTaskQueue(queue).setWorkflowId(id).build());
        io.temporal.client.WorkflowClient.start(stub::run);
        assertTrue(CrashActivitiesImpl.FIRST_ATTEMPT_STARTED.await(20, TimeUnit.SECONDS));

        podA.close();
        engine.close();
        engine = null;

        try (Engine podBEngine = builder("engine-b").build().start();
             SdkHarness podB = new SdkHarness(podBEngine).worker(queue, w -> {
                 w.registerWorkflowImplementationTypes(CrashWorkflowImpl.class);
                 w.registerActivitiesImplementations(new CrashActivitiesImpl());
             })) {
            String result = podB.client.newUntypedWorkflowStub(id).getResult(30, TimeUnit.SECONDS, String.class);
            assertEquals("done on attempt 2", result);
        }
    }

    // A worker dies while its sticky task waits; the task moves to the normal queue and leaves no row behind.
    @Test
    void leavesNoTaskOnDeadStickyQueue() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(workflowCache(), "sticky queues need a workflow cache");
        String id = newId();
        InteractionWorkflows.Sleeper stub = newStub(InteractionWorkflows.Sleeper.class, id);
        io.temporal.client.WorkflowClient.start(stub::sleep, 3_000L);
        long deadline = System.currentTimeMillis() + 20_000;
        while (history(id).stream().noneMatch(e -> e.getEventType()
                == io.temporal.api.enums.v1.EventType.EVENT_TYPE_TIMER_STARTED)) {
            assertTrue(System.currentTimeMillis() < deadline, "the workflow did not start its timer");
            Thread.sleep(50);
        }
        sdk.killWorker();
        // The timer fires while no worker polls the sticky queue; the sticky timeout then moves the task.
        Thread.sleep(4_000);
        sdk.worker(taskQueue, EngineScenarios::registerAll);
        assertEquals("slept", io.temporal.client.WorkflowStub.fromTyped(stub).getResult(30, TimeUnit.SECONDS,
                String.class));
        try (java.sql.Connection c = connect();
             java.sql.PreparedStatement ps = c.prepareStatement("SELECT COUNT(*) FROM wf_tasks WHERE workflow_id = ?")) {
            ps.setString(1, id);
            try (java.sql.ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertEquals(0, rs.getInt(1), "task rows left for a completed workflow");
            }
        }
    }

    @ActivityInterface
    public interface CrashActivities {
        String work();
    }

    public static final class CrashActivitiesImpl implements CrashActivities {
        static final CountDownLatch FIRST_ATTEMPT_STARTED = new CountDownLatch(1);

        @Override
        public String work() {
            int attempt = Activity.getExecutionContext().getInfo().getAttempt();
            if (attempt == 1) {
                FIRST_ATTEMPT_STARTED.countDown();
                try {
                    Thread.sleep(60_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new IllegalStateException("pod died");
            }
            return "done on attempt " + attempt;
        }
    }

    @WorkflowInterface
    public interface CrashWorkflow {
        @WorkflowMethod
        String run();
    }

    public static final class CrashWorkflowImpl implements CrashWorkflow {
        @Override
        public String run() {
            return Workflow.newActivityStub(CrashActivities.class, ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(3))
                    .setRetryOptions(RetryOptions.newBuilder().setInitialInterval(Duration.ofMillis(100)).build())
                    .build()).work();
        }
    }
}
