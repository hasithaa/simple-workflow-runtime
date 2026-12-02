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
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

// Runs when SWR_PG_URL points at a Postgres database.
class PostgresEngineTest extends EngineScenarios {
    static final String URL = System.getenv().getOrDefault("SWR_PG_URL", "");

    @BeforeAll
    static void requirePostgres() {
        Assumptions.assumeTrue(!URL.isEmpty(), "set SWR_PG_URL to run the Postgres tests");
    }

    @Override
    protected Engine newEngine(String engineId, long retentionMs) {
        return Engine.builder()
                .postgres(URL, System.getenv("SWR_PG_USER"), System.getenv("SWR_PG_PASSWORD"))
                .engineId(engineId)
                .retention(retentionMs)
                .build();
    }

    static Engine postgresEngine(String engineId) {
        return Engine.builder()
                .postgres(URL, System.getenv("SWR_PG_USER"), System.getenv("SWR_PG_PASSWORD"))
                .engineId(engineId)
                .build();
    }

    // Pods of a new deployment start together on an empty database; only one may create the schema at a time.
    @Test
    void enginesStartTogetherOnEmptyDatabase() throws Exception {
        String database = "swr_fresh_" + Long.toHexString(System.nanoTime());
        String user = System.getenv("SWR_PG_USER");
        String password = System.getenv("SWR_PG_PASSWORD");
        try (java.sql.Connection c = java.sql.DriverManager.getConnection(URL, user, password);
             java.sql.Statement st = c.createStatement()) {
            st.execute("CREATE DATABASE " + database);
        }
        String freshUrl = URL.substring(0, URL.lastIndexOf('/') + 1) + database;
        int engines = 4;
        CountDownLatch go = new CountDownLatch(1);
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(engines);
        java.util.List<java.util.concurrent.Future<Engine>> started = new java.util.ArrayList<>();
        for (int i = 0; i < engines; i++) {
            String id = "fresh-" + i;
            started.add(pool.submit(() -> {
                go.await();
                return Engine.builder().postgres(freshUrl, user, password).engineId(id).build().start();
            }));
        }
        go.countDown();
        try {
            for (java.util.concurrent.Future<Engine> engine : started) {
                engine.get(60, TimeUnit.SECONDS).close();
            }
        } finally {
            pool.shutdownNow();
            try (java.sql.Connection c = java.sql.DriverManager.getConnection(URL, user, password);
                 java.sql.Statement st = c.createStatement()) {
                st.execute("DROP DATABASE IF EXISTS " + database + " WITH (FORCE)");
            }
        }
    }

    // A second engine on the same database with its own worker, as a second pod.
    @Test
    void secondEngineServesWorkflowsStartedOnFirst() {
        try (Engine other = postgresEngine("engine-b").start();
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
        try (Engine other = postgresEngine("engine-b").start();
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

        try (Engine podBEngine = postgresEngine("engine-b").start();
             SdkHarness podB = new SdkHarness(podBEngine).worker(queue, w -> {
                 w.registerWorkflowImplementationTypes(CrashWorkflowImpl.class);
                 w.registerActivitiesImplementations(new CrashActivitiesImpl());
             })) {
            String result = podB.client.newUntypedWorkflowStub(id).getResult(30, TimeUnit.SECONDS, String.class);
            assertEquals("done on attempt 2", result);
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
