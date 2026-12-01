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

import io.ballerina.lib.workflow.engine.core.Versioning;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityOptions;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.enums.v1.WorkerDeploymentVersionStatus;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.SetWorkerDeploymentCurrentVersionRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.common.VersioningBehavior;
import io.temporal.common.WorkerDeploymentVersion;
import io.temporal.common.WorkflowExecutionHistory;
import io.temporal.testing.WorkflowReplayer;
import io.temporal.worker.WorkerDeploymentOptions;
import io.temporal.worker.WorkerOptions;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import io.temporal.workflow.WorkflowVersioningBehavior;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

// Two versions of one integration on one task queue, as during a rolling deployment.
@Timeout(value = 90, unit = TimeUnit.SECONDS)
abstract class VersioningScenarios {
    static final String DEPLOYMENT = "orders";

    protected Engine engine;
    protected String taskQueue;
    protected String deployment;
    private final List<SdkHarness> pods = new ArrayList<>();
    private SdkHarness client;

    protected abstract Engine.Builder engineBuilder();

    @BeforeEach
    void startEngine() {
        // A deployment per test keeps versions of different tests apart in a shared database.
        deployment = DEPLOYMENT + "-" + UUID.randomUUID();
        engine = engineBuilder().replayVerifier(VersioningScenarios::replaysOnV2).build().start();
        taskQueue = "tq-" + UUID.randomUUID();
        client = new SdkHarness(engine);
    }

    @AfterEach
    void stopEngine() {
        pods.forEach(SdkHarness::close);
        client.close();
        engine.close();
    }

    // ---------------------------------------------------------------- workflows of two versions

    @ActivityInterface
    public interface WhoAmI {
        String whoAmI();
    }

    @WorkflowInterface
    public interface Order {
        @WorkflowMethod
        String run();

        @SignalMethod
        void go();

        @QueryMethod
        String version();
    }

    // Same commands in both versions, so a v1 history replays on v2.
    public abstract static class OrderBase implements Order {
        private boolean go;

        abstract String me();

        @Override
        public String run() {
            Workflow.await(() -> go);
            String activity = Workflow.newActivityStub(WhoAmI.class, ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(10)).build()).whoAmI();
            return "wf-" + me() + "/act-" + activity;
        }

        @Override
        public void go() {
            go = true;
        }

        @Override
        public String version() {
            return me();
        }
    }

    public static final class OrderV1 extends OrderBase {
        @Override
        String me() {
            return "v1";
        }
    }

    public static final class OrderV2 extends OrderBase {
        @Override
        String me() {
            return "v2";
        }
    }

    @WorkflowInterface
    public interface Changed {
        @WorkflowMethod
        String run();

        @SignalMethod
        void go();
    }

    public static final class ChangedV1 implements Changed {
        private boolean go;

        @Override
        public String run() {
            Workflow.sleep(Duration.ofMillis(1));
            Workflow.await(() -> go);
            return "v1";
        }

        @Override
        public void go() {
            go = true;
        }
    }

    // Runs an activity where v1 started a timer: a v1 history conflicts with this code on replay. (Code added after
    // the end of a recorded history would replay fine, as the SDK treats it as new.)
    public static final class ChangedV2 implements Changed {
        private boolean go;

        @Override
        public String run() {
            Workflow.newActivityStub(WhoAmI.class, ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(10)).build()).whoAmI();
            Workflow.await(() -> go);
            return "v2";
        }

        @Override
        public void go() {
            go = true;
        }
    }

    @WorkflowInterface
    public interface Floating {
        @WorkflowMethod
        String run();

        @SignalMethod
        void go();
    }

    public abstract static class FloatingBase implements Floating {
        private boolean go;

        abstract String me();

        @Override
        @WorkflowVersioningBehavior(VersioningBehavior.AUTO_UPGRADE)
        public String run() {
            Workflow.await(() -> go);
            return me();
        }

        @Override
        public void go() {
            go = true;
        }
    }

    public static final class FloatingV1 extends FloatingBase {
        @Override
        String me() {
            return "v1";
        }
    }

    public static final class FloatingV2 extends FloatingBase {
        @Override
        String me() {
            return "v2";
        }
    }

    static String replaysOnV2(String deployment, String buildId, String workflowId, String type,
                              io.temporal.api.history.v1.History history) {
        try {
            WorkflowReplayer.replayWorkflowExecution(new WorkflowExecutionHistory(history, workflowId),
                    OrderV2.class, ChangedV2.class, FloatingV2.class);
            return null;
        } catch (Exception e) {
            return e.getClass().getSimpleName() + ": " + e.getMessage();
        }
    }

    private SdkHarness pod(String build) {
        boolean v1 = build.equals("v1");
        SdkHarness pod = new SdkHarness(engine).worker(taskQueue, WorkerOptions.newBuilder()
                .setDeploymentOptions(WorkerDeploymentOptions.newBuilder()
                        .setUseVersioning(true)
                        .setVersion(new WorkerDeploymentVersion(deployment, build))
                        .setDefaultVersioningBehavior(VersioningBehavior.PINNED)
                        .build())
                .build(), w -> {
                    if (v1) {
                        w.registerWorkflowImplementationTypes(OrderV1.class, ChangedV1.class, FloatingV1.class);
                    } else {
                        w.registerWorkflowImplementationTypes(OrderV2.class, ChangedV2.class, FloatingV2.class);
                    }
                    w.registerActivitiesImplementations((WhoAmI) () -> build);
                });
        pods.add(pod);
        return pod;
    }

    private <T> T start(Class<T> type, String id, java.util.function.Function<T, Runnable> method) {
        T stub = client.client.newWorkflowStub(type, WorkflowOptions.newBuilder()
                .setTaskQueue(taskQueue).setWorkflowId(id).build());
        WorkflowClient.start(() -> method.apply(stub).run());
        return stub;
    }

    private String pinnedBuild(String workflowId) {
        var info = client.stubs.blockingStub().describeWorkflowExecution(DescribeWorkflowExecutionRequest
                .newBuilder().setNamespace("default")
                .setExecution(WorkflowExecution.newBuilder().setWorkflowId(workflowId)).build())
                .getWorkflowExecutionInfo();
        return info.hasVersioningInfo() ? info.getVersioningInfo().getDeploymentVersion().getBuildId() : "";
    }

    private Versioning.DeploymentInfo deploymentInfo() {
        return engine.versioning().describe(engine.namespace("default").id(), deployment);
    }

    private WorkerDeploymentVersionStatus status(String build) {
        return deploymentInfo().versions().stream().filter(v -> v.buildId().equals(build)).findFirst()
                .orElseThrow().status();
    }

    private static void await(String what, BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + 30_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    private void awaitCurrent(String build) {
        await("current version " + build, () -> {
            try {
                return build.equals(deploymentInfo().currentBuildId());
            } catch (RuntimeException e) {
                return false;
            }
        });
    }

    // ---------------------------------------------------------------- scenarios

    @Test
    void pinnedRunsStayOnTheirVersion() {
        pod("v1");
        Order a = start(Order.class, "a-" + UUID.randomUUID(), s -> s::run);
        String aId = WorkflowStub.fromTyped(a).getExecution().getWorkflowId();
        await("a pinned", () -> "v1".equals(pinnedBuild(aId)));

        pod("v2");
        awaitCurrent("v2");
        Order b = start(Order.class, "b-" + UUID.randomUUID(), s -> s::run);
        String bId = WorkflowStub.fromTyped(b).getExecution().getWorkflowId();
        await("b pinned", () -> "v2".equals(pinnedBuild(bId)));
        assertEquals(WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, status("v1"));

        // Workflow code, queries and activities of each run stay on its version.
        assertEquals("v1", a.version());
        assertEquals("v2", b.version());
        a.go();
        b.go();
        assertEquals("wf-v1/act-v1", WorkflowStub.fromTyped(a).getResult(String.class));
        assertEquals("wf-v2/act-v2", WorkflowStub.fromTyped(b).getResult(String.class));
        assertEquals(WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED, status("v1"));
        assertEquals(WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, status("v2"));
    }

    @Test
    void autoUpgradeRunsMoveToCurrentVersion() {
        pod("v1");
        Floating f = start(Floating.class, "f-" + UUID.randomUUID(), s -> s::run);
        String fId = WorkflowStub.fromTyped(f).getExecution().getWorkflowId();
        await("first task done", () -> client.client.fetchHistory(fId).getHistory().getEventsCount() >= 4);
        assertEquals("", pinnedBuild(fId));
        pod("v2");
        awaitCurrent("v2");
        f.go();
        assertEquals("v2", WorkflowStub.fromTyped(f).getResult(String.class));
    }

    @Test
    void safeUpgradeMovesRunsThatReplay() {
        SdkHarness v1 = pod("v1");
        Order a = start(Order.class, "a-" + UUID.randomUUID(), s -> s::run);
        Changed c = start(Changed.class, "c-" + UUID.randomUUID(), s -> s::run);
        String aId = WorkflowStub.fromTyped(a).getExecution().getWorkflowId();
        String cId = WorkflowStub.fromTyped(c).getExecution().getWorkflowId();
        await("runs pinned", () -> "v1".equals(pinnedBuild(aId)) && "v1".equals(pinnedBuild(cId)));
        await("c's timer fired", () -> client.client.fetchHistory(cId).getEvents().stream()
                .anyMatch(e -> e.getEventType() == io.temporal.api.enums.v1.EventType.EVENT_TYPE_TIMER_FIRED));

        // The rollout replaces v1's pods: v2 comes up, v1 goes away.
        pod("v2");
        awaitCurrent("v2");
        v1.close();
        String namespaceId = engine.namespace("default").id();
        engine.versioning().upgradeOnce(new Versioning.Version(namespaceId, deployment, "v2"));

        assertEquals("v2", pinnedBuild(aId));
        a.go();
        assertEquals("wf-v2/act-v2", WorkflowStub.fromTyped(a).getResult(String.class));

        assertEquals("v1", pinnedBuild(cId));
        String cRun = WorkflowStub.fromTyped(c).getExecution().getRunId();
        assertTrue(engine.versioning().upgradeFailures(namespaceId).stream()
                .anyMatch(f -> f.runId().equals(cRun) && f.toBuild().equals("v2")));
        assertEquals(WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, status("v1"));
        WorkflowStub.fromTyped(c).terminate("test done");
    }

    @Test
    void manualPromotionStopsAutomaticPromotion() {
        pod("v1");
        awaitCurrent("v1");
        pod("v2");
        awaitCurrent("v2");
        client.stubs.blockingStub().setWorkerDeploymentCurrentVersion(SetWorkerDeploymentCurrentVersionRequest
                .newBuilder().setNamespace("default").setDeploymentName(deployment).setBuildId("v1").build());
        awaitCurrent("v1");
        assertTrue(deploymentInfo().manual());

        Order r = start(Order.class, "r-" + UUID.randomUUID(), s -> s::run);
        r.go();
        assertEquals("wf-v1/act-v1", WorkflowStub.fromTyped(r).getResult(String.class));
        pod("v3");
        await("v3 recorded", () -> deploymentInfo().versions().size() == 3);
        assertEquals("v1", deploymentInfo().currentBuildId());
    }
}
