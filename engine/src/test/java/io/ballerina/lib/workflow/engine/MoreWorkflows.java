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
import io.temporal.activity.ActivityCancellationType;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityOptions;
import io.temporal.activity.LocalActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.failure.ChildWorkflowFailure;
import io.temporal.failure.TimeoutFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Promise;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

// Workflows for the scenarios beyond the basics: markers, cancellation, timeouts, retries, child failures and the
// races between signals and a closing workflow. Every one is also replayed from its history after its test.
final class MoreWorkflows {
    private MoreWorkflows() {
    }

    static final Class<?>[] IMPLEMENTATIONS = {MarkersImpl.class, TimersImpl.class, CancelActivityImpl.class,
            HeartbeatTimeoutImpl.class, ScheduleToStartImpl.class, RetriedImpl.class, FailingChildImpl.class,
            ChildFailureImpl.class, ChildCancelImpl.class, CollectorImpl.class, CounterImpl.class,
            CleanupOnCancelImpl.class, EchoImpl.class, MemoImpl.class};

    @ActivityInterface
    public interface Acts {
        String echo(String value);

        // Heartbeats until cancelled; the heartbeat then throws, which reports the cancellation.
        String waitForCancel();

        // Sleeps without heartbeating on attempt 1, so a heartbeat timeout retries it.
        String silentFirstAttempt(long sleepMs);

        String cleanup(String what);
    }

    public static final class ActsImpl implements Acts {
        @Override
        public String echo(String value) {
            return value;
        }

        @Override
        public String waitForCancel() {
            for (int i = 0; i < 300; i++) {
                // Rethrowing the cancellation reports the activity as cancelled, not completed.
                Activity.getExecutionContext().heartbeat(i);
                sleep(100);
            }
            return "not cancelled";
        }

        @Override
        public String silentFirstAttempt(long sleepMs) {
            int attempt = Activity.getExecutionContext().getInfo().getAttempt();
            if (attempt == 1) {
                sleep(sleepMs);
            }
            return "attempt " + attempt;
        }

        @Override
        public String cleanup(String what) {
            return "cleaned " + what;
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

    static Acts acts(Duration startToClose) {
        return Workflow.newActivityStub(Acts.class, ActivityOptions.newBuilder()
                .setStartToCloseTimeout(startToClose)
                .setRetryOptions(RetryOptions.newBuilder().setInitialInterval(Duration.ofMillis(100)).build())
                .build());
    }

    // ---------------------------------------------------------------- markers

    @WorkflowInterface
    public interface Markers {
        @WorkflowMethod
        String run(int sideEffects);
    }

    // Local activity, side effects, mutable side effect, version marker, deterministic random and UUID: every
    // marker kind, which replay must read back instead of re-running.
    public static final class MarkersImpl implements Markers {
        @Override
        public String run(int sideEffects) {
            Acts local = Workflow.newLocalActivityStub(Acts.class, LocalActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(5)).build());
            String echoed = local.echo("local");
            int sum = 0;
            for (int i = 0; i < sideEffects; i++) {
                int value = i;
                sum += Workflow.sideEffect(Integer.class, () -> value);
            }
            int mutable = Workflow.mutableSideEffect("m", Integer.class, Objects::equals, () -> 7);
            int version = Workflow.getVersion("change-1", Workflow.DEFAULT_VERSION, 1);
            int random = Workflow.newRandom().nextInt(1000);
            String uuid = Workflow.randomUUID().toString();
            return echoed + " sum=" + sum + " mutable=" + mutable + " version=" + version + " random=" + (random >= 0)
                    + " uuid=" + (uuid.length() == 36);
        }
    }

    // ---------------------------------------------------------------- timers

    @WorkflowInterface
    public interface Timers {
        @WorkflowMethod
        String run();

        @SignalMethod
        void poke();
    }

    // A cancelled timer, an await that times out, an await that a signal satisfies, and a race of two timers.
    public static final class TimersImpl implements Timers {
        private boolean poked;

        @Override
        public String run() {
            Promise<?>[] longTimer = new Promise<?>[1];
            CancellationScope scope = Workflow.newCancellationScope(
                    () -> longTimer[0] = Workflow.newTimer(Duration.ofHours(1)));
            scope.run();
            Workflow.sleep(Duration.ofMillis(100));
            scope.cancel();
            boolean cancelled;
            try {
                longTimer[0].get();
                cancelled = false;
            } catch (CanceledFailure e) {
                cancelled = true;
            }
            boolean timedOut = !Workflow.await(Duration.ofMillis(200), () -> false);
            boolean signalled = Workflow.await(Duration.ofMinutes(1), () -> poked);
            Promise<Void> fast = Workflow.newTimer(Duration.ofMillis(100));
            Promise<Void> slow = Workflow.newTimer(Duration.ofHours(1));
            Promise.anyOf(fast, slow).get();
            return "cancelled=" + cancelled + " timedOut=" + timedOut + " signalled=" + signalled + " fastFirst="
                    + fast.isCompleted();
        }

        @Override
        public void poke() {
            poked = true;
        }
    }

    // ---------------------------------------------------------------- activity cancellation and timeouts

    @WorkflowInterface
    public interface CancelActivity {
        @WorkflowMethod
        String run();
    }

    // The workflow cancels its own running activity and waits until the activity has seen the cancellation.
    public static final class CancelActivityImpl implements CancelActivity {
        @Override
        public String run() {
            Acts acts = Workflow.newActivityStub(Acts.class, ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(30))
                    .setHeartbeatTimeout(Duration.ofSeconds(2))
                    .setCancellationType(ActivityCancellationType.WAIT_CANCELLATION_COMPLETED)
                    .build());
            Promise<?>[] result = new Promise<?>[1];
            CancellationScope scope = Workflow.newCancellationScope(
                    () -> result[0] = Async.function(acts::waitForCancel));
            scope.run();
            Workflow.sleep(Duration.ofMillis(500));
            scope.cancel();
            try {
                result[0].get();
                return "completed";
            } catch (ActivityFailure e) {
                return e.getCause() instanceof CanceledFailure ? "cancelled" : "failed " + e.getCause();
            }
        }
    }

    @WorkflowInterface
    public interface HeartbeatTimeout {
        @WorkflowMethod
        String run();
    }

    public static final class HeartbeatTimeoutImpl implements HeartbeatTimeout {
        @Override
        public String run() {
            Acts acts = Workflow.newActivityStub(Acts.class, ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(30))
                    .setHeartbeatTimeout(Duration.ofSeconds(1))
                    .setRetryOptions(RetryOptions.newBuilder().setInitialInterval(Duration.ofMillis(100)).build())
                    .build());
            return acts.silentFirstAttempt(4000);
        }
    }

    @WorkflowInterface
    public interface ScheduleToStart {
        @WorkflowMethod
        String run(String unservedQueue);
    }

    // Nobody polls the activity's queue, so its schedule-to-start timeout fires.
    public static final class ScheduleToStartImpl implements ScheduleToStart {
        @Override
        public String run(String unservedQueue) {
            Acts acts = Workflow.newActivityStub(Acts.class, ActivityOptions.newBuilder()
                    .setTaskQueue(unservedQueue)
                    .setScheduleToStartTimeout(Duration.ofSeconds(1))
                    .setStartToCloseTimeout(Duration.ofSeconds(5))
                    .setRetryOptions(RetryOptions.newBuilder().setMaximumAttempts(1).build())
                    .build());
            try {
                acts.echo("never");
                return "ran";
            } catch (ActivityFailure e) {
                return e.getCause() instanceof TimeoutFailure t ? "timeout " + t.getTimeoutType() : "failed " + e;
            }
        }
    }

    // ---------------------------------------------------------------- workflow retries and children

    @WorkflowInterface
    public interface Retried {
        @WorkflowMethod
        String run();
    }

    // Fails its first attempt; the start's retry policy runs it again as a new run.
    public static final class RetriedImpl implements Retried {
        @Override
        public String run() {
            int attempt = Workflow.getInfo().getAttempt();
            if (attempt == 1) {
                throw ApplicationFailure.newFailure("first attempt fails", "Transient");
            }
            return "attempt " + attempt;
        }
    }

    @WorkflowInterface
    public interface FailingChild {
        @WorkflowMethod
        String run(String reason);
    }

    public static final class FailingChildImpl implements FailingChild {
        @Override
        public String run(String reason) {
            throw ApplicationFailure.newNonRetryableFailure(reason, "ChildFailed");
        }
    }

    @WorkflowInterface
    public interface ChildFailure {
        @WorkflowMethod
        String run();
    }

    public static final class ChildFailureImpl implements ChildFailure {
        @Override
        public String run() {
            FailingChild child = Workflow.newChildWorkflowStub(FailingChild.class);
            try {
                child.run("boom");
                return "child succeeded";
            } catch (ChildWorkflowFailure e) {
                return "child failed: " + ((ApplicationFailure) e.getCause()).getOriginalMessage();
            }
        }
    }

    @WorkflowInterface
    public interface ChildCancel {
        @WorkflowMethod
        String run();
    }

    // Starts a long-sleeping child, then cancels it from the parent.
    public static final class ChildCancelImpl implements ChildCancel {
        @Override
        public String run() {
            Promise<?>[] result = new Promise<?>[1];
            Object[] child = new Object[1];
            CancellationScope scope = Workflow.newCancellationScope(() -> {
                InteractionWorkflows.Sleeper stub = Workflow.newChildWorkflowStub(InteractionWorkflows.Sleeper.class,
                        ChildWorkflowOptions.newBuilder().build());
                child[0] = stub;
                result[0] = Async.function(stub::sleep, 3_600_000L);
            });
            scope.run();
            // Cancel only once the child runs, so the cancellation reaches a started child.
            Workflow.getWorkflowExecution(child[0]).get();
            Workflow.sleep(Duration.ofMillis(300));
            scope.cancel();
            try {
                result[0].get();
                return "child completed";
            } catch (ChildWorkflowFailure e) {
                return e.getCause() instanceof CanceledFailure ? "child cancelled" : "child failed " + e.getCause();
            }
        }
    }

    // ---------------------------------------------------------------- signals racing a closing workflow

    @WorkflowInterface
    public interface Collector {
        @WorkflowMethod
        List<String> run();

        @SignalMethod
        void add(String value);
    }

    // Completes as soon as it has one signal; a signal that arrives while that workflow task runs must still be seen
    // (Temporal refuses the completion and hands the new events to another workflow task).
    public static final class CollectorImpl implements Collector {
        private final List<String> values = new ArrayList<>();

        @Override
        public List<String> run() {
            Workflow.await(() -> !values.isEmpty());
            return values;
        }

        @Override
        public void add(String value) {
            values.add(value);
        }
    }

    @WorkflowInterface
    public interface Counter {
        @WorkflowMethod
        int run(int total, int perRun, int target);

        @SignalMethod
        void add(int amount);

        @QueryMethod
        int total();
    }

    // Continues as new every perRun signals, carrying the total; signals arriving around each continue-as-new must
    // all land in some run.
    public static final class CounterImpl implements Counter {
        private int total;
        private int received;

        @Override
        public int run(int startTotal, int perRun, int target) {
            total = startTotal;
            Workflow.await(() -> total >= target || received >= perRun);
            if (total >= target) {
                return total;
            }
            Counter next = Workflow.newContinueAsNewStub(Counter.class);
            next.run(total, perRun, target);
            return -1;
        }

        @Override
        public void add(int amount) {
            total += amount;
            received++;
        }

        @Override
        public int total() {
            return total;
        }
    }

    // ---------------------------------------------------------------- cancellation with cleanup, payloads, memo

    @WorkflowInterface
    public interface CleanupOnCancel {
        @WorkflowMethod
        String run();
    }

    // On cancellation, runs a cleanup activity in a detached scope before reporting the cancellation.
    public static final class CleanupOnCancelImpl implements CleanupOnCancel {
        @Override
        public String run() {
            Acts acts = acts(Duration.ofSeconds(5));
            try {
                Workflow.sleep(Duration.ofHours(1));
                return "slept";
            } catch (CanceledFailure e) {
                String[] cleaned = new String[1];
                Workflow.newDetachedCancellationScope(() -> cleaned[0] = acts.cleanup("order")).run();
                throw e;
            }
        }
    }

    @WorkflowInterface
    public interface Echo {
        @WorkflowMethod
        String run(String value);
    }

    // Sends its input through an activity and back, for payload sizes.
    public static final class EchoImpl implements Echo {
        @Override
        public String run(String value) {
            return acts(Duration.ofSeconds(10)).echo(value);
        }
    }

    @WorkflowInterface
    public interface MemoWorkflow {
        @WorkflowMethod
        String run();

        @SignalMethod
        void finish();
    }

    // Changes its memo while running.
    public static final class MemoImpl implements MemoWorkflow {
        private boolean finished;

        @Override
        public String run() {
            Workflow.upsertMemo(Map.of("stage", "approved"));
            Workflow.await(() -> finished);
            return "done";
        }

        @Override
        public void finish() {
            finished = true;
        }
    }
}
