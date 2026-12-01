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

import io.temporal.activity.ActivityOptions;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.workflow.Async;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Promise;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.UpdateMethod;
import io.temporal.workflow.UpdateValidatorMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

// Workflows for signals, queries, updates, children, continue-as-new and external signals.
final class InteractionWorkflows {
    private InteractionWorkflows() {
    }

    // Collects approvals by signal or update until "done"; its state is queryable throughout.
    @WorkflowInterface
    public interface Approval {
        @WorkflowMethod
        List<String> collect();

        @SignalMethod
        void approve(String who);

        @UpdateMethod
        int approveAndCount(String who);

        @UpdateValidatorMethod(updateName = "approveAndCount")
        void validateApprove(String who);

        @QueryMethod
        List<String> approvals();
    }

    public static final class ApprovalImpl implements Approval {
        private final List<String> approvals = new ArrayList<>();

        @Override
        public List<String> collect() {
            Workflow.await(() -> approvals.contains("done"));
            return approvals;
        }

        @Override
        public void approve(String who) {
            approvals.add(who);
        }

        @Override
        public int approveAndCount(String who) {
            // Waits on a durable timer inside the update handler, so acceptance and completion are separate tasks.
            Workflow.sleep(Duration.ofMillis(100));
            approvals.add(who);
            return approvals.size();
        }

        @Override
        public void validateApprove(String who) {
            if (who == null || who.isBlank()) {
                throw new IllegalArgumentException("approver is required");
            }
        }

        @Override
        public List<String> approvals() {
            return approvals;
        }
    }

    @WorkflowInterface
    public interface Parent {
        @WorkflowMethod
        String run(String name, boolean abandonChild);
    }

    public static final class ParentImpl implements Parent {
        @Override
        public String run(String name, boolean abandonChild) {
            String id = Workflow.getInfo().getWorkflowId();
            if (abandonChild) {
                // Leaves a long child behind; the default TERMINATE policy must end it when the parent closes.
                Sleeper child = Workflow.newChildWorkflowStub(Sleeper.class, ChildWorkflowOptions.newBuilder()
                        .setWorkflowId(id + "-sleeper")
                        .build());
                Promise<String> result = Async.function(child::sleep, 60_000L);
                WorkflowExecution started = Workflow.getWorkflowExecution(child).get();
                return "left " + started.getWorkflowId();
            }
            TestWorkflows.Greeter child = Workflow.newChildWorkflowStub(TestWorkflows.Greeter.class,
                    ChildWorkflowOptions.newBuilder().setWorkflowId(id + "-child").build());
            return "parent got: " + child.greet(name);
        }
    }

    @WorkflowInterface
    public interface Sleeper {
        @WorkflowMethod
        String sleep(long millis);
    }

    public static final class SleeperImpl implements Sleeper {
        @Override
        public String sleep(long millis) {
            Workflow.sleep(Duration.ofMillis(millis));
            return "slept";
        }
    }

    @WorkflowInterface
    public interface Countdown {
        @WorkflowMethod
        int count(int remaining, int runs);
    }

    public static final class CountdownImpl implements Countdown {
        @Override
        public int count(int remaining, int runs) {
            if (remaining == 0) {
                return runs;
            }
            Workflow.sleep(Duration.ofMillis(10));
            Workflow.continueAsNew(remaining - 1, runs + 1);
            return -1;
        }
    }

    @WorkflowInterface
    public interface Notifier {
        @WorkflowMethod
        void notify(String targetWorkflowId, String who);
    }

    public static final class NotifierImpl implements Notifier {
        @Override
        public void notify(String targetWorkflowId, String who) {
            Approval target = Workflow.newExternalWorkflowStub(Approval.class, targetWorkflowId);
            target.approve(who);
        }
    }

    // Runs several activities so later workflow tasks go to the worker's sticky queue.
    @WorkflowInterface
    public interface Steps {
        @WorkflowMethod
        String run(int steps);
    }

    public static final class StepsImpl implements Steps {
        @Override
        public String run(int steps) {
            TestWorkflows.Greetings greetings = Workflow.newActivityStub(TestWorkflows.Greetings.class,
                    ActivityOptions.newBuilder().setStartToCloseTimeout(Duration.ofSeconds(5)).build());
            StringBuilder out = new StringBuilder();
            for (int i = 0; i < steps; i++) {
                out.append(greetings.hello(Workflow.getInfo().getWorkflowId(), "s" + i)).append(';');
            }
            return out.toString();
        }
    }

    static final io.temporal.common.SearchAttributeKey<String> STAGE =
            io.temporal.common.SearchAttributeKey.forKeyword("Stage");

    // Marks its progress in a custom search attribute.
    @WorkflowInterface
    public interface Tagged {
        @WorkflowMethod
        String run();

        @SignalMethod
        void finish();
    }

    public static final class TaggedImpl implements Tagged {
        private boolean finished;

        @Override
        public String run() {
            Workflow.upsertTypedSearchAttributes(STAGE.valueSet("started"));
            Workflow.await(() -> finished);
            Workflow.upsertTypedSearchAttributes(STAGE.valueSet("done"));
            return "tagged";
        }

        @Override
        public void finish() {
            finished = true;
        }
    }

    static final ParentClosePolicy DEFAULT_POLICY = ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE;
}
