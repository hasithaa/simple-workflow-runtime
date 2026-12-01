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

package io.ballerina.lib.workflow.loadtest;

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.UpdateMethod;
import io.temporal.workflow.UpdateValidatorMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;

// The workflow shapes the load driver runs. Each result is a string the driver's model predicts exactly from what it
// sent, so the verifier can check every run from the database alone.
public final class Templates {
    private Templates() {
    }

    static final String SINGLE = "single";
    static final String HUMAN_TASK = "humanTask";
    static final String EVENTS = "events";

    // ---------------------------------------------------------------- activities

    @ActivityInterface
    public interface Ops {
        // Fails `failures` times before succeeding; a negative count fails for good.
        int charge(String orderId, int step, int failures);

        void remind(String requestId, int reminder);

        String escalate(String requestId);
    }

    public static final class OpsImpl implements Ops {
        @Override
        public int charge(String orderId, int step, int failures) {
            if (failures < 0) {
                throw ApplicationFailure.newNonRetryableFailure("card declined for " + orderId, "Declined");
            }
            int attempt = Activity.getExecutionContext().getInfo().getAttempt();
            if (attempt <= failures) {
                throw ApplicationFailure.newFailure("gateway busy (attempt " + attempt + ")", "Busy");
            }
            return step;
        }

        @Override
        public void remind(String requestId, int reminder) {
        }

        @Override
        public String escalate(String requestId) {
            return "escalated";
        }
    }

    static Ops ops() {
        return Workflow.newActivityStub(Ops.class, ActivityOptions.newBuilder()
                .setStartToCloseTimeout(Duration.ofSeconds(10))
                .setRetryOptions(RetryOptions.newBuilder()
                        .setInitialInterval(Duration.ofMillis(100))
                        .setBackoffCoefficient(1.5)
                        .setMaximumAttempts(6)
                        .build())
                .build());
    }

    // ---------------------------------------------------------------- single: an order of charged steps

    public static final class OrderInput {
        public String orderId;
        // Null when the driver sends partial data.
        public Integer amount;
        public List<Integer> failures = new ArrayList<>();
    }

    @WorkflowInterface
    public interface Single {
        @WorkflowMethod
        String run(OrderInput input);
    }

    public static final class SingleImpl implements Single {
        @Override
        public String run(OrderInput input) {
            if (input.amount == null) {
                throw ApplicationFailure.newNonRetryableFailure("amount is missing", "InvalidInput");
            }
            Ops ops = ops();
            int steps = 0;
            for (int i = 0; i < input.failures.size(); i++) {
                steps += ops.charge(input.orderId, i + 1, input.failures.get(i)) > 0 ? 1 : 0;
            }
            return "OK " + input.orderId + " total=" + (input.amount * steps);
        }
    }

    // ---------------------------------------------------------------- humanTask: an approval with a deadline

    public static final class ApprovalInput {
        public String requestId;
        public long deadlineMs;
        public long reminderEveryMs;
    }

    public static final class Decision {
        // Null when the driver sends partial data.
        public String approver;
        public boolean approved;
    }

    @WorkflowInterface
    public interface HumanTask {
        @WorkflowMethod
        String run(ApprovalInput input);

        @UpdateMethod
        String decide(Decision decision);

        @UpdateValidatorMethod(updateName = "decide")
        void validateDecide(Decision decision);
    }

    // Result: "APPROVED by x reminders=n", "REJECTED by x reminders=n" or "ESCALATED reminders=n".
    public static final class HumanTaskImpl implements HumanTask {
        private Decision decision;
        // Set once the deadline passed: a decision arriving during escalation is refused, not silently dropped.
        private boolean escalating;

        @Override
        public String run(ApprovalInput input) {
            Ops ops = ops();
            long deadline = Workflow.currentTimeMillis() + input.deadlineMs;
            int reminders = 0;
            while (decision == null) {
                long remaining = deadline - Workflow.currentTimeMillis();
                if (remaining <= 0) {
                    escalating = true;
                    ops.escalate(input.requestId);
                    return "ESCALATED reminders=" + reminders;
                }
                if (!Workflow.await(Duration.ofMillis(Math.min(remaining, input.reminderEveryMs)),
                        () -> decision != null) && deadline - Workflow.currentTimeMillis() > 0) {
                    reminders++;
                    ops.remind(input.requestId, reminders);
                }
            }
            return (decision.approved ? "APPROVED by " : "REJECTED by ") + decision.approver
                    + " reminders=" + reminders;
        }

        @Override
        public String decide(Decision d) {
            decision = d;
            return "ACCEPTED";
        }

        @Override
        public void validateDecide(Decision d) {
            if (d == null || d.approver == null || d.approver.isBlank()) {
                throw new IllegalArgumentException("approver is missing");
            }
            if (decision != null) {
                throw new IllegalStateException("already decided by " + decision.approver);
            }
            if (escalating) {
                throw new IllegalStateException("the deadline passed; the request was escalated");
            }
        }
    }

    // ---------------------------------------------------------------- events: correlated shipment events

    public static final class ShipmentInput {
        public String shipmentId;
        public String correlationKey;
        public int expectedEvents;
        public long deadlineMs;
    }

    public static final class ShipmentEvent {
        public String eventId;
        public String correlationKey;
        public int seq;
        // Null when the driver sends partial data.
        public String type;
    }

    @WorkflowInterface
    public interface Events {
        @WorkflowMethod
        String run(ShipmentInput input);

        @SignalMethod
        void event(ShipmentEvent event);
    }

    // Result: "DELIVERED [types in seq order] dup=a wrong=b invalid=c" or "INCOMPLETE missing=[seqs] ...".
    public static final class EventsImpl implements Events {
        private final TreeMap<Integer, String> received = new TreeMap<>();
        private final Set<String> seen = new HashSet<>();
        private String correlationKey;
        private int duplicates;
        private int wrong;
        private int invalid;
        private final List<ShipmentEvent> early = new ArrayList<>();

        @Override
        public String run(ShipmentInput input) {
            correlationKey = input.correlationKey;
            early.forEach(this::accept);
            early.clear();
            Workflow.await(Duration.ofMillis(input.deadlineMs), () -> received.size() == input.expectedEvents);
            // The deadline and the last event can land in the same task; what was received decides.
            boolean complete = received.size() == input.expectedEvents;
            String counts = " dup=" + duplicates + " wrong=" + wrong + " invalid=" + invalid;
            if (complete) {
                return "DELIVERED " + new ArrayList<>(received.values()) + counts;
            }
            List<Integer> missing = new ArrayList<>();
            for (int seq = 1; seq <= input.expectedEvents; seq++) {
                if (!received.containsKey(seq)) {
                    missing.add(seq);
                }
            }
            return "INCOMPLETE missing=" + missing + counts;
        }

        @Override
        public void event(ShipmentEvent e) {
            if (correlationKey == null) {
                early.add(e);
            } else {
                accept(e);
            }
        }

        private void accept(ShipmentEvent e) {
            if (!seen.add(e.eventId)) {
                duplicates++;
            } else if (!correlationKey.equals(e.correlationKey)) {
                wrong++;
            } else if (e.type == null) {
                invalid++;
            } else {
                received.put(e.seq, e.type);
            }
        }
    }

    static Class<?>[] workflowTypes() {
        return new Class<?>[]{SingleImpl.class, HumanTaskImpl.class, EventsImpl.class};
    }
}
