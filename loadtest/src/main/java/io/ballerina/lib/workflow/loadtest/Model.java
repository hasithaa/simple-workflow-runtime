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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

// Generates one instance's script (timed actions, with fault patterns) and predicts its outcome exactly. Timing keeps
// every expectation exact: on-time actions land well before deadlines, late ones well after, and extra events are
// sent before the event that completes a shipment.
final class Model {
    private static final long MARGIN_MS = 1500;
    private static final String[] NAMES = {"ann", "bob", "cy", "dee", "eve", "fay", "gus", "hal"};
    private static final String[] EVENT_TYPES = {"PICKED", "PACKED", "LOADED", "IN_TRANSIT", "OUT_FOR_DELIVERY",
            "DELIVERED", "SIGNED"};

    private Model() {
    }

    static Ledger.Instance generate(Plan plan, String template, int index) {
        Random rnd = new Random(plan.seed * 1_000_003L + index);
        Ledger.Instance in = new Ledger.Instance();
        in.template = template;
        in.workflowId = "lt-" + template + "-" + plan.seed + "-" + index;
        switch (template) {
            case Templates.SINGLE -> single(plan, rnd, in);
            case Templates.HUMAN_TASK -> humanTask(plan, rnd, in);
            case Templates.EVENTS -> events(plan, rnd, in);
            default -> throw new IllegalArgumentException("unknown template " + template);
        }
        in.actions.sort(Comparator.comparingLong(a -> a.atMs));
        return in;
    }

    private static boolean roll(Random rnd, double probability) {
        return probability > 0 && rnd.nextDouble() < probability;
    }

    // ---------------------------------------------------------------- single

    private static void single(Plan plan, Random rnd, Ledger.Instance in) {
        Plan.Single cfg = plan.templates.single;
        Templates.OrderInput input = new Templates.OrderInput();
        input.orderId = "order-" + Math.abs(rnd.nextInt(1_000_000));
        int steps = cfg.minSteps + rnd.nextInt(cfg.maxSteps - cfg.minSteps + 1);
        for (int i = 0; i < steps; i++) {
            input.failures.add(0);
        }
        input.amount = 1 + rnd.nextInt(500);
        if (roll(rnd, plan.faults.transientFailure)) {
            input.failures.set(rnd.nextInt(steps), 1 + rnd.nextInt(3));
            in.faults.add("transientFailure");
        }
        boolean permanent = roll(rnd, plan.faults.permanentFailure);
        if (permanent) {
            input.failures.set(rnd.nextInt(steps), -1);
            in.faults.add("permanentFailure");
        }
        boolean partial = roll(rnd, plan.faults.partial);
        if (partial) {
            input.amount = null;
            in.faults.add("partial");
        }
        in.actions.add(Ledger.Action.start(0, input));
        if (partial) {
            in.expected.status = "FAILED";
            in.expected.failureType = "InvalidInput";
        } else if (permanent) {
            in.expected.status = "FAILED";
            in.expected.failureType = "Declined";
        } else {
            in.expected.status = "COMPLETED";
            in.expected.result = "OK " + input.orderId + " total=" + (input.amount * steps);
        }
    }

    // ---------------------------------------------------------------- humanTask

    private static void humanTask(Plan plan, Random rnd, Ledger.Instance in) {
        long deadline = Plan.millis(plan.templates.humanTask.deadline);
        if (deadline < 2 * MARGIN_MS + 500) {
            throw new IllegalArgumentException("templates.humanTask.deadline must be at least "
                    + (2 * MARGIN_MS + 500) + "ms");
        }
        Templates.ApprovalInput input = new Templates.ApprovalInput();
        input.requestId = "req-" + Math.abs(rnd.nextInt(1_000_000));
        input.deadlineMs = deadline;
        input.reminderEveryMs = Plan.millis(plan.templates.humanTask.reminderEvery);
        in.actions.add(Ledger.Action.start(0, input));

        Templates.Decision decision = new Templates.Decision();
        decision.approver = NAMES[rnd.nextInt(NAMES.length)];
        decision.approved = rnd.nextBoolean();
        boolean late = roll(rnd, plan.faults.late);
        long decideAt = late ? deadline + MARGIN_MS : 300 + (long) (rnd.nextDouble() * (deadline - MARGIN_MS - 300));
        if (roll(rnd, plan.faults.partial)) {
            // Sent while the task is open: before the decision, or before the deadline when the decision is late.
            Templates.Decision partial = new Templates.Decision();
            partial.approved = decision.approved;
            long partialAt = late ? 100 + (long) (rnd.nextDouble() * (deadline - MARGIN_MS - 100))
                    : Math.max(100, decideAt - 200);
            in.actions.add(Ledger.Action.update(partialAt, in.workflowId, partial, "rejected"));
            in.faults.add("partial");
        }
        // A late decision finds the run closed, or still escalating, which refuses it.
        in.actions.add(Ledger.Action.update(decideAt, in.workflowId, decision, late ? "not_found|rejected" : "ok"));
        if (late) {
            in.faults.add("late");
        } else if (roll(rnd, plan.faults.duplicate)) {
            // The run closes right after the first decision, so a second one is rejected or finds it closed.
            in.actions.add(Ledger.Action.update(decideAt + 100, in.workflowId, decision, "rejected|not_found"));
            in.faults.add("duplicate");
        }
        if (roll(rnd, plan.faults.wrongCorrelation)) {
            in.actions.add(Ledger.Action.update(100 + rnd.nextInt(1000), in.workflowId + "-unknown", decision,
                    "not_found"));
            in.faults.add("wrongCorrelation");
        }
        in.expected.status = "COMPLETED";
        in.expected.resultPrefix = late ? "ESCALATED reminders="
                : (decision.approved ? "APPROVED by " : "REJECTED by ") + decision.approver + " reminders=";
    }

    // ---------------------------------------------------------------- events

    private static void events(Plan plan, Random rnd, Ledger.Instance in) {
        Plan.Events cfg = plan.templates.events;
        long window = Plan.millis(cfg.window);
        long deadline = Plan.millis(cfg.deadline);
        if (deadline - window < 2 * MARGIN_MS) {
            throw new IllegalArgumentException("templates.events.deadline must exceed window by "
                    + (2 * MARGIN_MS) + "ms");
        }
        int k = cfg.minEvents + rnd.nextInt(cfg.maxEvents - cfg.minEvents + 1);
        Templates.ShipmentInput input = new Templates.ShipmentInput();
        input.shipmentId = "ship-" + Math.abs(rnd.nextInt(1_000_000));
        input.correlationKey = "ck-" + Long.toHexString(rnd.nextLong());
        input.expectedEvents = k;
        input.deadlineMs = deadline;
        in.actions.add(Ledger.Action.start(0, input));

        List<Long> offsets = new ArrayList<>();
        for (int i = 0; i < k; i++) {
            offsets.add(100 + (long) (rnd.nextDouble() * (window - 100)));
        }
        Collections.sort(offsets);
        List<Integer> order = new ArrayList<>();
        for (int seq = 1; seq <= k; seq++) {
            order.add(seq);
        }
        if (k > 1 && roll(rnd, plan.faults.reorder)) {
            do {
                Collections.shuffle(order, rnd);
            } while (isSorted(order));
            in.faults.add("reorder");
        }
        int lateSeq = roll(rnd, plan.faults.late) ? 1 + rnd.nextInt(k) : -1;
        if (lateSeq > 0) {
            in.faults.add("late");
        }
        List<Templates.ShipmentEvent> valid = new ArrayList<>();
        List<Long> validAt = new ArrayList<>();
        long last = 0;
        for (int i = 0; i < k; i++) {
            int seq = order.get(i);
            Templates.ShipmentEvent e = event(in, input.correlationKey, seq, EVENT_TYPES[(seq - 1) % EVENT_TYPES.length],
                    i);
            if (seq == lateSeq) {
                in.actions.add(Ledger.Action.signal(deadline + MARGIN_MS, in.workflowId, e, "not_found"));
            } else {
                in.actions.add(Ledger.Action.signal(offsets.get(i), in.workflowId, e, "ok"));
                valid.add(e);
                validAt.add(offsets.get(i));
                last = Math.max(last, offsets.get(i));
            }
        }
        // Extra events go out before the event that completes the shipment, so the run counts them.
        long extrasBefore = lateSeq > 0 ? window : last;
        int duplicates = 0;
        int wrong = 0;
        int invalid = 0;
        if (roll(rnd, plan.faults.duplicate)) {
            for (int i = 0; i < valid.size(); i++) {
                if (validAt.get(i) + 2 < extrasBefore) {
                    in.actions.add(Ledger.Action.signal(between(rnd, validAt.get(i), extrasBefore), in.workflowId,
                            valid.get(i), "ok"));
                    duplicates++;
                    in.faults.add("duplicate");
                    break;
                }
            }
        }
        if (roll(rnd, plan.faults.partial) && extrasBefore > 60) {
            Templates.ShipmentEvent e = event(in, input.correlationKey, 1 + rnd.nextInt(k), null, 100);
            in.actions.add(Ledger.Action.signal(between(rnd, 50, extrasBefore), in.workflowId, e, "ok"));
            invalid++;
            in.faults.add("partial");
        }
        if (roll(rnd, plan.faults.wrongCorrelation) && extrasBefore > 60) {
            Templates.ShipmentEvent e = event(in, "ck-wrong", 1 + rnd.nextInt(k), "PICKED", 101);
            in.actions.add(Ledger.Action.signal(between(rnd, 50, extrasBefore), in.workflowId, e, "ok"));
            wrong++;
            in.actions.add(Ledger.Action.signal(between(rnd, 50, extrasBefore), in.workflowId + "-unknown", e,
                    "not_found"));
            in.faults.add("wrongCorrelation");
        }
        String counts = " dup=" + duplicates + " wrong=" + wrong + " invalid=" + invalid;
        in.expected.status = "COMPLETED";
        if (lateSeq > 0) {
            in.expected.result = "INCOMPLETE missing=[" + lateSeq + "]" + counts;
        } else {
            List<String> types = new ArrayList<>();
            for (int seq = 1; seq <= k; seq++) {
                types.add(EVENT_TYPES[(seq - 1) % EVENT_TYPES.length]);
            }
            in.expected.result = "DELIVERED " + types + counts;
        }
    }

    private static Templates.ShipmentEvent event(Ledger.Instance in, String key, int seq, String type, int n) {
        Templates.ShipmentEvent e = new Templates.ShipmentEvent();
        e.eventId = in.workflowId + "-e" + n;
        e.correlationKey = key;
        e.seq = seq;
        e.type = type;
        return e;
    }

    // Strictly after `after` and strictly before `before` (sequential sends keep this order on the wire).
    private static long between(Random rnd, long after, long before) {
        long low = after + 1;
        long high = before - 1;
        return high <= low ? low : low + (long) (rnd.nextDouble() * (high - low));
    }

    private static boolean isSorted(List<Integer> order) {
        for (int i = 1; i < order.size(); i++) {
            if (order.get(i) < order.get(i - 1)) {
                return false;
            }
        }
        return true;
    }
}
