// Copyright (c) 2026, Choreo Labs LLC. (https://choreolabs.com).
//
// Choreo Labs licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/io;
import ballerina/lang.runtime;
import ballerina/workflow;
import ballerina/workflow.management;
import ballerina/workflow.runtime as _;

// "start" runs as build v1 and leaves an order waiting for payment; "finish" runs as build v2 on the same
// database, after every v1 process is gone, and must still complete that order.
configurable string phase = "start";
// Stands in for a code change in v2 that conflicts with v1's recorded history (an extra first step).
configurable boolean changedCode = false;

const ORDER_ID = "rollout-order-1";

type Payment record {|
    decimal amount;
|};

@workflow:Activity
isolated function reserve(string orderId) returns string|error {
    return orderId + " reserved";
}

@workflow:Activity
isolated function audit(string orderId) returns string|error {
    return orderId + " audited";
}

@workflow:Workflow
function rolloutFlow(workflow:Context ctx, string orderId, record {|future<Payment> paid;|} events)
        returns string|error {
    if changedCode {
        string _ = check ctx->callActivity(audit, {"orderId": orderId});
    }
    string reservation = check ctx->callActivity(reserve, {"orderId": orderId});
    Payment payment = check wait events.paid;
    return string `${reservation}, paid ${payment.amount}`;
}

public function main() returns error? {
    if phase == "start" {
        _ = check workflow:runWithId(rolloutFlow, ORDER_ID, ORDER_ID);
        // Wait until the activity completed and the run waits for payment: a history without the activity would
        // replay on any v2, and an activity still running would stay with this v1 worker after it stops.
        foreach int i in 0 ..< 100 {
            management:WorkflowExecutionInfo info = check management:getWorkflowInfo(ORDER_ID);
            if info.activityInvocations.some(a => a.status == "COMPLETED") {
                break;
            }
            runtime:sleep(0.2);
        }
        io:println("ROLLOUT START OK: ", ORDER_ID, " waits for payment on v1");
        return;
    }
    // v2 is current now; the safe upgrade replays the v1 run on this code and moves it here.
    runtime:sleep(8);
    if phase == "finishChanged" {
        // This v2 cannot replay the v1 run, so the run stays on v1 and nothing here may complete it.
        check workflow:sendData(rolloutFlow, ORDER_ID, "paid", {amount: 40.5d});
        string|error stuck = workflow:waitForResult(ORDER_ID, string, timeout = {seconds: 5});
        if stuck is string {
            return error("a run v2 cannot replay completed on v2: " + stuck);
        }
        io:println("ROLLOUT CHANGED OK: the run stays on v1 (", stuck.message(), ")");
        return;
    }
    check workflow:sendData(rolloutFlow, ORDER_ID, "paid", {amount: 40.5d});
    string result = check workflow:waitForResult(ORDER_ID, string, timeout = {seconds: 30});
    if result != ORDER_ID + " reserved, paid 40.5" {
        return error("unexpected result: " + result);
    }
    io:println("ROLLOUT FINISH OK: ", result);
}
