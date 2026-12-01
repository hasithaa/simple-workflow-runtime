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
import ballerina/workflow;
import ballerina/workflow.management;
import ballerina/workflow.runtime as _;

type OrderRequest record {|
    string orderId;
    string item;
|};

type Payment record {|
    decimal amount;
|};

@workflow:Activity
isolated function checkStock(string item) returns int|error {
    return item == "none" ? 0 : 7;
}

@workflow:Workflow
function orderFlow(workflow:Context ctx, OrderRequest request,
        record {|future<Payment> paid;|} events) returns string|error {
    int stock = check ctx->callActivity(checkStock, {"item": request.item});
    if stock <= 0 {
        return string `${request.orderId}: out of stock`;
    }
    Payment payment = check wait events.paid;
    return string `${request.orderId}: paid ${payment.amount}, stock ${stock}`;
}

// Runs orders end to end on the embedded engine and checks what came back.
public function main() returns error? {
    string first = check workflow:run(orderFlow, {orderId: "A-1", item: "pen"});
    string second = check workflow:run(orderFlow, {orderId: "A-2", item: "none"});
    check workflow:sendData(orderFlow, first, "paid", {amount: 12.5d});

    string firstResult = check workflow:waitForResult(first, string, timeout = {seconds: 30});
    string secondResult = check workflow:waitForResult(second, string, timeout = {seconds: 30});
    check expect(firstResult, "A-1: paid 12.5, stock 7");
    check expect(secondResult, "A-2: out of stock");

    management:WorkflowExecutionInfo info = check management:getWorkflowInfo(first);
    check expect(info.status, "COMPLETED");
    check expect(info.activityInvocations.length().toString(), "1");
    io:println("EMBEDDED SMOKE OK: ", firstResult, " | ", secondResult, " | status ", info.status);
}

function expect(string actual, string expected) returns error? {
    if actual != expected {
        return error(string `expected '${expected}' but got '${actual}'`);
    }
}
