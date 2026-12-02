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
import ballerina/workflow.runtime as _;
// No driver import: the integration must stop at start and name the import to add.

// Which pod this process plays: "start" opens an order and stays up, "finish" (another process) pays for it.
configurable string step = "start";
configurable string orderId = "ORDER-1";

type OrderRequest record {|
    string orderId;
    string item;
|};

type Payment record {|
    decimal amount;
|};

@workflow:Activity
isolated function checkStock(string item) returns int|error {
    return 7;
}

@workflow:Workflow
function orderFlow(workflow:Context ctx, OrderRequest request,
        record {|future<Payment> paid;|} events) returns string|error {
    int stock = check ctx->callActivity(checkStock, {"item": request.item});
    Payment payment = check wait events.paid;
    return string `${request.orderId}: paid ${payment.amount}, stock ${stock}`;
}

public function main() returns error? {
    if step == "start" {
        string id = check workflow:runWithId(orderFlow, orderId, {orderId, item: "pen"});
        io:println("POD 1: started ", id, ", waiting for its payment");
        // Stay up, so both pods' engines and workers share the database while the other pod pays.
        runtime:sleep(15);
        return;
    }
    runtime:sleep(3);
    check workflow:sendData(orderFlow, orderId, "paid", {amount: 12.5d});
    string result = check workflow:waitForResult(orderId, string, timeout = {seconds: 30});
    string expected = string `${orderId}: paid 12.5, stock 7`;
    if result != expected {
        return error(string `expected '${expected}' but got '${result}'`);
    }
    io:println("POD 2: paid ", orderId, " -> ", result);
}
