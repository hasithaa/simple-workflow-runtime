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
import ballerinax/postgresql.driver as _;

const TAG = "[billing]";

type Request record {|
    string id;
|};

@workflow:Activity
isolated function priceInvoice(string id) returns string|error {
    return string `billing:${id}`;
}

@workflow:Workflow
function invoiceFlow(workflow:Context ctx, Request request) returns string|error {
    string done = check ctx->callActivity(priceInvoice, {"id": request.id});
    check ctx.sleep({seconds: 1});
    return done;
}

// One of two different integrations sharing one database: runs its own workflows, then reports what it sees.
public function main() returns error? {
    string[] ids = [];
    foreach int i in 1 ... 5 {
        ids.push(check workflow:run(invoiceFlow, {id: string `${i}`}));
    }
    // Both integrations use the same business key, as two teams easily would.
    string|error keyed = workflow:runWithId(invoiceFlow, "ORDER-1001", {id: "keyed"});
    io:println(TAG, " runWithId ORDER-1001: ", keyed is error ? "ERROR " + keyed.message() : "started");
    int ok = 0;
    foreach string id in ids {
        string|error result = workflow:waitForResult(id, string, timeout = {seconds: 40});
        if result is string && result.startsWith("billing:") {
            ok += 1;
        } else {
            io:println(TAG, " FAILED ", id, ": ", result is error ? result.message() : result);
        }
    }
    io:println(TAG, " completed ", ok, "/5");
    management:WorkflowInstancePage page = check management:listWorkflowInstances('limit = 100);
    map<int> byType = {};
    foreach management:WorkflowInstanceSummary item in page.items {
        byType[item.workflowType] = (byType[item.workflowType] ?: 0) + 1;
    }
    io:println(TAG, " listWorkflowInstances sees ", byType.toString());
    // Stay up so the other integration's worker shares the database with this one the whole time.
    runtime:sleep(8);
}
