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

import ballerina/http;
import ballerina/log;
import ballerina/uuid;
import ballerina/workflow;
import ballerina/workflow.runtime as _;      // the embedded workflow runtime
import ballerinax/postgresql.driver as _;    // only needed when Config.toml picks Postgres

configurable int port = 8090;
// Claims up to this amount are approved without a manager.
configurable decimal autoApproveLimit = 100;
// How long a claim waits for a manager before it is escalated.
configurable int decisionWaitMinutes = 10;

public type ExpenseClaim record {|
    string employee;
    decimal amount;
    string description;
|};

public type Decision record {|
    boolean approved;
    string approver;
|};

public type ExpenseResult record {|
    string status;
    string reason;
    string? paymentRef = ();
|};

@workflow:Activity
isolated function checkPolicy(ExpenseClaim claim) returns string {
    if claim.amount <= 0d {
        return "the amount must be positive";
    }
    if claim.amount > 5000d {
        return "claims over 5000 need a purchase order";
    }
    return "";
}

@workflow:Activity
isolated function payEmployee(string employee, decimal amount) returns string {
    string paymentRef = "PAY-" + uuid:createType4AsString().substring(0, 8);
    log:printInfo("paid an expense claim", employee = employee, amount = amount, paymentRef = paymentRef);
    return paymentRef;
}

@workflow:Workflow
function expenseApproval(workflow:Context ctx, ExpenseClaim claim,
        record {|future<Decision> decision;|} events) returns ExpenseResult|error {
    string violation = check ctx->callActivity(checkPolicy, {"claim": claim});
    if violation != "" {
        return {status: "REJECTED", reason: violation};
    }
    string reason = "within the auto-approval limit";
    if claim.amount > autoApproveLimit {
        // Durable wait: the claim keeps waiting through restarts and redeployments.
        [Decision]|error decided = ctx->await([events.decision], timeout = {minutes: decisionWaitMinutes});
        if decided is error {
            return {status: "ESCALATED", reason: string `no decision within ${decisionWaitMinutes} minutes`};
        }
        Decision decision = decided[0];
        if !decision.approved {
            return {status: "REJECTED", reason: "rejected by " + decision.approver};
        }
        reason = "approved by " + decision.approver;
    }
    string paymentRef = check ctx->callActivity(payEmployee, {"employee": claim.employee, "amount": claim.amount});
    return {status: "PAID", reason, paymentRef};
}

service /expenses on new http:Listener(port) {

    // Submits a claim and returns its id at once; the workflow runs in the background.
    resource function post .(ExpenseClaim claim) returns record {|string id;|}|error {
        string id = check workflow:run(expenseApproval, claim);
        return {id};
    }

    // A manager's decision on a waiting claim. Data sent to a finished workflow is dropped, so check first.
    resource function post [string id]/decision(Decision decision)
            returns http:Accepted|http:NotFound|http:Conflict|error {
        workflow:InstanceStatus|workflow:InstanceNotFoundError|error status = workflow:getStatus(id);
        if status is workflow:InstanceNotFoundError {
            return http:NOT_FOUND;
        }
        if status is error {
            return status;
        }
        if status != workflow:RUNNING {
            return <http:Conflict>{body: {id, status, message: "the claim is no longer waiting for a decision"}};
        }
        check workflow:sendData(expenseApproval, id, "decision", decision);
        return http:ACCEPTED;
    }

    // The claim's status, and its result once it has finished.
    resource function get [string id]() returns json|http:NotFound|error {
        workflow:InstanceStatus|workflow:InstanceNotFoundError|error status = workflow:getStatus(id);
        if status is workflow:InstanceNotFoundError {
            return http:NOT_FOUND;
        }
        if status is error {
            return status;
        }
        if status != workflow:COMPLETED {
            return {id, status};
        }
        ExpenseResult|workflow:WorkflowInProgressError|error result = workflow:getResult(id);
        if result is workflow:WorkflowInProgressError {
            return {id, status: workflow:RUNNING};
        }
        if result is error {
            return result;
        }
        return {id, status, result: result.toJson()};
    }
}
