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

package io.ballerina.lib.workflow.engine.core;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.UpdateWorkflowExecutionLifecycleStage;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.WorkflowExecutionUpdateAcceptedEventAttributes;
import io.temporal.api.history.v1.WorkflowExecutionUpdateCompletedEventAttributes;
import io.temporal.api.protocol.v1.Message;
import io.temporal.api.update.v1.Acceptance;
import io.temporal.api.update.v1.Outcome;
import io.temporal.api.update.v1.Rejection;
import io.temporal.api.update.v1.Request;
import io.temporal.api.update.v1.Response;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

// Workflow updates: requests travel to the worker as protocol messages on workflow tasks, outcomes come back as
// messages on the task completion. Rejected updates leave no history.
final class Updates {
    private final Ops ops;

    Updates(Ops ops) {
        this.ops = ops;
    }

    static boolean hasUndelivered(MutableState ms) {
        return ms.updates.values().stream().anyMatch(u -> u.state == MutableState.UpdateInfo.REQUESTED);
    }

    // Marks waiting requests as sent and returns them as messages for the workflow task being started.
    static List<Message> deliver(MutableState ms, long scheduledEventId) {
        List<Message> messages = new ArrayList<>();
        for (MutableState.UpdateInfo u : ms.updates.values()) {
            if (u.state == MutableState.UpdateInfo.REQUESTED) {
                u.state = MutableState.UpdateInfo.SENT;
                messages.add(Message.newBuilder()
                        .setId(u.updateId + "/request")
                        .setProtocolInstanceId(u.updateId)
                        .setEventId(scheduledEventId)
                        .setBody(Any.pack(parseRequest(u)))
                        .build());
            }
        }
        return messages;
    }

    // A workflow task that failed or timed out never delivered its messages; send them again.
    static void undeliver(MutableState ms) {
        for (MutableState.UpdateInfo u : ms.updates.values()) {
            if (u.state == MutableState.UpdateInfo.SENT) {
                u.state = MutableState.UpdateInfo.REQUESTED;
            }
        }
    }

    void process(Mutation m, Message message, long completedEventId) throws SQLException {
        MutableState.UpdateInfo u = m.ms.updates.get(message.getProtocolInstanceId());
        if (u == null || u.state == MutableState.UpdateInfo.COMPLETED) {
            throw Errors.invalidArgument("no pending update " + message.getProtocolInstanceId());
        }
        Any body = message.getBody();
        try {
            if (body.is(Acceptance.class)) {
                Acceptance acceptance = body.unpack(Acceptance.class);
                HistoryEvent accepted = ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED)
                        .setWorkflowExecutionUpdateAcceptedEventAttributes(
                                WorkflowExecutionUpdateAcceptedEventAttributes.newBuilder()
                                        .setProtocolInstanceId(u.updateId)
                                        .setAcceptedRequestMessageId(acceptance.getAcceptedRequestMessageId())
                                        .setAcceptedRequestSequencingEventId(completedEventId - 1)
                                        .setAcceptedRequest(parseRequest(u))));
                u.state = MutableState.UpdateInfo.ACCEPTED;
                u.acceptedEventId = accepted.getEventId();
            } else if (body.is(Rejection.class)) {
                Rejection rejection = body.unpack(Rejection.class);
                u.state = MutableState.UpdateInfo.COMPLETED;
                u.outcome = Outcome.newBuilder().setFailure(rejection.getFailure()).build().toByteArray();
            } else if (body.is(Response.class)) {
                Response response = body.unpack(Response.class);
                ops.add(m, HistoryEvent.newBuilder()
                        .setEventType(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED)
                        .setWorkflowExecutionUpdateCompletedEventAttributes(
                                WorkflowExecutionUpdateCompletedEventAttributes.newBuilder()
                                        .setMeta(response.getMeta())
                                        .setAcceptedEventId(u.acceptedEventId)
                                        .setOutcome(response.getOutcome())));
                u.state = MutableState.UpdateInfo.COMPLETED;
                u.outcome = response.getOutcome().toByteArray();
            } else {
                throw Errors.invalidArgument("unsupported protocol message " + body.getTypeUrl());
            }
        } catch (InvalidProtocolBufferException e) {
            throw Errors.invalidArgument("malformed protocol message " + message.getId());
        }
    }

    static UpdateWorkflowExecutionLifecycleStage stage(MutableState.UpdateInfo u) {
        return switch (u.state) {
            case MutableState.UpdateInfo.ACCEPTED -> UpdateWorkflowExecutionLifecycleStage
                    .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED;
            case MutableState.UpdateInfo.COMPLETED -> UpdateWorkflowExecutionLifecycleStage
                    .UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED;
            default -> UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED;
        };
    }

    static boolean reached(MutableState.UpdateInfo u, UpdateWorkflowExecutionLifecycleStage wanted) {
        UpdateWorkflowExecutionLifecycleStage target = wanted
                == UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_UNSPECIFIED
                ? UpdateWorkflowExecutionLifecycleStage.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED : wanted;
        return stage(u).getNumber() >= target.getNumber();
    }

    static Outcome outcome(MutableState.UpdateInfo u) {
        try {
            return Outcome.parseFrom(u.outcome);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt update outcome", e);
        }
    }

    private static Request parseRequest(MutableState.UpdateInfo u) {
        try {
            return Request.parseFrom(u.request);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt update request", e);
        }
    }
}
