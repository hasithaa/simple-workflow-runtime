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
import com.google.protobuf.Message;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.temporal.api.errordetails.v1.NamespaceNotFoundFailure;
import io.temporal.api.errordetails.v1.NotFoundFailure;
import io.temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure;

// gRPC errors with the Temporal error details the SDK maps to typed exceptions.
public final class Errors {
    private Errors() {
    }

    public static StatusRuntimeException notFound(String message) {
        return withDetails(Status.Code.NOT_FOUND, message, NotFoundFailure.getDefaultInstance());
    }

    public static StatusRuntimeException namespaceNotFound(String namespace) {
        return withDetails(Status.Code.NOT_FOUND, "namespace " + namespace + " is not found",
                NamespaceNotFoundFailure.newBuilder().setNamespace(namespace).build());
    }

    public static StatusRuntimeException alreadyStarted(String workflowId, String requestId, String runId) {
        return withDetails(Status.Code.ALREADY_EXISTS, "workflow " + workflowId + " is already running",
                WorkflowExecutionAlreadyStartedFailure.newBuilder()
                        .setStartRequestId(requestId == null ? "" : requestId)
                        .setRunId(runId)
                        .build());
    }

    public static StatusRuntimeException invalidArgument(String message) {
        return Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException();
    }

    public static StatusRuntimeException unimplemented(String message) {
        return Status.UNIMPLEMENTED.withDescription(message).asRuntimeException();
    }

    private static StatusRuntimeException withDetails(Status.Code code, String message, Message details) {
        com.google.rpc.Status status = com.google.rpc.Status.newBuilder()
                .setCode(code.value())
                .setMessage(message)
                .addDetails(Any.pack(details))
                .build();
        return StatusProto.toStatusRuntimeException(status);
    }
}
