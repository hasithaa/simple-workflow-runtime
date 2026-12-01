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

package io.ballerina.lib.workflow.engine.frontend;

import io.ballerina.lib.workflow.engine.core.EngineCore;
import io.ballerina.lib.workflow.engine.core.Errors;
import io.grpc.stub.StreamObserver;
import io.temporal.api.enums.v1.IndexedValueType;
import io.temporal.api.operatorservice.v1.AddSearchAttributesRequest;
import io.temporal.api.operatorservice.v1.AddSearchAttributesResponse;
import io.temporal.api.operatorservice.v1.ListSearchAttributesRequest;
import io.temporal.api.operatorservice.v1.ListSearchAttributesResponse;
import io.temporal.api.operatorservice.v1.OperatorServiceGrpc;
import io.temporal.api.operatorservice.v1.RemoveSearchAttributesRequest;
import io.temporal.api.operatorservice.v1.RemoveSearchAttributesResponse;

import java.util.LinkedHashMap;
import java.util.Map;

// The operator RPCs for custom search attributes. RPCs not overridden here answer UNIMPLEMENTED.
public final class OperatorServiceImpl extends OperatorServiceGrpc.OperatorServiceImplBase {
    private static final Map<String, IndexedValueType> SYSTEM_ATTRIBUTES = Map.of(
            "WorkflowId", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
            "RunId", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
            "WorkflowType", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
            "TaskQueue", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
            "ExecutionStatus", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
            "StartTime", IndexedValueType.INDEXED_VALUE_TYPE_DATETIME,
            "ExecutionTime", IndexedValueType.INDEXED_VALUE_TYPE_DATETIME,
            "CloseTime", IndexedValueType.INDEXED_VALUE_TYPE_DATETIME);

    private final EngineCore core;

    public OperatorServiceImpl(EngineCore core) {
        this.core = core;
    }

    @Override
    public void addSearchAttributes(AddSearchAttributesRequest request,
                                    StreamObserver<AddSearchAttributesResponse> observer) {
        WorkflowServiceImpl.handle(observer, () -> {
            core.searchAttributes().register(namespaceId(request.getNamespace()),
                    request.getSearchAttributesMap());
            return AddSearchAttributesResponse.getDefaultInstance();
        });
    }

    @Override
    public void removeSearchAttributes(RemoveSearchAttributesRequest request,
                                       StreamObserver<RemoveSearchAttributesResponse> observer) {
        WorkflowServiceImpl.handle(observer, () -> {
            core.searchAttributes().remove(namespaceId(request.getNamespace()), request.getSearchAttributesList());
            return RemoveSearchAttributesResponse.getDefaultInstance();
        });
    }

    @Override
    public void listSearchAttributes(ListSearchAttributesRequest request,
                                     StreamObserver<ListSearchAttributesResponse> observer) {
        WorkflowServiceImpl.handle(observer, () -> ListSearchAttributesResponse.newBuilder()
                .putAllSystemAttributes(SYSTEM_ATTRIBUTES)
                .putAllCustomAttributes(new LinkedHashMap<>(core.searchAttributes()
                        .definitions(namespaceId(request.getNamespace()))))
                .build());
    }

    private String namespaceId(String name) {
        if (name.isEmpty()) {
            throw Errors.invalidArgument("namespace is required");
        }
        return core.namespaces().resolve(name).id();
    }
}
