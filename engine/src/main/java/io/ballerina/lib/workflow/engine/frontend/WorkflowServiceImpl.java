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

import com.google.protobuf.util.Durations;
import io.ballerina.lib.workflow.engine.core.EngineCore;
import io.ballerina.lib.workflow.engine.core.Errors;
import io.ballerina.lib.workflow.engine.core.HistoryEngine;
import io.ballerina.lib.workflow.engine.core.Namespaces;
import io.ballerina.lib.workflow.engine.core.TaskToken;
import io.ballerina.lib.workflow.engine.store.StoreException;
import io.grpc.Context;
import io.grpc.Deadline;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.temporal.api.enums.v1.NamespaceState;
import io.temporal.api.namespace.v1.NamespaceConfig;
import io.temporal.api.namespace.v1.NamespaceInfo;
import io.temporal.api.workflowservice.v1.DescribeNamespaceRequest;
import io.temporal.api.workflowservice.v1.DescribeNamespaceResponse;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.GetSystemInfoRequest;
import io.temporal.api.workflowservice.v1.GetSystemInfoResponse;
import io.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest;
import io.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse;
import io.temporal.api.workflowservice.v1.PollActivityTaskQueueRequest;
import io.temporal.api.workflowservice.v1.PollActivityTaskQueueResponse;
import io.temporal.api.workflowservice.v1.PollWorkflowTaskQueueRequest;
import io.temporal.api.workflowservice.v1.PollWorkflowTaskQueueResponse;
import io.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatRequest;
import io.temporal.api.workflowservice.v1.RecordActivityTaskHeartbeatResponse;
import io.temporal.api.workflowservice.v1.RegisterNamespaceRequest;
import io.temporal.api.workflowservice.v1.RegisterNamespaceResponse;
import io.temporal.api.workflowservice.v1.ResetStickyTaskQueueRequest;
import io.temporal.api.workflowservice.v1.ResetStickyTaskQueueResponse;
import io.temporal.api.workflowservice.v1.RespondActivityTaskCanceledRequest;
import io.temporal.api.workflowservice.v1.RespondActivityTaskCanceledResponse;
import io.temporal.api.workflowservice.v1.RespondActivityTaskCompletedRequest;
import io.temporal.api.workflowservice.v1.RespondActivityTaskCompletedResponse;
import io.temporal.api.workflowservice.v1.RespondActivityTaskFailedRequest;
import io.temporal.api.workflowservice.v1.RespondActivityTaskFailedResponse;
import io.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedRequest;
import io.temporal.api.workflowservice.v1.RespondWorkflowTaskCompletedResponse;
import io.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedRequest;
import io.temporal.api.workflowservice.v1.RespondWorkflowTaskFailedResponse;
import io.temporal.api.workflowservice.v1.ShutdownWorkerRequest;
import io.temporal.api.workflowservice.v1.ShutdownWorkerResponse;
import io.temporal.api.workflowservice.v1.StartWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.StartWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateRequest;
import io.temporal.api.workflowservice.v1.PollWorkflowExecutionUpdateResponse;
import io.temporal.api.workflowservice.v1.QueryWorkflowRequest;
import io.temporal.api.workflowservice.v1.QueryWorkflowResponse;
import io.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.RequestCancelWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.RespondQueryTaskCompletedRequest;
import io.temporal.api.workflowservice.v1.RespondQueryTaskCompletedResponse;
import io.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.SignalWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.SignalWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.TerminateWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.TerminateWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.UpdateWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.UpdateWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.CountWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.CountWorkflowExecutionsResponse;
import io.temporal.api.workflowservice.v1.ListClosedWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListClosedWorkflowExecutionsResponse;
import io.temporal.api.workflowservice.v1.ListOpenWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListOpenWorkflowExecutionsResponse;
import io.temporal.api.workflowservice.v1.ListWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListWorkflowExecutionsResponse;
import io.temporal.api.workflowservice.v1.ScanWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ScanWorkflowExecutionsResponse;
import io.temporal.api.workflowservice.v1.ResetWorkflowExecutionRequest;
import io.temporal.api.workflowservice.v1.ResetWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.DescribeWorkerDeploymentRequest;
import io.temporal.api.workflowservice.v1.DescribeWorkerDeploymentResponse;
import io.temporal.api.workflowservice.v1.ListWorkerDeploymentsRequest;
import io.temporal.api.workflowservice.v1.ListWorkerDeploymentsResponse;
import io.temporal.api.workflowservice.v1.SetWorkerDeploymentCurrentVersionRequest;
import io.temporal.api.workflowservice.v1.SetWorkerDeploymentCurrentVersionResponse;
import io.temporal.api.workflowservice.v1.WorkflowServiceGrpc;
import io.ballerina.lib.workflow.engine.core.Versioning;
import io.temporal.api.deployment.v1.RoutingConfig;
import io.temporal.api.deployment.v1.WorkerDeploymentInfo;
import io.temporal.api.deployment.v1.WorkerDeploymentVersion;
import io.temporal.api.enums.v1.VersionDrainageStatus;
import io.temporal.api.enums.v1.WorkerDeploymentVersionStatus;
import com.google.protobuf.util.Timestamps;
import io.ballerina.lib.workflow.engine.core.Visibility;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

// The Temporal WorkflowService over the engine core. RPCs not overridden here answer UNIMPLEMENTED.
public final class WorkflowServiceImpl extends WorkflowServiceGrpc.WorkflowServiceImplBase {
    private static final Logger LOG = LoggerFactory.getLogger(WorkflowServiceImpl.class);
    // Long polls return a little before the caller's deadline so the empty response still arrives.
    private static final long DEADLINE_MARGIN_MS = 1000;

    private final EngineCore core;
    private final long maxPollMs;
    private final String serverVersion;

    public WorkflowServiceImpl(EngineCore core, long maxPollMs, String serverVersion) {
        this.core = core;
        this.maxPollMs = maxPollMs;
        this.serverVersion = serverVersion;
    }

    @Override
    public void getSystemInfo(GetSystemInfoRequest request, StreamObserver<GetSystemInfoResponse> observer) {
        handle(observer, () -> GetSystemInfoResponse.newBuilder()
                .setServerVersion(serverVersion)
                .setCapabilities(GetSystemInfoResponse.Capabilities.newBuilder()
                        .setSignalAndQueryHeader(true)
                        .setInternalErrorDifferentiation(true)
                        .setActivityFailureIncludeHeartbeat(true)
                        .setEncodedFailureAttributes(true)
                        .setUpsertMemo(true)
                        .setSdkMetadata(true))
                .build());
    }

    @Override
    public void describeNamespace(DescribeNamespaceRequest request,
                                  StreamObserver<DescribeNamespaceResponse> observer) {
        handle(observer, () -> {
            Namespaces.Namespace ns = core.namespaces().resolve(request.getNamespace());
            return DescribeNamespaceResponse.newBuilder()
                    .setNamespaceInfo(NamespaceInfo.newBuilder()
                            .setName(ns.name())
                            .setId(ns.id())
                            .setState(NamespaceState.NAMESPACE_STATE_REGISTERED))
                    .setConfig(NamespaceConfig.newBuilder()
                            .setWorkflowExecutionRetentionTtl(Durations.fromMillis(ns.retentionMs())))
                    .build();
        });
    }

    @Override
    public void registerNamespace(RegisterNamespaceRequest request,
                                  StreamObserver<RegisterNamespaceResponse> observer) {
        handle(observer, () -> {
            core.namespaces().register(request.getNamespace(),
                    Durations.toMillis(request.getWorkflowExecutionRetentionPeriod()));
            return RegisterNamespaceResponse.getDefaultInstance();
        });
    }

    @Override
    public void startWorkflowExecution(StartWorkflowExecutionRequest request,
                                       StreamObserver<StartWorkflowExecutionResponse> observer) {
        handle(observer, () -> {
            HistoryEngine.StartResult result = core.history().start(namespace(request.getNamespace()), request);
            return StartWorkflowExecutionResponse.newBuilder()
                    .setRunId(result.runId())
                    .setStarted(result.started())
                    .build();
        });
    }

    @Override
    public void pollWorkflowTaskQueue(PollWorkflowTaskQueueRequest request,
                                      StreamObserver<PollWorkflowTaskQueueResponse> observer) {
        handle(observer, () -> {
            String namespaceId = namespaceId(request.getNamespace());
            return core.matching().pollWorkflowTask(namespaceId, request.getTaskQueue().getName(),
                    request.getIdentity(), pollDeadline(), Context.current()::isCancelled,
                    core.buildFilter(namespaceId, request.getDeploymentOptions()));
        });
    }

    @Override
    public void respondWorkflowTaskCompleted(RespondWorkflowTaskCompletedRequest request,
                                             StreamObserver<RespondWorkflowTaskCompletedResponse> observer) {
        handle(observer, () -> {
            core.history().completeWorkflowTask(TaskToken.parse(request.getTaskToken()), request);
            return RespondWorkflowTaskCompletedResponse.getDefaultInstance();
        });
    }

    @Override
    public void respondWorkflowTaskFailed(RespondWorkflowTaskFailedRequest request,
                                          StreamObserver<RespondWorkflowTaskFailedResponse> observer) {
        handle(observer, () -> {
            core.history().failWorkflowTask(TaskToken.parse(request.getTaskToken()), request);
            return RespondWorkflowTaskFailedResponse.getDefaultInstance();
        });
    }

    @Override
    public void pollActivityTaskQueue(PollActivityTaskQueueRequest request,
                                      StreamObserver<PollActivityTaskQueueResponse> observer) {
        handle(observer, () -> {
            String namespaceId = namespaceId(request.getNamespace());
            return core.matching().pollActivityTask(namespaceId, request.getNamespace(),
                    request.getTaskQueue().getName(), request.getIdentity(), pollDeadline(),
                    Context.current()::isCancelled, core.buildFilter(namespaceId, request.getDeploymentOptions()));
        });
    }

    @Override
    public void respondActivityTaskCompleted(RespondActivityTaskCompletedRequest request,
                                             StreamObserver<RespondActivityTaskCompletedResponse> observer) {
        handle(observer, () -> {
            core.history().completeActivity(TaskToken.parse(request.getTaskToken()), request.getResult(),
                    request.getIdentity());
            return RespondActivityTaskCompletedResponse.getDefaultInstance();
        });
    }

    @Override
    public void respondActivityTaskFailed(RespondActivityTaskFailedRequest request,
                                          StreamObserver<RespondActivityTaskFailedResponse> observer) {
        handle(observer, () -> {
            core.history().failActivity(TaskToken.parse(request.getTaskToken()), request.getFailure(),
                    request.getLastHeartbeatDetails(), request.getIdentity());
            return RespondActivityTaskFailedResponse.getDefaultInstance();
        });
    }

    @Override
    public void respondActivityTaskCanceled(RespondActivityTaskCanceledRequest request,
                                            StreamObserver<RespondActivityTaskCanceledResponse> observer) {
        handle(observer, () -> {
            core.history().cancelActivity(TaskToken.parse(request.getTaskToken()), request.getDetails(),
                    request.getIdentity());
            return RespondActivityTaskCanceledResponse.getDefaultInstance();
        });
    }

    @Override
    public void recordActivityTaskHeartbeat(RecordActivityTaskHeartbeatRequest request,
                                            StreamObserver<RecordActivityTaskHeartbeatResponse> observer) {
        handle(observer, () -> RecordActivityTaskHeartbeatResponse.newBuilder()
                .setCancelRequested(core.history().heartbeat(TaskToken.parse(request.getTaskToken()),
                        request.getDetails()))
                .build());
    }

    @Override
    public void getWorkflowExecutionHistory(GetWorkflowExecutionHistoryRequest request,
                                            StreamObserver<GetWorkflowExecutionHistoryResponse> observer) {
        handle(observer, () -> core.history().getHistory(namespaceId(request.getNamespace()), request,
                pollDeadline()));
    }

    @Override
    public void describeWorkflowExecution(DescribeWorkflowExecutionRequest request,
                                          StreamObserver<DescribeWorkflowExecutionResponse> observer) {
        handle(observer, () -> core.history().describe(namespaceId(request.getNamespace()),
                request.getExecution()));
    }

    @Override
    public void resetStickyTaskQueue(ResetStickyTaskQueueRequest request,
                                     StreamObserver<ResetStickyTaskQueueResponse> observer) {
        handle(observer, () -> {
            core.history().resetSticky(namespaceId(request.getNamespace()), request.getExecution());
            return ResetStickyTaskQueueResponse.getDefaultInstance();
        });
    }

    @Override
    public void shutdownWorker(ShutdownWorkerRequest request, StreamObserver<ShutdownWorkerResponse> observer) {
        handle(observer, () -> {
            core.history().shutdownWorker(namespaceId(request.getNamespace()), request.getStickyTaskQueue());
            return ShutdownWorkerResponse.getDefaultInstance();
        });
    }

    @Override
    public void signalWorkflowExecution(SignalWorkflowExecutionRequest request,
                                        StreamObserver<SignalWorkflowExecutionResponse> observer) {
        handle(observer, () -> {
            core.history().signal(namespaceId(request.getNamespace()), request);
            return SignalWorkflowExecutionResponse.getDefaultInstance();
        });
    }

    @Override
    public void signalWithStartWorkflowExecution(SignalWithStartWorkflowExecutionRequest request,
                                                 StreamObserver<SignalWithStartWorkflowExecutionResponse> observer) {
        handle(observer, () -> {
            HistoryEngine.StartResult result = core.history().signalWithStart(namespace(request.getNamespace()),
                    request);
            return SignalWithStartWorkflowExecutionResponse.newBuilder()
                    .setRunId(result.runId())
                    .setStarted(result.started())
                    .build();
        });
    }

    @Override
    public void requestCancelWorkflowExecution(RequestCancelWorkflowExecutionRequest request,
                                               StreamObserver<RequestCancelWorkflowExecutionResponse> observer) {
        handle(observer, () -> {
            core.history().requestCancel(namespaceId(request.getNamespace()), request);
            return RequestCancelWorkflowExecutionResponse.getDefaultInstance();
        });
    }

    @Override
    public void terminateWorkflowExecution(TerminateWorkflowExecutionRequest request,
                                           StreamObserver<TerminateWorkflowExecutionResponse> observer) {
        handle(observer, () -> {
            core.history().terminate(namespaceId(request.getNamespace()), request);
            return TerminateWorkflowExecutionResponse.getDefaultInstance();
        });
    }

    @Override
    public void queryWorkflow(QueryWorkflowRequest request, StreamObserver<QueryWorkflowResponse> observer) {
        handle(observer, () -> core.history().query(namespaceId(request.getNamespace()), request, pollDeadline()));
    }

    @Override
    public void respondQueryTaskCompleted(RespondQueryTaskCompletedRequest request,
                                          StreamObserver<RespondQueryTaskCompletedResponse> observer) {
        handle(observer, () -> {
            core.history().respondQuery(TaskToken.parse(request.getTaskToken()), request);
            return RespondQueryTaskCompletedResponse.getDefaultInstance();
        });
    }

    @Override
    public void updateWorkflowExecution(UpdateWorkflowExecutionRequest request,
                                        StreamObserver<UpdateWorkflowExecutionResponse> observer) {
        handle(observer, () -> core.history().update(namespaceId(request.getNamespace()), request, pollDeadline()));
    }

    @Override
    public void pollWorkflowExecutionUpdate(PollWorkflowExecutionUpdateRequest request,
                                            StreamObserver<PollWorkflowExecutionUpdateResponse> observer) {
        handle(observer, () -> core.history().pollUpdate(namespaceId(request.getNamespace()), request,
                pollDeadline()));
    }

    @Override
    public void resetWorkflowExecution(ResetWorkflowExecutionRequest request,
                                       StreamObserver<ResetWorkflowExecutionResponse> observer) {
        handle(observer, () -> ResetWorkflowExecutionResponse.newBuilder()
                .setRunId(core.history().reset(namespaceId(request.getNamespace()), request))
                .build());
    }

    @Override
    public void listWorkflowExecutions(ListWorkflowExecutionsRequest request,
                                       StreamObserver<ListWorkflowExecutionsResponse> observer) {
        handle(observer, () -> {
            Visibility.Page page = core.visibility().list(namespaceId(request.getNamespace()), request.getQuery(),
                    request.getPageSize(), request.getNextPageToken());
            return ListWorkflowExecutionsResponse.newBuilder()
                    .addAllExecutions(page.executions())
                    .setNextPageToken(page.nextPageToken())
                    .build();
        });
    }

    @Override
    public void scanWorkflowExecutions(ScanWorkflowExecutionsRequest request,
                                       StreamObserver<ScanWorkflowExecutionsResponse> observer) {
        handle(observer, () -> {
            Visibility.Page page = core.visibility().list(namespaceId(request.getNamespace()), request.getQuery(),
                    request.getPageSize(), request.getNextPageToken());
            return ScanWorkflowExecutionsResponse.newBuilder()
                    .addAllExecutions(page.executions())
                    .setNextPageToken(page.nextPageToken())
                    .build();
        });
    }

    @Override
    public void countWorkflowExecutions(CountWorkflowExecutionsRequest request,
                                        StreamObserver<CountWorkflowExecutionsResponse> observer) {
        handle(observer, () -> CountWorkflowExecutionsResponse.newBuilder()
                .setCount(core.visibility().count(namespaceId(request.getNamespace()), request.getQuery()))
                .build());
    }

    @Override
    public void listOpenWorkflowExecutions(ListOpenWorkflowExecutionsRequest request,
                                           StreamObserver<ListOpenWorkflowExecutionsResponse> observer) {
        handle(observer, () -> {
            Visibility.Page page = core.visibility().listOpen(namespaceId(request.getNamespace()), request);
            return ListOpenWorkflowExecutionsResponse.newBuilder()
                    .addAllExecutions(page.executions())
                    .setNextPageToken(page.nextPageToken())
                    .build();
        });
    }

    @Override
    public void listClosedWorkflowExecutions(ListClosedWorkflowExecutionsRequest request,
                                             StreamObserver<ListClosedWorkflowExecutionsResponse> observer) {
        handle(observer, () -> {
            Visibility.Page page = core.visibility().listClosed(namespaceId(request.getNamespace()), request);
            return ListClosedWorkflowExecutionsResponse.newBuilder()
                    .addAllExecutions(page.executions())
                    .setNextPageToken(page.nextPageToken())
                    .build();
        });
    }

    // ---------------------------------------------------------------- worker deployments

    @Override
    public void setWorkerDeploymentCurrentVersion(SetWorkerDeploymentCurrentVersionRequest request,
                                                  StreamObserver<SetWorkerDeploymentCurrentVersionResponse> observer) {
        handle(observer, () -> {
            String namespaceId = namespaceId(request.getNamespace());
            String previous = core.versioning().describe(namespaceId, request.getDeploymentName()).currentBuildId();
            core.versioning().setCurrent(namespaceId, request.getDeploymentName(), request.getBuildId(),
                    request.getAllowNoPollers());
            SetWorkerDeploymentCurrentVersionResponse.Builder response =
                    SetWorkerDeploymentCurrentVersionResponse.newBuilder();
            if (previous != null) {
                response.setPreviousDeploymentVersion(version(request.getDeploymentName(), previous));
            }
            return response.build();
        });
    }

    @Override
    public void describeWorkerDeployment(DescribeWorkerDeploymentRequest request,
                                         StreamObserver<DescribeWorkerDeploymentResponse> observer) {
        handle(observer, () -> DescribeWorkerDeploymentResponse.newBuilder()
                .setWorkerDeploymentInfo(deploymentInfo(core.versioning().describe(namespaceId(request.getNamespace()),
                        request.getDeploymentName())))
                .build());
    }

    @Override
    public void listWorkerDeployments(ListWorkerDeploymentsRequest request,
                                      StreamObserver<ListWorkerDeploymentsResponse> observer) {
        handle(observer, () -> {
            String namespaceId = namespaceId(request.getNamespace());
            ListWorkerDeploymentsResponse.Builder response = ListWorkerDeploymentsResponse.newBuilder();
            for (String name : core.versioning().deployments(namespaceId)) {
                Versioning.DeploymentInfo info = core.versioning().describe(namespaceId, name);
                ListWorkerDeploymentsResponse.WorkerDeploymentSummary.Builder summary =
                        ListWorkerDeploymentsResponse.WorkerDeploymentSummary.newBuilder()
                                .setName(name)
                                .setCreateTime(Timestamps.fromMillis(info.createdMs()))
                                .setRoutingConfig(routing(info));
                for (Versioning.VersionInfo v : info.versions()) {
                    if (v.buildId().equals(info.currentBuildId())) {
                        summary.setCurrentVersionSummary(versionSummary(name, v));
                    }
                }
                if (!info.versions().isEmpty()) {
                    summary.setLatestVersionSummary(versionSummary(name,
                            info.versions().get(info.versions().size() - 1)));
                }
                response.addWorkerDeployments(summary);
            }
            return response.build();
        });
    }

    private static WorkerDeploymentInfo deploymentInfo(Versioning.DeploymentInfo info) {
        WorkerDeploymentInfo.Builder out = WorkerDeploymentInfo.newBuilder()
                .setName(info.name())
                .setCreateTime(Timestamps.fromMillis(info.createdMs()))
                .setRoutingConfig(routing(info));
        for (Versioning.VersionInfo v : info.versions()) {
            out.addVersionSummaries(versionSummary(info.name(), v));
        }
        return out.build();
    }

    @SuppressWarnings("deprecation")
    private static RoutingConfig routing(Versioning.DeploymentInfo info) {
        RoutingConfig.Builder routing = RoutingConfig.newBuilder()
                .setCurrentVersionChangedTime(Timestamps.fromMillis(info.changedMs()));
        if (info.currentBuildId() != null) {
            routing.setCurrentDeploymentVersion(version(info.name(), info.currentBuildId()))
                    .setCurrentVersion(info.name() + "." + info.currentBuildId());
        }
        return routing.build();
    }

    @SuppressWarnings("deprecation")
    private static WorkerDeploymentInfo.WorkerDeploymentVersionSummary versionSummary(String deployment,
                                                                                       Versioning.VersionInfo v) {
        WorkerDeploymentInfo.WorkerDeploymentVersionSummary.Builder summary =
                WorkerDeploymentInfo.WorkerDeploymentVersionSummary.newBuilder()
                        .setVersion(deployment + "." + v.buildId())
                        .setDeploymentVersion(version(deployment, v.buildId()))
                        .setStatus(v.status())
                        .setCreateTime(Timestamps.fromMillis(v.firstPollMs()));
        if (v.currentSinceMs() > 0) {
            summary.setCurrentSinceTime(Timestamps.fromMillis(v.currentSinceMs()));
        }
        if (v.status() == WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING) {
            summary.setDrainageStatus(VersionDrainageStatus.VERSION_DRAINAGE_STATUS_DRAINING);
        } else if (v.status() == WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED) {
            summary.setDrainageStatus(VersionDrainageStatus.VERSION_DRAINAGE_STATUS_DRAINED);
        }
        return summary.build();
    }

    private static WorkerDeploymentVersion version(String deployment, String buildId) {
        return WorkerDeploymentVersion.newBuilder().setDeploymentName(deployment).setBuildId(buildId).build();
    }

    private Namespaces.Namespace namespace(String name) {
        if (name.isEmpty()) {
            throw Errors.invalidArgument("namespace is required");
        }
        return core.namespaces().resolve(name);
    }

    private String namespaceId(String name) {
        return namespace(name).id();
    }

    private long pollDeadline() {
        long now = System.currentTimeMillis();
        long limit = now + maxPollMs;
        Deadline deadline = Context.current().getDeadline();
        if (deadline != null) {
            limit = Math.min(limit, now + deadline.timeRemaining(TimeUnit.MILLISECONDS) - DEADLINE_MARGIN_MS);
        }
        return limit;
    }

    static <T> void handle(StreamObserver<T> observer, Call<T> call) {
        T response;
        try {
            response = call.run();
        } catch (StatusRuntimeException e) {
            observer.onError(e);
            return;
        } catch (StoreException e) {
            LOG.warn("database error", e);
            observer.onError(Status.UNAVAILABLE.withDescription(e.getMessage()).asRuntimeException());
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            observer.onError(Status.CANCELLED.withDescription("interrupted").asRuntimeException());
            return;
        } catch (RuntimeException e) {
            LOG.error("request failed", e);
            observer.onError(Status.INTERNAL.withDescription(e.getMessage()).withCause(e).asRuntimeException());
            return;
        }
        observer.onNext(response);
        observer.onCompleted();
    }

    @FunctionalInterface
    interface Call<T> {
        T run() throws InterruptedException;
    }
}
