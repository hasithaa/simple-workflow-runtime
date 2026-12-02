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

package io.ballerina.lib.workflow.engine;

import io.grpc.ManagedChannel;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import io.temporal.worker.WorkerOptions;

import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

// The Temporal SDK (client + optional worker) connected to one engine, as an integration pod would be.
final class SdkHarness implements AutoCloseable {
    final Engine engine;
    final WorkflowServiceStubs stubs;
    final WorkflowClient client;
    private final ManagedChannel channel;
    private WorkerFactory factory;
    private boolean cache = true;

    SdkHarness(Engine engine) {
        this.engine = engine;
        this.channel = engine.newChannel();
        this.stubs = WorkflowServiceStubs.newServiceStubs(WorkflowServiceStubsOptions.newBuilder()
                .setChannel(channel)
                .build());
        this.client = WorkflowClient.newInstance(stubs, WorkflowClientOptions.newBuilder()
                .setNamespace("default")
                .build());
    }

    SdkHarness worker(String taskQueue, Consumer<Worker> register) {
        return worker(taskQueue, WorkerOptions.getDefaultInstance(), register);
    }

    // Workers without a workflow cache: every workflow task replays the workflow's whole history.
    SdkHarness withoutCache() {
        cache = false;
        return this;
    }

    SdkHarness worker(String taskQueue, WorkerOptions options, Consumer<Worker> register) {
        factory = cache ? WorkerFactory.newInstance(client) : WorkerFactory.newInstance(client,
                io.temporal.worker.WorkerFactoryOptions.newBuilder().setWorkflowCacheSize(0).build());
        register.accept(factory.newWorker(taskQueue, options));
        factory.start();
        return this;
    }

    // Stops the worker abruptly, as a crashing pod would.
    void killWorker() {
        if (factory != null) {
            factory.shutdownNow();
            factory.awaitTermination(5, TimeUnit.SECONDS);
            factory = null;
        }
    }

    @Override
    public void close() {
        killWorker();
        stubs.shutdownNow();
        channel.shutdownNow();
    }
}
