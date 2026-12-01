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

package io.ballerina.lib.workflow.engine.embedded;

import io.ballerina.lib.workflow.engine.Engine;
import io.grpc.ManagedChannel;
import io.temporal.api.history.v1.History;

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.util.Map;
import java.util.function.BiFunction;

// The entry point the ballerina/workflow module calls, by class name, in EMBEDDED mode. Its signature uses only JDK,
// gRPC and Temporal API types, so neither side needs the other at compile time; importing
// ballerina/workflow.runtime puts this class on the classpath.
public final class EmbeddedEngines {
    private static Engine engine;

    private EmbeddedEngines() {
    }

    // Starts the engine once per JVM and returns a new in-process channel to it. Config keys: database (sqlite or
    // postgres), path (SQLite file), url, user, password, poolSize, namespace, engineId. replayCheck, when given,
    // enables the safe upgrade of pinned runs: (workflowType, history) -> null if it replays, else why not.
    public static synchronized ManagedChannel channel(Map<String, String> config,
                                                      BiFunction<String, History, String> replayCheck) {
        if (engine == null) {
            engine = build(config, replayCheck).start();
        }
        return engine.newChannel();
    }

    public static synchronized void stop() {
        if (engine != null) {
            engine.close();
            engine = null;
        }
    }

    static Engine build(Map<String, String> config, BiFunction<String, History, String> replayCheck) {
        Engine.Builder builder = Engine.builder()
                .engineId(config.getOrDefault("engineId", defaultEngineId()))
                .namespace(config.getOrDefault("namespace", "default"));
        String database = config.getOrDefault("database", "sqlite");
        switch (database) {
            case "sqlite" -> builder.sqlite(config.getOrDefault("path", "workflow.db"));
            case "postgres" -> {
                String url = config.getOrDefault("url", "");
                if (url.isEmpty()) {
                    throw new IllegalArgumentException("embedded database 'postgres' needs a 'url'");
                }
                builder.postgres(url, config.get("user"), config.get("password"))
                        .poolSize(Integer.parseInt(config.getOrDefault("poolSize", "16")));
            }
            default -> throw new IllegalArgumentException("embedded database must be 'sqlite' or 'postgres', not '"
                    + database + "'");
        }
        if (replayCheck != null) {
            builder.replayVerifier((deployment, buildId, workflowId, workflowType, history) ->
                    replayCheck.apply(workflowType, history));
        }
        return builder.build();
    }

    // Unique per pod and process, so a restarted pod is a new engine in the database's lease and lock rows.
    private static String defaultEngineId() {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "unknown-host";
        }
        return host + "-" + ManagementFactory.getRuntimeMXBean().getPid() + "-" + System.currentTimeMillis();
    }
}
