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
    // The throwaway SQLite file of an ephemeral engine, deleted when it stops.
    private static java.nio.file.Path ephemeralFile;

    private EmbeddedEngines() {
    }

    // Starts the engine once per JVM and returns a new in-process channel to it. Config keys: database (sqlite,
    // postgres, mysql, oracle or mssql; all but sqlite need their JDBC driver), path (SQLite file), url, user, password,
    // poolSize, namespace, engineId, owner (the integration; another one is refused on the same namespace),
    // retentionDays (closed runs are deleted after this many days, 0 keeps them), and ephemeral=true for a throwaway
    // SQLite file (workflow's deprecated IN_MEMORY mode: nothing survives a restart). replayCheck, when given,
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
        if (ephemeralFile != null) {
            for (String suffix : new String[]{"", "-wal", "-shm"}) {
                try {
                    java.nio.file.Files.deleteIfExists(java.nio.file.Path.of(ephemeralFile + suffix));
                } catch (java.io.IOException e) {
                    // A leftover temp file is harmless; the OS cleans its temp directory.
                }
            }
            ephemeralFile = null;
        }
    }

    static Engine build(Map<String, String> config, BiFunction<String, History, String> replayCheck) {
        Engine.Builder builder = Engine.builder()
                .engineId(config.getOrDefault("engineId", defaultEngineId()))
                .namespace(config.getOrDefault("namespace", "default"))
                .owner(config.get("owner"))
                .retention(java.util.concurrent.TimeUnit.DAYS.toMillis(
                        Long.parseLong(config.getOrDefault("retentionDays", "30"))));
        String database = config.getOrDefault("database", "sqlite");
        if (Boolean.parseBoolean(config.getOrDefault("ephemeral", "false"))) {
            try {
                ephemeralFile = java.nio.file.Files.createTempFile("workflow-", ".db");
            } catch (java.io.IOException e) {
                throw new IllegalStateException("cannot create the in-memory workflow database file", e);
            }
            ephemeralFile.toFile().deleteOnExit();
            return builder.sqlite(ephemeralFile.toString()).build();
        }
        switch (database) {
            case "sqlite" -> builder.sqlite(config.getOrDefault("path", "workflow.db"));
            case "postgres", "mysql", "oracle", "mssql" -> {
                String url = config.getOrDefault("url", "");
                if (url.isEmpty()) {
                    throw new IllegalArgumentException("embedded database '" + database + "' needs a 'url'");
                }
                String user = config.get("user");
                String password = config.get("password");
                switch (database) {
                    case "mysql" -> builder.mysql(url, user, password);
                    case "oracle" -> builder.oracle(url, user, password);
                    case "mssql" -> builder.mssql(url, user, password);
                    default -> builder.postgres(url, user, password);
                }
                builder.poolSize(Integer.parseInt(config.getOrDefault("poolSize", "16")));
            }
            default -> throw new IllegalArgumentException("embedded database must be 'sqlite', 'postgres', 'mysql',"
                    + " 'oracle' or 'mssql', not '" + database + "'");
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
