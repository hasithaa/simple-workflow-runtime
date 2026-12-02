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

import io.ballerina.lib.workflow.engine.core.EngineCore;
import io.ballerina.lib.workflow.engine.frontend.OperatorServiceImpl;
import io.ballerina.lib.workflow.engine.frontend.WorkflowServiceImpl;
import io.ballerina.lib.workflow.engine.store.Database;
import io.ballerina.lib.workflow.engine.store.Dialect;
import io.ballerina.lib.workflow.engine.store.PgListener;
import io.ballerina.lib.workflow.engine.store.PollingListener;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

// An embedded workflow engine serving the Temporal API in-process. Several engines may share one Postgres database.
public final class Engine implements AutoCloseable {
    public static final String VERSION = "0.1.0";
    // Schema level this engine reads and writes; raised only with an additive migration.
    public static final int SCHEMA_LEVEL = 1;
    private static final Logger LOG = LoggerFactory.getLogger(Engine.class);
    private static final String HEALTH_SERVICE = "temporal.api.workflowservice.v1.WorkflowService";
    private static final long SQLITE_LOCK_STALE_MS = 30_000;

    private final Builder config;
    private final String engineId;
    private Database db;
    private EngineCore core;
    private Server server;
    private Server networkServer;
    private ExecutorService rpcExecutor;
    private ScheduledExecutorService housekeeping;
    private AutoCloseable listener;
    private java.nio.channels.FileChannel lockChannel;

    private Engine(Builder config) {
        this.config = config;
        this.engineId = config.engineId != null ? config.engineId : UUID.randomUUID().toString();
    }

    public static Builder builder() {
        return new Builder();
    }

    public String engineId() {
        return engineId;
    }

    public synchronized Engine start() {
        if (server != null) {
            return this;
        }
        db = config.sqlitePath != null ? Database.sqlite(config.sqlitePath) : switch (config.server) {
            case MYSQL -> Database.mysql(config.jdbcUrl, config.user, config.password, config.poolSize);
            case ORACLE -> Database.oracle(config.jdbcUrl, config.user, config.password, config.poolSize);
            case MSSQL -> Database.mssql(config.jdbcUrl, config.user, config.password, config.poolSize);
            default -> Database.postgres(config.jdbcUrl, config.user, config.password, config.poolSize);
        };
        try {
            if (config.manageSchema) {
                db.applySchema();
            }
            db.checkSchema(SCHEMA_LEVEL, config.manageSchema);
            if (db.dialect() == Dialect.SQLITE) {
                acquireSqliteLock();
            }
            core = new EngineCore(db, engineId, config.replayVerifier);
            EngineCore started = core;
            db.setPublishListener(started::onPublished);
            if (db.dialect() == Dialect.POSTGRES) {
                PgListener pg = new PgListener(db, started::onPublished, engineId);
                listener = pg;
                pg.start();
            } else if (db.dialect().clustered()) {
                PollingListener polling = new PollingListener(db, started::onPublished, engineId);
                listener = polling;
                polling.start();
            }
            core.namespaces().register(config.namespace, config.retentionMs, config.owner);
            rpcExecutor = Executors.newVirtualThreadPerTaskExecutor();
            HealthStatusManager health = new HealthStatusManager();
            health.setStatus(HEALTH_SERVICE, io.grpc.health.v1.HealthCheckResponse.ServingStatus.SERVING);
            server = InProcessServerBuilder.forName(serverName())
                    .executor(rpcExecutor)
                    .addService(new WorkflowServiceImpl(core, config.maxPollMs, "wf-engine-" + VERSION))
                    .addService(new OperatorServiceImpl(core))
                    .addService(health.getHealthService())
                    .build()
                    .start();
            if (config.port >= 0) {
                // The optional network port: same services, for the Temporal CLI and UI, tools and other processes.
                networkServer = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forPort(config.port)
                        .executor(rpcExecutor)
                        .addService(new WorkflowServiceImpl(core, config.maxPollMs, "wf-engine-" + VERSION))
                        .addService(new OperatorServiceImpl(core))
                        .addService(health.getHealthService())
                        .build()
                        .start();
                LOG.info("workflow engine {} listening on port {}", engineId, networkServer.getPort());
            }
            core.start();
            LOG.info("workflow engine {} started on {}", engineId, db.dialect());
            return this;
        } catch (IOException e) {
            close();
            throw new UncheckedIOException(e);
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    public io.ballerina.lib.workflow.engine.core.Versioning versioning() {
        return core.versioning();
    }

    // Deletes closed runs past their retention now; each engine also does this every minute.
    public int sweepRetention() {
        return core.sweepRetention();
    }

    public io.ballerina.lib.workflow.engine.core.Namespaces.Namespace namespace(String name) {
        return core.namespaces().resolve(name);
    }

    // A channel to this engine for the Temporal SDK (WorkflowServiceStubsOptions.setChannel).
    public ManagedChannel newChannel() {
        return InProcessChannelBuilder.forName(serverName()).directExecutor().build();
    }

    private String serverName() {
        return "wf-engine-" + engineId;
    }

    @Override
    public synchronized void close() {
        // Interrupt handlers first: a long poll left running after shutdown could claim a task nobody receives.
        if (networkServer != null) {
            networkServer.shutdownNow();
            networkServer = null;
        }
        if (server != null) {
            server.shutdownNow();
        }
        if (rpcExecutor != null) {
            rpcExecutor.shutdownNow();
        }
        if (server != null) {
            try {
                server.awaitTermination(5, TimeUnit.SECONDS);
                if (rpcExecutor != null) {
                    rpcExecutor.awaitTermination(5, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            server = null;
        }
        rpcExecutor = null;
        if (listener != null) {
            try {
                listener.close();
            } catch (Exception e) {
                // Closing a listener only stops its thread.
            }
            listener = null;
        }
        if (core != null) {
            core.close();
            core = null;
        }
        if (housekeeping != null) {
            housekeeping.shutdownNow();
            housekeeping = null;
            releaseSqliteLock();
        }
        closeQuietly(lockChannel);
        lockChannel = null;
        if (db != null) {
            db.close();
            db = null;
        }
    }

    // One engine per SQLite file: a lock row with a heartbeat refuses a second live engine.
    private void acquireSqliteLock() {
        Boolean fileLock = lockSqliteFile();
        db.inTx(tx -> {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT owner, " + tx.dialect().nowMillis() + " - heartbeat_ms FROM wf_engine_lock WHERE id = 1")) {
                try (ResultSet rs = ps.executeQuery()) {
                    boolean liveOwner = rs.next() && !rs.getString(1).equals(engineId)
                            && rs.getLong(2) < SQLITE_LOCK_STALE_MS;
                    if (liveOwner && fileLock != Boolean.TRUE) {
                        throw new IllegalStateException("the SQLite database is in use by engine "
                                + rs.getString(1) + "; clustering needs a server database");
                    }
                    if (fileLock == Boolean.FALSE) {
                        throw new IllegalStateException("the SQLite database " + config.sqlitePath
                                + " is in use by another process; clustering needs a server database");
                    }
                    if (liveOwner) {
                        // The file lock is ours, so that engine's process has died: a restart need not wait.
                        LOG.info("Taking over the SQLite database from engine {}, which stopped without closing",
                                rs.getString(1));
                    }
                }
            }
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "INSERT INTO wf_engine_lock (id, owner, heartbeat_ms) VALUES (1, ?, " + tx.dialect().nowMillis()
                            + ") ON CONFLICT (id) DO UPDATE SET owner = excluded.owner,"
                            + " heartbeat_ms = excluded.heartbeat_ms")) {
                ps.setString(1, engineId);
                ps.executeUpdate();
            }
            return null;
        });
        housekeeping = Executors.newSingleThreadScheduledExecutor(r -> Thread.ofPlatform().daemon()
                .name("wf-engine-lock-" + engineId).unstarted(r));
        housekeeping.scheduleAtFixedRate(this::heartbeatSqliteLock, 10, 10, TimeUnit.SECONDS);
    }

    // An OS lock on <file>.lock, freed when the process dies, unlike the heartbeat row.
    // True when held, false when another engine holds it, null when there is no file to lock.
    private Boolean lockSqliteFile() {
        String path = config.sqlitePath;
        if (path.isEmpty() || path.startsWith(":memory:") || path.startsWith("file:")) {
            return null;
        }
        java.nio.channels.FileChannel channel = null;
        try {
            channel = java.nio.channels.FileChannel.open(java.nio.file.Path.of(path + ".lock"),
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.WRITE);
            if (channel.tryLock() != null) {
                lockChannel = channel;
                return true;
            }
        } catch (java.nio.channels.OverlappingFileLockException e) {
            // Another engine in this JVM holds it.
        } catch (IOException e) {
            LOG.warn("Cannot lock {}.lock; relying on the heartbeat row", path, e);
            closeQuietly(channel);
            return null;
        }
        closeQuietly(channel);
        return false;
    }

    private static void closeQuietly(java.nio.channels.FileChannel channel) {
        if (channel != null) {
            try {
                channel.close();
            } catch (IOException e) {
                // Closing also drops the lock; nothing else to do.
            }
        }
    }

    private void heartbeatSqliteLock() {
        try {
            db.inTx(tx -> {
                try (PreparedStatement ps = tx.connection().prepareStatement("UPDATE wf_engine_lock SET heartbeat_ms = "
                        + tx.dialect().nowMillis() + " WHERE id = 1 AND owner = ?")) {
                    ps.setString(1, engineId);
                    ps.executeUpdate();
                }
                return null;
            });
        } catch (RuntimeException e) {
            LOG.warn("SQLite lock heartbeat failed", e);
        }
    }

    private void releaseSqliteLock() {
        try {
            db.inTx(tx -> {
                try (PreparedStatement ps = tx.connection().prepareStatement(
                        "DELETE FROM wf_engine_lock WHERE id = 1 AND owner = ?")) {
                    ps.setString(1, engineId);
                    ps.executeUpdate();
                }
                return null;
            });
        } catch (RuntimeException e) {
            LOG.warn("SQLite lock release failed", e);
        }
        closeQuietly(lockChannel);
        lockChannel = null;
    }

    public static final class Builder {
        private String jdbcUrl;
        private String user;
        private String password;
        private int poolSize = 16;
        private String sqlitePath;
        private Dialect server = Dialect.POSTGRES;
        private String engineId;
        private String namespace = "default";
        private String owner;
        private long retentionMs = TimeUnit.DAYS.toMillis(30);
        private long maxPollMs = 60_000;
        private boolean manageSchema = true;
        private ReplayVerifier replayVerifier;
        private int port = -1;

        public Builder postgres(String jdbcUrl, String user, String password) {
            return server(Dialect.POSTGRES, jdbcUrl, user, password);
        }

        // MySQL 8.0 or later (SKIP LOCKED); the integration brings the JDBC driver.
        public Builder mysql(String jdbcUrl, String user, String password) {
            return server(Dialect.MYSQL, jdbcUrl, user, password);
        }

        // Oracle 19c or later; the integration brings the JDBC driver.
        public Builder oracle(String jdbcUrl, String user, String password) {
            return server(Dialect.ORACLE, jdbcUrl, user, password);
        }

        // SQL Server 2019 or later (Azure SQL Edge for tests), with read committed snapshot on; the integration
        // brings the JDBC driver.
        public Builder mssql(String jdbcUrl, String user, String password) {
            return server(Dialect.MSSQL, jdbcUrl, user, password);
        }

        private Builder server(Dialect dialect, String jdbcUrl, String user, String password) {
            this.server = dialect;
            this.jdbcUrl = Objects.requireNonNull(jdbcUrl);
            this.user = user;
            this.password = password;
            this.sqlitePath = null;
            return this;
        }

        public Builder sqlite(String path) {
            this.sqlitePath = Objects.requireNonNull(path);
            this.jdbcUrl = null;
            return this;
        }

        public Builder poolSize(int poolSize) {
            this.poolSize = poolSize;
            return this;
        }

        public Builder engineId(String engineId) {
            this.engineId = engineId;
            return this;
        }

        public Builder namespace(String namespace) {
            this.namespace = namespace;
            return this;
        }

        // The integration this engine serves; the namespace is refused if another integration already owns it.
        public Builder owner(String owner) {
            this.owner = owner;
            return this;
        }

        public Builder retention(long millis) {
            this.retentionMs = millis;
            return this;
        }

        public Builder maxPoll(long millis) {
            this.maxPollMs = millis;
            return this;
        }

        public Builder manageSchema(boolean manageSchema) {
            this.manageSchema = manageSchema;
            return this;
        }

        // Also serves the API on this TCP port (0 picks a free one); off by default.
        public Builder listen(int port) {
            this.port = port;
            return this;
        }

        // Enables the safe upgrade of pinned runs to a new current version (see ReplayVerifier).
        public Builder replayVerifier(ReplayVerifier verifier) {
            this.replayVerifier = verifier;
            return this;
        }

        public Engine build() {
            if (jdbcUrl == null && sqlitePath == null) {
                throw new IllegalStateException("configure postgres(...), mysql(...), oracle(...), mssql(...) or sqlite(...)");
            }
            return new Engine(this);
        }
    }
}
