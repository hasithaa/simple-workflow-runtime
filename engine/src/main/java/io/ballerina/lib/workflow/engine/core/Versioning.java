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

import io.ballerina.lib.workflow.engine.ReplayVerifier;
import io.ballerina.lib.workflow.engine.store.Database;
import io.ballerina.lib.workflow.engine.store.Dialect;
import io.ballerina.lib.workflow.engine.store.Tx;
import io.temporal.api.deployment.v1.WorkerDeploymentOptions;
import io.temporal.api.enums.v1.WorkerDeploymentVersionStatus;
import io.temporal.api.enums.v1.WorkerVersioningMode;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.history.v1.HistoryEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

// Worker versioning for one integration: its deployment, the versions (build ids) workers poll with, which version is
// current, task routing by version, and the safe upgrade of pinned runs to a new current version.
public final class Versioning implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(Versioning.class);
    private static final long REGISTER_EVERY_MS = 10_000;
    private static final long CURRENT_CACHE_MS = 2_000;
    private static final long UPGRADE_EVERY_MS = 5_000;
    private static final long UPGRADE_LEASE_MS = 60_000;
    private static final long LOCAL_BUILD_TTL_MS = 60_000;
    private static final int UPGRADE_BATCH = 50;

    private final Database db;
    private final ExecutionStore store;
    private final HistoryEngine history;
    private final String engineId;
    private final ReplayVerifier verifier;
    private final ConcurrentHashMap<String, Long> registered = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Current> currents = new ConcurrentHashMap<>();
    // Versions whose workers poll through this engine; only those can verify a replay here.
    private final ConcurrentHashMap<Version, Long> localBuilds = new ConcurrentHashMap<>();
    private final Thread upgrader;
    private volatile boolean running = true;

    public record Version(String namespaceId, String deployment, String buildId) {
    }

    private record Current(String buildId, long loadedMs) {
    }

    public record VersionInfo(String buildId, WorkerDeploymentVersionStatus status, long firstPollMs, long lastPollMs,
                              long currentSinceMs, long openPinnedRuns) {
    }

    public record DeploymentInfo(String name, String currentBuildId, boolean manual, long createdMs, long changedMs,
                                 List<VersionInfo> versions) {
    }

    public record UpgradeFailure(String runId, String fromBuild, String toBuild, String message, long atMs) {
    }

    Versioning(Database db, ExecutionStore store, HistoryEngine history, String engineId, ReplayVerifier verifier) {
        this.db = db;
        this.store = store;
        this.history = history;
        this.engineId = engineId;
        this.verifier = verifier;
        this.upgrader = Thread.ofPlatform().daemon().name("wf-upgrade-" + engineId).unstarted(this::upgradeLoop);
    }

    void start() {
        if (verifier != null) {
            upgrader.start();
        }
    }

    static String deployKey(String namespaceId, String deployment) {
        return "deploy|" + namespaceId + "|" + deployment;
    }

    void onDeploymentChanged(String key) {
        String[] parts = key.split("\\|", 3);
        if (parts.length == 3) {
            currents.remove(parts[1] + "|" + parts[2]);
        }
    }

    // ---------------------------------------------------------------- routing

    // The claim filter for a poll; also records the poller's version, which may make it current.
    ExecutionStore.BuildFilter filterFor(String namespaceId, WorkerDeploymentOptions options) {
        if (options == null || options.getWorkerVersioningMode() != WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED
                || options.getBuildId().isEmpty() || options.getDeploymentName().isEmpty()) {
            return ExecutionStore.BuildFilter.UNVERSIONED;
        }
        Version version = new Version(namespaceId, options.getDeploymentName(), options.getBuildId());
        localBuilds.put(version, System.currentTimeMillis());
        register(version);
        return new ExecutionStore.BuildFilter(version.buildId(),
                version.buildId().equals(current(namespaceId, version.deployment())));
    }

    private void register(Version v) {
        String key = v.namespaceId() + "|" + v.deployment() + "|" + v.buildId();
        long now = System.currentTimeMillis();
        Long last = registered.get(key);
        if (last != null && now - last < REGISTER_EVERY_MS) {
            return;
        }
        registered.put(key, now);
        db.inTx(tx -> {
            boolean firstSeen;
            String now1 = tx.dialect().nowMillis();
            firstSeen = tx.insertIgnore("INSERT INTO wf_deployment_versions (namespace_id, deployment, build_id,"
                    + " first_poll_ms, last_poll_ms) VALUES (?, ?, ?, " + now1 + ", " + now1 + ")", ps -> {
                        ps.setString(1, v.namespaceId());
                        ps.setString(2, v.deployment());
                        ps.setString(3, v.buildId());
                    }) == 1;
            if (!firstSeen) {
                try (PreparedStatement ps = tx.connection().prepareStatement(
                        "UPDATE wf_deployment_versions SET last_poll_ms = " + now1
                                + " WHERE namespace_id = ? AND deployment = ? AND build_id = ?")) {
                    ps.setString(1, v.namespaceId());
                    ps.setString(2, v.deployment());
                    ps.setString(3, v.buildId());
                    ps.executeUpdate();
                }
            }
            tx.insertIgnore("INSERT INTO wf_deployments (namespace_id, deployment, current_build_id, manual,"
                    + " created_ms, changed_ms) VALUES (?, ?, NULL, 0, " + now1 + ", " + now1 + ")", ps -> {
                        ps.setString(1, v.namespaceId());
                        ps.setString(2, v.deployment());
                    });
            // Automatic promotion: a version polling for the first time is the rollout of a new version.
            String current = loadCurrent(tx, v.namespaceId(), v.deployment(), true);
            boolean manual = isManual(tx, v.namespaceId(), v.deployment());
            if (current == null || (firstSeen && !manual && !current.equals(v.buildId()))) {
                promote(tx, v.namespaceId(), v.deployment(), current, v.buildId(), false);
            }
            return null;
        });
    }

    String current(String namespaceId, String deployment) {
        String key = namespaceId + "|" + deployment;
        Current cached = currents.get(key);
        long now = System.currentTimeMillis();
        if (cached != null && now - cached.loadedMs() < CURRENT_CACHE_MS) {
            return cached.buildId();
        }
        String build = db.read(tx -> loadCurrent(tx, namespaceId, deployment, false));
        currents.put(key, new Current(build, now));
        return build;
    }

    // An auto-upgrade run's sticky worker may be on an older version than current; its next task then skips the
    // sticky queue and goes to the current version at once instead of after the sticky timeout.
    boolean stickyUsable(MutableState ms) {
        if (ms.deploymentName == null || ms.stickyBuildId == null) {
            return true;
        }
        if (ms.buildId != null) {
            return ms.buildId.equals(ms.stickyBuildId);
        }
        return ms.stickyBuildId.equals(current(ms.namespaceId, ms.deploymentName));
    }

    // ---------------------------------------------------------------- management

    public void setCurrent(String namespaceId, String deployment, String buildId, boolean allowNoPollers) {
        db.inTx(tx -> {
            if (!allowNoPollers && !versionExists(tx, namespaceId, deployment, buildId)) {
                throw Errors.invalidArgument("version " + deployment + "." + buildId + " has no pollers");
            }
            tx.insertIgnore("INSERT INTO wf_deployments (namespace_id, deployment, current_build_id, manual,"
                    + " created_ms, changed_ms) VALUES (?, ?, NULL, 1, " + tx.dialect().nowMillis() + ", "
                    + tx.dialect().nowMillis() + ")", ps -> {
                        ps.setString(1, namespaceId);
                        ps.setString(2, deployment);
                    });
            String current = loadCurrent(tx, namespaceId, deployment, true);
            promote(tx, namespaceId, deployment, current, buildId, true);
            return null;
        });
    }

    public List<String> deployments(String namespaceId) {
        return db.read(tx -> {
            List<String> out = new ArrayList<>();
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT deployment FROM wf_deployments WHERE namespace_id = ? ORDER BY deployment")) {
                ps.setString(1, namespaceId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(rs.getString(1));
                    }
                }
            }
            return out;
        });
    }

    // A non-current version is DRAINING while runs pinned to it are open, DRAINED once none are; then its pods can go.
    public DeploymentInfo describe(String namespaceId, String deployment) {
        return db.read(tx -> {
            String current;
            boolean manual;
            long created;
            long changed;
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT current_build_id, manual, created_ms, changed_ms FROM wf_deployments"
                            + " WHERE namespace_id = ? AND deployment = ?")) {
                ps.setString(1, namespaceId);
                ps.setString(2, deployment);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        throw Errors.notFound("worker deployment " + deployment + " is not found");
                    }
                    current = rs.getString(1);
                    manual = rs.getInt(2) == 1;
                    created = rs.getLong(3);
                    changed = rs.getLong(4);
                }
            }
            List<VersionInfo> versions = new ArrayList<>();
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT v.build_id, v.first_poll_ms, v.last_poll_ms, v.current_since_ms, v.last_current_ms,"
                            + " (SELECT COUNT(*) FROM wf_executions e WHERE e.namespace_id = v.namespace_id"
                            + " AND e.build_id = v.build_id AND e.status = ?)"
                            + " FROM wf_deployment_versions v WHERE v.namespace_id = ? AND v.deployment = ?"
                            + " ORDER BY v.first_poll_ms")) {
                ps.setInt(1, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE);
                ps.setString(2, namespaceId);
                ps.setString(3, deployment);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String build = rs.getString(1);
                        long open = rs.getLong(6);
                        boolean wasCurrent = rs.getObject(4) != null;
                        WorkerDeploymentVersionStatus status = build.equals(current)
                                ? WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT
                                : open > 0 ? WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING
                                : wasCurrent ? WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED
                                : WorkerDeploymentVersionStatus.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE;
                        versions.add(new VersionInfo(build, status, rs.getLong(2), rs.getLong(3),
                                rs.getLong(4), open));
                    }
                }
            }
            return new DeploymentInfo(deployment, current, manual, created, changed, versions);
        });
    }

    public List<UpgradeFailure> upgradeFailures(String namespaceId) {
        return db.read(tx -> {
            List<UpgradeFailure> out = new ArrayList<>();
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT run_id, from_build, to_build, message, at_ms FROM wf_upgrade_failures"
                            + " WHERE namespace_id = ? ORDER BY at_ms")) {
                ps.setString(1, namespaceId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(new UpgradeFailure(rs.getString(1), rs.getString(2), rs.getString(3),
                                rs.getString(4), rs.getLong(5)));
                    }
                }
            }
            return out;
        });
    }

    // ---------------------------------------------------------------- safe upgrade

    // Engines whose local worker runs the current version replay runs pinned to older versions on that code and
    // move the ones that replay cleanly; one engine at a time holds the deployment's upgrade lease.
    private void upgradeLoop() {
        while (running) {
            try {
                Thread.sleep(UPGRADE_EVERY_MS);
                long now = System.currentTimeMillis();
                for (Map.Entry<Version, Long> e : localBuilds.entrySet()) {
                    Version v = e.getKey();
                    if (now - e.getValue() > LOCAL_BUILD_TTL_MS) {
                        localBuilds.remove(v);
                    } else if (v.buildId().equals(current(v.namespaceId(), v.deployment()))) {
                        upgradeOnce(v);
                    }
                }
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                if (running) {
                    LOG.warn("version upgrade round failed", e);
                }
            }
        }
    }

    // Runs one upgrade round for a deployment whose current version is local; returns how many runs moved.
    public int upgradeOnce(Version local) {
        if (verifier == null || !acquireUpgradeLease(local)) {
            return 0;
        }
        List<String> candidates = db.read(tx -> pinnedBehind(tx, local));
        int moved = 0;
        for (String runId : candidates) {
            ExecutionStore.Loaded loaded = db.read(tx -> store.load(tx, local.namespaceId(), runId, false));
            if (loaded == null || !loaded.state().isRunning() || loaded.state().buildId == null) {
                continue;
            }
            MutableState ms = loaded.state();
            String from = ms.buildId;
            long next = ms.nextEventId;
            List<HistoryEvent> events = db.read(tx -> store.readHistory(tx.connection(), local.namespaceId(), runId,
                    1, next - 1));
            String failure;
            try {
                failure = verifier.verify(local.deployment(), local.buildId(), ms.workflowId, ms.workflowType,
                        io.temporal.api.history.v1.History.newBuilder().addAllEvents(events).build());
            } catch (RuntimeException e) {
                failure = String.valueOf(e.getMessage());
            }
            if (failure == null) {
                if (history.repin(local.namespaceId(), runId, from, local.buildId(), next)) {
                    moved++;
                }
            } else {
                recordFailure(local.namespaceId(), runId, from, local.buildId(), failure);
            }
        }
        return moved;
    }

    // A lease taken before the current version last changed belongs to an engine of an older version (alive or not),
    // so an engine of the new current version takes it over at once instead of waiting for it to expire.
    private boolean acquireUpgradeLease(Version v) {
        return db.inTx(tx -> {
            String now = tx.dialect().nowMillis();
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "UPDATE wf_deployments SET upgrade_owner = ?, upgrade_lease_ms = " + now + " + ?"
                            + " WHERE namespace_id = ? AND deployment = ? AND (upgrade_owner IS NULL"
                            + " OR upgrade_owner = ? OR upgrade_lease_ms <= " + now
                            + " OR changed_ms > upgrade_lease_ms - ?)")) {
                ps.setString(1, engineId);
                ps.setLong(2, UPGRADE_LEASE_MS);
                ps.setString(3, v.namespaceId());
                ps.setString(4, v.deployment());
                ps.setString(5, engineId);
                ps.setLong(6, UPGRADE_LEASE_MS);
                return ps.executeUpdate() == 1;
            }
        });
    }

    // A stopping engine hands its upgrade leases back, so the next engine need not wait for them to expire.
    private void releaseUpgradeLeases() {
        db.inTx(tx -> {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "UPDATE wf_deployments SET upgrade_owner = NULL, upgrade_lease_ms = NULL WHERE upgrade_owner = ?")) {
                ps.setString(1, engineId);
                ps.executeUpdate();
            }
            return null;
        });
    }

    // Open runs pinned to another version of the deployment that have not already failed to replay on this one.
    private List<String> pinnedBehind(Tx tx, Version current) throws SQLException {
        List<String> runs = new ArrayList<>();
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "SELECT e.run_id FROM wf_executions e WHERE e.namespace_id = ? AND e.status = ?"
                        + " AND e.build_id IS NOT NULL AND e.build_id != ? AND e.build_id IN (SELECT v.build_id"
                        + " FROM wf_deployment_versions v WHERE v.namespace_id = ? AND v.deployment = ?)"
                        + " AND NOT EXISTS (SELECT 1 FROM wf_upgrade_failures f WHERE f.namespace_id = e.namespace_id"
                        + " AND f.run_id = e.run_id AND f.to_build = ?) ORDER BY e.start_ms" + tx.dialect().limit())) {
            ps.setString(1, current.namespaceId());
            ps.setInt(2, WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE);
            ps.setString(3, current.buildId());
            ps.setString(4, current.namespaceId());
            ps.setString(5, current.deployment());
            ps.setString(6, current.buildId());
            ps.setInt(7, UPGRADE_BATCH);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    runs.add(rs.getString(1));
                }
            }
        }
        return runs;
    }

    private void recordFailure(String namespaceId, String runId, String from, String to, String message) {
        db.inTx(tx -> {
            tx.insertIgnore("INSERT INTO wf_upgrade_failures (namespace_id, run_id, from_build, to_build, message,"
                    + " at_ms) VALUES (?, ?, ?, ?, ?, " + tx.dialect().nowMillis() + ")", ps -> {
                        ps.setString(1, namespaceId);
                        ps.setString(2, runId);
                        ps.setString(3, from);
                        ps.setString(4, to);
                        ps.setString(5, message.length() > 2000 ? message.substring(0, 2000) : message);
                    });
            return null;
        });
        LOG.warn("run {} stays on version {}: replay on {} failed: {}", runId, from, to, message);
    }

    // ---------------------------------------------------------------- helpers

    private void promote(Tx tx, String namespaceId, String deployment, String from, String to, boolean manual)
            throws SQLException {
        if (Objects.equals(from, to)) {
            if (manual) {
                setManual(tx, namespaceId, deployment);
            }
            return;
        }
        String now = tx.dialect().nowMillis();
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "UPDATE wf_deployments SET current_build_id = ?, changed_ms = " + now
                        + (manual ? ", manual = 1" : "") + " WHERE namespace_id = ? AND deployment = ?")) {
            ps.setString(1, to);
            ps.setString(2, namespaceId);
            ps.setString(3, deployment);
            ps.executeUpdate();
        }
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "UPDATE wf_deployment_versions SET current_since_ms = " + now
                        + " WHERE namespace_id = ? AND deployment = ? AND build_id = ?")) {
            ps.setString(1, namespaceId);
            ps.setString(2, deployment);
            ps.setString(3, to);
            ps.executeUpdate();
        }
        if (from != null) {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "UPDATE wf_deployment_versions SET last_current_ms = " + now
                            + " WHERE namespace_id = ? AND deployment = ? AND build_id = ?")) {
                ps.setString(1, namespaceId);
                ps.setString(2, deployment);
                ps.setString(3, from);
                ps.executeUpdate();
            }
        }
        tx.publish(deployKey(namespaceId, deployment));
        LOG.info("deployment {} current version {} -> {}{}", deployment, from, to, manual ? " (manual)" : "");
    }

    private static void setManual(Tx tx, String namespaceId, String deployment) throws SQLException {
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "UPDATE wf_deployments SET manual = 1 WHERE namespace_id = ? AND deployment = ?")) {
            ps.setString(1, namespaceId);
            ps.setString(2, deployment);
            ps.executeUpdate();
        }
    }

    private static Dialect.Lock lock(boolean forUpdate) {
        return forUpdate ? Dialect.Lock.UPDATE : Dialect.Lock.NONE;
    }

    private static String loadCurrent(Tx tx, String namespaceId, String deployment, boolean forUpdate)
            throws SQLException {
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "SELECT current_build_id FROM " + tx.dialect().from("wf_deployments", lock(forUpdate))
                        + " WHERE namespace_id = ? AND deployment = ?" + tx.dialect().lockClause(lock(forUpdate)))) {
            ps.setString(1, namespaceId);
            ps.setString(2, deployment);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private static boolean isManual(Tx tx, String namespaceId, String deployment) throws SQLException {
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "SELECT manual FROM wf_deployments WHERE namespace_id = ? AND deployment = ?")) {
            ps.setString(1, namespaceId);
            ps.setString(2, deployment);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) == 1;
            }
        }
    }

    private static boolean versionExists(Tx tx, String namespaceId, String deployment, String buildId)
            throws SQLException {
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "SELECT 1 FROM wf_deployment_versions WHERE namespace_id = ? AND deployment = ? AND build_id = ?")) {
            ps.setString(1, namespaceId);
            ps.setString(2, deployment);
            ps.setString(3, buildId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    @Override
    public void close() {
        running = false;
        upgrader.interrupt();
        try {
            releaseUpgradeLeases();
        } catch (RuntimeException e) {
            LOG.debug("upgrade leases not released; they expire", e);
        }
    }
}
