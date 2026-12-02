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

package io.ballerina.lib.workflow.engine.store;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.function.Consumer;

// LISTEN/NOTIFY for databases without it (MySQL, Oracle): a transaction writes its wake-up keys to wf_signals, and
// every engine polls that table. As with Postgres, a missed signal only delays a task to the next database poll.
public final class PollingListener implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(PollingListener.class);
    private static final long POLL_MS = 100;
    private static final long KEEP_MS = 60_000;
    private static final long CLEANUP_MS = 30_000;
    // Ids commit out of order; re-reading a window below the highest seen id catches the late ones.
    private static final long WINDOW = 200;
    private static final int MAX_SEEN = 4096;

    private final Database db;
    private final Consumer<String> onKey;
    private final Thread thread;
    private final Set<Long> seen = new LinkedHashSet<>();
    private volatile boolean running = true;

    public PollingListener(Database db, Consumer<String> onKey, String engineId) {
        this.db = db;
        this.onKey = onKey;
        this.thread = Thread.ofPlatform().daemon().name("wf-signals-" + engineId).unstarted(this::run);
    }

    // Written inside the publishing transaction, so other engines see the keys only if it commits.
    static void publish(Connection conn, Dialect dialect, Set<String> keys) throws SQLException {
        if (keys.isEmpty()) {
            return;
        }
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO wf_signals (keys_text, created_ms) VALUES (?, " + dialect.nowMillis() + ")")) {
            ps.setString(1, String.join("\n", keys));
            ps.executeUpdate();
        }
    }

    public void start() {
        thread.start();
    }

    private void run() {
        long highest = db.read(tx -> {
            try (PreparedStatement ps = tx.connection().prepareStatement("SELECT MAX(id) FROM wf_signals");
                 ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        });
        long lastCleanup = System.currentTimeMillis();
        while (running) {
            try {
                highest = poll(highest);
                if (System.currentTimeMillis() - lastCleanup > CLEANUP_MS) {
                    cleanup();
                    lastCleanup = System.currentTimeMillis();
                }
                Thread.sleep(POLL_MS);
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                if (!running) {
                    return;
                }
                LOG.warn("signal poll failed; retrying", e);
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    return;
                }
            }
        }
    }

    private long poll(long highest) {
        long from = highest - WINDOW;
        long[] top = {highest};
        db.read(tx -> {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT id, keys_text FROM wf_signals WHERE id > ? ORDER BY id")) {
                ps.setLong(1, from);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        long id = rs.getLong(1);
                        top[0] = Math.max(top[0], id);
                        if (!seen.add(id)) {
                            continue;
                        }
                        String keys = rs.getString(2);
                        for (String key : keys == null ? new String[0] : keys.split("\n")) {
                            if (!key.isEmpty()) {
                                onKey.accept(key);
                            }
                        }
                    }
                }
            }
            return null;
        });
        while (seen.size() > MAX_SEEN) {
            seen.remove(seen.iterator().next());
        }
        return top[0];
    }

    // Any engine may delete old signals; every engine has read them long before.
    private void cleanup() {
        db.inTx(tx -> {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "DELETE FROM wf_signals WHERE created_ms < " + tx.dialect().nowMillis() + " - " + KEEP_MS)) {
                ps.executeUpdate();
            }
            return null;
        });
    }

    @Override
    public void close() {
        running = false;
        thread.interrupt();
        try {
            thread.join(3000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
