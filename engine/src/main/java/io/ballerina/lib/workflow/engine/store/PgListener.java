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

import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.function.Consumer;

// Receives the wake-up keys other engines publish, so a long poll here wakes as soon as their transaction commits.
// Polling stays the fallback: a lost notification only delays a task to the next database poll.
public final class PgListener implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(PgListener.class);
    private static final int WAIT_MS = 500;
    private static final long RECONNECT_MS = 1000;

    private final Database db;
    private final Consumer<String> onKey;
    private final Thread thread;
    private volatile boolean running = true;

    public PgListener(Database db, Consumer<String> onKey, String engineId) {
        this.db = db;
        this.onKey = onKey;
        this.thread = Thread.ofPlatform().daemon().name("wf-listen-" + engineId).unstarted(this::run);
    }

    public void start() {
        thread.start();
    }

    private void run() {
        while (running) {
            try (Connection conn = db.listenerConnection()) {
                try (Statement st = conn.createStatement()) {
                    st.execute("LISTEN " + Database.NOTIFY_CHANNEL);
                }
                PGConnection pg = conn.unwrap(PGConnection.class);
                while (running) {
                    PGNotification[] notifications = pg.getNotifications(WAIT_MS);
                    if (notifications == null) {
                        continue;
                    }
                    for (PGNotification n : notifications) {
                        for (String key : n.getParameter().split("\n")) {
                            if (!key.isEmpty()) {
                                onKey.accept(key);
                            }
                        }
                    }
                }
            } catch (SQLException | RuntimeException e) {
                if (!running) {
                    return;
                }
                LOG.warn("notification listener lost its connection; reconnecting", e);
                try {
                    Thread.sleep(RECONNECT_MS);
                } catch (InterruptedException ie) {
                    return;
                }
            }
        }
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
