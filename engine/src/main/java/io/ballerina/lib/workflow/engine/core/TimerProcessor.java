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

import io.ballerina.lib.workflow.engine.store.Database;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// Fires due timers. Every engine runs one; Postgres row locks keep two engines off the same timer.
final class TimerProcessor implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(TimerProcessor.class);
    private static final int BATCH = 100;
    private static final long IDLE_POLL_MS = 1000;
    // A leased batch not processed within this time (the engine died) becomes due again for other engines. Kept
    // short: a crashed engine delays its leased timers by this much. Firing claims each row, so an engine that takes
    // over an expired lease cannot fire a timer twice.
    private static final long LEASE_MS = 3_000;

    private final Database db;
    private final ExecutionStore store;
    private final HistoryEngine history;
    private final Thread thread;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition wake = lock.newCondition();
    private long wakeAtMs = Long.MAX_VALUE;
    private volatile boolean running = true;

    TimerProcessor(Database db, ExecutionStore store, HistoryEngine history, String engineId) {
        this.db = db;
        this.store = store;
        this.history = history;
        this.thread = Thread.ofPlatform().daemon().name("wf-timers-" + engineId).unstarted(this::run);
        history.setTimerHint(this::timerAdded);
    }

    void start() {
        thread.start();
    }

    // A local transaction added a timer due in delayMs; wake early if it is due before the next scan.
    void timerAdded(long delayMs) {
        long dueAt = System.currentTimeMillis() + delayMs;
        lock.lock();
        try {
            if (dueAt < wakeAtMs) {
                wakeAtMs = dueAt;
                wake.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    private void run() {
        while (running) {
            try {
                List<ExecutionStore.TimerRow> due = db.inTx(tx -> store.leaseDueTimers(tx, BATCH, LEASE_MS));
                if (due.isEmpty()) {
                    long next = db.read(store::millisToNextTimer);
                    sleep(next < 0 ? IDLE_POLL_MS : Math.min(next, IDLE_POLL_MS));
                    continue;
                }
                List<Long> staleIds = new ArrayList<>();
                List<ExecutionStore.TimerRow> live = new ArrayList<>();
                Map<String, List<ExecutionStore.TimerRow>> byNamespace = new HashMap<>();
                due.forEach(r -> byNamespace.computeIfAbsent(r.namespaceId(), k -> new ArrayList<>()).add(r));
                for (Map.Entry<String, List<ExecutionStore.TimerRow>> e : byNamespace.entrySet()) {
                    Set<String> runs = new HashSet<>();
                    e.getValue().forEach(r -> runs.add(r.runId()));
                    Map<String, MutableState> states = db.read(tx -> store.loadStates(tx, e.getKey(), runs));
                    for (ExecutionStore.TimerRow r : e.getValue()) {
                        if (HistoryEngine.timerRelevant(r, states.get(r.runId()))) {
                            live.add(r);
                        } else {
                            staleIds.add(r.id());
                        }
                    }
                }
                db.inTx(tx -> {
                    store.deleteTimers(tx, staleIds);
                    return null;
                });
                for (ExecutionStore.TimerRow r : live) {
                    if (!running) {
                        return;
                    }
                    fire(r.id());
                }
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                if (running) {
                    LOG.warn("timer scan failed", e);
                    try {
                        sleep(IDLE_POLL_MS);
                    } catch (InterruptedException ie) {
                        return;
                    }
                }
            }
        }
    }

    private void fire(long id) {
        try {
            db.inTx(tx -> {
                ExecutionStore.TimerRow row = store.claimTimer(tx, id);
                if (row != null) {
                    history.fireTimer(tx, row);
                }
                return null;
            });
        } catch (RuntimeException e) {
            LOG.warn("timer {} failed; it is retried on the next scan", id, e);
        }
    }

    private void sleep(long ms) throws InterruptedException {
        lock.lock();
        try {
            long target = System.currentTimeMillis() + ms;
            wakeAtMs = target;
            while (running) {
                long remaining = Math.min(wakeAtMs, target) - System.currentTimeMillis();
                if (remaining <= 0) {
                    break;
                }
                wake.await(remaining, TimeUnit.MILLISECONDS);
            }
            wakeAtMs = Long.MAX_VALUE;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() {
        running = false;
        thread.interrupt();
        try {
            thread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
