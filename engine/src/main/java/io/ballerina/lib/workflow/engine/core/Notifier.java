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

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

// In-process wake-ups for long polls; other engines are reached by polling the database.
final class Notifier {
    static final String TIMERS_KEY = "timers";

    private final ConcurrentHashMap<String, Signal> signals = new ConcurrentHashMap<>();

    static String queueKey(String namespaceId, String taskQueue, int kind) {
        return "q|" + namespaceId + "|" + kind + "|" + taskQueue;
    }

    static boolean isQueueKey(String key) {
        return key.startsWith("q|");
    }

    static String runKey(String namespaceId, String runId) {
        return "r|" + namespaceId + "|" + runId;
    }

    long version(String key) {
        return slot(key).version;
    }

    // Wakes every waiter on the key; used for runs, where each waiter watches its own state.
    void signal(String key) {
        Signal s = signals.get(key);
        if (s == null) {
            return;
        }
        s.lock.lock();
        try {
            s.version++;
            s.changed.signalAll();
        } finally {
            s.lock.unlock();
        }
    }

    // Wakes one waiter on a task queue. A poller that claims a task passes the wake-up on, so a burst of tasks
    // still fans out while a single task does not send every idle poller to the database. A woken poller that may
    // not take the task (another version's) passes it on too, at most once around the waiters.
    void signalOne(String key) {
        Signal s = signals.get(key);
        if (s == null) {
            return;
        }
        s.lock.lock();
        try {
            s.pending = true;
            s.hops = Math.max(1, s.waiters);
            s.changed.signal();
        } finally {
            s.lock.unlock();
        }
    }

    // Waits until the key is signalled after seenVersion, or the timeout passes.
    void await(String key, long seenVersion, long timeoutMs) throws InterruptedException {
        if (timeoutMs <= 0) {
            return;
        }
        Signal s = slot(key);
        s.lock.lock();
        try {
            long remaining = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            while (s.version == seenVersion && remaining > 0) {
                remaining = s.changed.awaitNanos(remaining);
            }
        } finally {
            s.lock.unlock();
        }
    }

    // Passes a wake-up the caller could not use to the next waiter, within the hop budget of the last signal.
    void passOn(String key) {
        Signal s = signals.get(key);
        if (s == null) {
            return;
        }
        s.lock.lock();
        try {
            if (s.hops > 1) {
                s.hops--;
                s.pending = true;
                s.changed.signal();
            }
        } finally {
            s.lock.unlock();
        }
    }

    // Waits for signalOne or the timeout; returns whether it was woken by a signal.
    boolean awaitOne(String key, long timeoutMs) throws InterruptedException {
        if (timeoutMs <= 0) {
            return false;
        }
        Signal s = slot(key);
        s.lock.lock();
        try {
            long remaining = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            s.waiters++;
            try {
                while (!s.pending && remaining > 0) {
                    remaining = s.changed.awaitNanos(remaining);
                }
            } finally {
                s.waiters--;
            }
            boolean signalled = s.pending;
            s.pending = false;
            return signalled;
        } finally {
            s.lock.unlock();
        }
    }

    private Signal slot(String key) {
        return signals.computeIfAbsent(key, k -> new Signal());
    }

    private static final class Signal {
        final ReentrantLock lock = new ReentrantLock();
        final Condition changed = lock.newCondition();
        volatile long version;
        boolean pending;
        int waiters;
        int hops;
    }
}
