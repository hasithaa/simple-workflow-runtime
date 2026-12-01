/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com).
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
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
    private final ConcurrentHashMap<String, Signal> signals = new ConcurrentHashMap<>();

    static String queueKey(String namespaceId, String taskQueue, int kind) {
        return "q|" + namespaceId + "|" + kind + "|" + taskQueue;
    }

    static String runKey(String namespaceId, String runId) {
        return "r|" + namespaceId + "|" + runId;
    }

    long version(String key) {
        return slot(key).version;
    }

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

    private Signal slot(String key) {
        return signals.computeIfAbsent(key, k -> new Signal());
    }

    private static final class Signal {
        final ReentrantLock lock = new ReentrantLock();
        final Condition changed = lock.newCondition();
        volatile long version;
    }
}
