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

// Wires the core services of one engine instance.
public final class EngineCore implements AutoCloseable {
    private final Namespaces namespaces;
    private final HistoryEngine history;
    private final Matching matching;
    private final TimerProcessor timers;
    private final SearchAttributeIndex searchAttributes;
    private final Notifier notifier;
    private final Visibility visibility;

    private final Versioning versioning;
    private final RetentionSweeper retention;

    public EngineCore(Database db, String engineId, io.ballerina.lib.workflow.engine.ReplayVerifier verifier) {
        ExecutionStore store = new ExecutionStore();
        Notifier notifier = new Notifier();
        this.notifier = notifier;
        this.namespaces = new Namespaces(db);
        this.history = new HistoryEngine(db, store, notifier, namespaces);
        this.matching = new Matching(db, store, history, notifier);
        this.timers = new TimerProcessor(db, store, history, engineId);
        this.searchAttributes = new SearchAttributeIndex(db);
        this.visibility = new Visibility(db, searchAttributes);
        this.versioning = new Versioning(db, store, history, engineId, verifier);
        this.retention = new RetentionSweeper(db, engineId);
        if (db.dialect().clustered()) {
            history.setStickyPolicy(versioning::stickyUsable);
        } else {
            // One engine per SQLite file: a sticky queue it has not seen polled belongs to a process that died, so
            // the next task goes to the normal queue at once instead of after the sticky timeout.
            Matching polls = matching;
            history.setStickyPolicy(ms -> versioning.stickyUsable(ms)
                    && polls.polledSinceStart(ms.namespaceId, ms.stickyQueue));
        }
    }

    public void start() {
        timers.start();
        versioning.start();
        retention.start();
    }

    // Deletes the closed runs past their namespace's retention now, instead of waiting for the next sweep.
    public int sweepRetention() {
        return retention.sweep();
    }

    public Versioning versioning() {
        return versioning;
    }

    // The claim filter for a poll from a worker with these deployment options.
    public java.util.function.Supplier<ExecutionStore.BuildFilter> buildFilter(String namespaceId,
            io.temporal.api.deployment.v1.WorkerDeploymentOptions options) {
        return () -> versioning.filterFor(namespaceId, options);
    }

    // A wake-up key published by a committed transaction, from this engine or, through Postgres, another one.
    public void onPublished(String key) {
        if (key.startsWith("deploy|")) {
            versioning.onDeploymentChanged(key);
        } else if (Notifier.TIMERS_KEY.equals(key)) {
            timers.timerAdded(0);
        } else if (Notifier.isQueueKey(key)) {
            notifier.signalOne(key);
        } else {
            notifier.signal(key);
        }
    }

    public Namespaces namespaces() {
        return namespaces;
    }

    public HistoryEngine history() {
        return history;
    }

    public SearchAttributeIndex searchAttributes() {
        return searchAttributes;
    }

    public Visibility visibility() {
        return visibility;
    }

    public Matching matching() {
        return matching;
    }

    @Override
    public void close() {
        retention.close();
        versioning.close();
        timers.close();
    }
}
