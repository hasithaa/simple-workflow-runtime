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

import io.ballerina.lib.workflow.engine.store.Database;

// Wires the core services of one engine instance.
public final class EngineCore implements AutoCloseable {
    private final Namespaces namespaces;
    private final HistoryEngine history;
    private final Matching matching;
    private final TimerProcessor timers;

    public EngineCore(Database db, String engineId) {
        ExecutionStore store = new ExecutionStore();
        Notifier notifier = new Notifier();
        this.namespaces = new Namespaces(db);
        this.history = new HistoryEngine(db, store, notifier, namespaces);
        this.matching = new Matching(db, store, history, notifier);
        this.timers = new TimerProcessor(db, store, history, engineId);
    }

    public void start() {
        timers.start();
    }

    public Namespaces namespaces() {
        return namespaces;
    }

    public HistoryEngine history() {
        return history;
    }

    public Matching matching() {
        return matching;
    }

    @Override
    public void close() {
        timers.close();
    }
}
