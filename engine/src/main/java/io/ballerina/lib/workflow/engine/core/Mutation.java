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

import io.ballerina.lib.workflow.engine.store.Tx;
import io.temporal.api.history.v1.HistoryEvent;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

// Changes to one execution inside one transaction.
final class Mutation {
    final Tx tx;
    final MutableState ms;
    final List<HistoryEvent> events = new ArrayList<>();
    final Set<String> wakeKeys = new LinkedHashSet<>();
    final long nowMs = System.currentTimeMillis();
    boolean closed;
    boolean searchAttributesChanged;
    long earliestTimerMs = Long.MAX_VALUE;

    Mutation(Tx tx, MutableState ms) {
        this.tx = tx;
        this.ms = ms;
    }
}
