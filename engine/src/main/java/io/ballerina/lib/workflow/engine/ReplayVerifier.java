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

import io.temporal.api.history.v1.History;

// Supplied by the integration: replays a run's history on this pod's workflow code. The engine moves a run pinned to an
// older version onto the current one only when this succeeds (safe upgrade). The workflow module implements it with
// the Temporal SDK's WorkflowReplayer and its registered workflow types.
@FunctionalInterface
public interface ReplayVerifier {
    // Returns null when the history replays on this version's code, otherwise why it does not.
    String verify(String deployment, String buildId, String workflowId, String workflowType, History history);
}
