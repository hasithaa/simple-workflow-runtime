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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqliteEngineTest extends EngineScenarios {
    @TempDir
    Path dir;

    @Override
    protected Engine.Builder builder(String engineId) {
        return Engine.builder().sqlite(dir.resolve("workflow.db").toString()).engineId(engineId);
    }

    @Test
    void refusesSecondEngineOnSameFile() {
        Engine second = newEngine("engine-b");
        IllegalStateException e = assertThrows(IllegalStateException.class, second::start);
        assertTrue(e.getMessage().contains("engine-a"), e.getMessage());
    }

    // A process killed without closing leaves a fresh heartbeat; its OS file lock is gone, so a restart starts at once.
    @Test
    void restartsAtOnceAfterCrash() throws Exception {
        sdk.close();
        sdk = null;
        engine.close();
        engine = null;
        try (java.sql.Connection c = java.sql.DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("workflow.db"));
             java.sql.Statement s = c.createStatement()) {
            long now = System.currentTimeMillis();
            s.executeUpdate("INSERT INTO wf_engine_lock (id, owner, heartbeat_ms) VALUES (1, 'crashed-engine', "
                    + now + ") ON CONFLICT (id) DO UPDATE SET owner = excluded.owner, heartbeat_ms = " + now);
        }
        engine = newEngine("engine-c").start();
        assertTrue(engine.engineId().equals("engine-c"));
    }

    // After a restart the old worker's sticky queue is dead: a waiting workflow's next task must not wait for it.
    @Test
    void restartedEngineSkipsDeadStickyQueue() throws Exception {
        String id = newId();
        InteractionWorkflows.Sleeper stub = newStub(InteractionWorkflows.Sleeper.class, id);
        io.temporal.client.WorkflowClient.start(stub::sleep, 1_000L);
        long deadline = System.currentTimeMillis() + 20_000;
        while (history(id).stream().noneMatch(e -> e.getEventType()
                == io.temporal.api.enums.v1.EventType.EVENT_TYPE_TIMER_STARTED)) {
            assertTrue(System.currentTimeMillis() < deadline, "the workflow did not start its timer");
            Thread.sleep(50);
        }
        sdk.close();
        engine.close();
        engine = newEngine("engine-a").start();
        sdk = new SdkHarness(engine).worker(taskQueue, EngineScenarios::registerAll);
        long started = System.currentTimeMillis();
        String result = sdk.client.newUntypedWorkflowStub(id).getResult(30, java.util.concurrent.TimeUnit.SECONDS,
                String.class);
        long tookMs = System.currentTimeMillis() - started;
        assertTrue("slept".equals(result), result);
        assertTrue(tookMs < 4_000, "the restarted engine waited " + tookMs + " ms for a dead sticky queue");
    }
}
