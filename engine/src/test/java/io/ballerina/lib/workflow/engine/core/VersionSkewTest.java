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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.ballerina.lib.workflow.engine.Engine;
import io.ballerina.lib.workflow.engine.store.Database;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

// Two engine versions share one database during a rolling deployment; the older one must not damage newer data.
class VersionSkewTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir
    Path dir;

    @Test
    void keepsStateFieldsWrittenByNewerEngine() throws Exception {
        MutableState ms = new MutableState();
        ms.runId = "r1";
        MutableState.ActivityInfo ai = new MutableState.ActivityInfo();
        ai.activityId = "a1";
        ms.activities.put(5L, ai);
        ObjectNode newer = (ObjectNode) JSON.readTree(ExecutionStore.toJson(ms));
        newer.put("futureTopLevel", "kept");
        ((ObjectNode) newer.get("activities").get("5")).putObject("futureNested").put("x", 1);

        MutableState readByOlder = ExecutionStore.fromJson(JSON.writeValueAsBytes(newer));
        readByOlder.nextEventId = 42;
        JsonNode rewritten = JSON.readTree(ExecutionStore.toJson(readByOlder));

        assertEquals("kept", rewritten.get("futureTopLevel").asText());
        assertEquals(1, rewritten.get("activities").get("5").get("futureNested").get("x").asInt());
        assertEquals(42, rewritten.get("nextEventId").asLong());
    }

    @Test
    void leavesUnknownTimerKindsForNewerEngine() throws Exception {
        String file = dir.resolve("wf.db").toString();
        try (Engine engine = Engine.builder().sqlite(file).build().start()) {
            insertDueTimer(file, ExecutionStore.MAX_KNOWN_TIMER_KIND + 5);
            Thread.sleep(2500);
        }
        assertEquals(1, countTimers(file));
    }

    @Test
    void refusesSchemaFromNewerEngine() throws Exception {
        String file = dir.resolve("wf.db").toString();
        Engine.builder().sqlite(file).build().start().close();
        try (Database db = Database.sqlite(file)) {
            db.inTx(tx -> {
                try (PreparedStatement ps = tx.connection().prepareStatement(
                        "UPDATE wf_schema_version SET version = ?, min_engine = ? WHERE id = 1")) {
                    ps.setInt(1, Engine.SCHEMA_LEVEL + 1);
                    ps.setInt(2, Engine.SCHEMA_LEVEL + 1);
                    ps.executeUpdate();
                }
                return null;
            });
        }
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> Engine.builder().sqlite(file).build().start());
        assertTrue(e.getMessage().contains("needs engine level"), e.getMessage());
    }

    private static void insertDueTimer(String file, int kind) {
        try (Database db = Database.sqlite(file)) {
            db.inTx(tx -> {
                try (PreparedStatement ps = tx.connection().prepareStatement(
                        "INSERT INTO wf_timers (namespace_id, workflow_id, run_id, kind, ref_id, ref_text, attempt,"
                                + " due_ms) VALUES ('ns', 'wf', 'run', ?, 0, NULL, 0, 0)")) {
                    ps.setInt(1, kind);
                    ps.executeUpdate();
                }
                return null;
            });
        }
    }

    private static int countTimers(String file) {
        try (Database db = Database.sqlite(file)) {
            return db.read(tx -> {
                try (PreparedStatement ps = tx.connection().prepareStatement("SELECT COUNT(*) FROM wf_timers");
                     ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getInt(1);
                }
            });
        }
    }
}
