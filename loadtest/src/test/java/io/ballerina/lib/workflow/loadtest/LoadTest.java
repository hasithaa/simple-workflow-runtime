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

package io.ballerina.lib.workflow.loadtest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.ballerina.lib.workflow.engine.store.Database;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class LoadTest {
    // Shared by the plan run once for the class and the tests that read its database.
    @TempDir
    static Path dir;

    private Plan plan;
    private Driver driver;
    private List<Ledger.Instance> ledger;

    static Plan smallPlan() {
        Plan p = new Plan();
        p.seed = 3;
        p.duration = "6s";
        p.arrival.pattern = "poisson";
        p.arrival.rate = 8;
        p.mix = Map.of("single", 2, "humanTask", 1, "events", 2);
        p.faults.reorder = 0.4;
        p.faults.duplicate = 0.3;
        p.faults.late = 0.2;
        p.faults.partial = 0.2;
        p.faults.wrongCorrelation = 0.2;
        p.faults.transientFailure = 0.3;
        p.faults.permanentFailure = 0.1;
        p.templates.humanTask.deadline = "4s";
        p.templates.humanTask.reminderEvery = "1s";
        p.templates.events.window = "1s";
        p.templates.events.deadline = "4s";
        p.drainTimeout = "60s";
        return p;
    }

    @BeforeAll
    void runPlan() throws Exception {
        plan = smallPlan();
        plan.database.path = "smoke.db";
        plan.ledger = "ledger.jsonl";
        driver = new Driver(plan, dir);
        ledger = driver.run().instances();
    }

    private Verifier.Report verify(Path sqlite, List<Ledger.Instance> instances) {
        try (Database db = Database.sqlite(sqlite.toString())) {
            return new Verifier(db).verify(instances);
        }
    }

    @Test
    void everyRunVerifiesFromTheDatabase() throws Exception {
        Verifier.Report report = verify(driver.sqlitePath(), Ledger.read(driver.ledgerPath()));
        assertTrue(report.ok(), report.render(20));
        assertEquals(ledger.size(), report.instances);
        // The plan exercised every template and every fault pattern.
        assertEquals(3, ledger.stream().map(i -> i.template).distinct().count());
        for (String fault : List.of("reorder", "duplicate", "late", "partial", "wrongCorrelation",
                "transientFailure", "permanentFailure")) {
            assertTrue(ledger.stream().anyMatch(i -> i.faults.contains(fault)), "no instance had " + fault);
        }
    }

    // A copy of the SQLite file (or a restored pg_dump) verifies the same as the live database.
    @Test
    void verifiesACopyOfTheDatabase() throws Exception {
        Path copy = dir.resolve("copy.db");
        Files.copy(driver.sqlitePath(), copy);
        assertTrue(verify(copy, ledger).ok());
    }

    @Test
    void catchesDamagedDatabaseAndWrongExpectations() throws Exception {
        Path copy = dir.resolve("damaged.db");
        Files.copy(driver.sqlitePath(), copy);
        String lostHistory = completed(Templates.EVENTS, 0);
        String wrongStatus = completed(Templates.SINGLE, 0);
        String wrongCurrent = completed(Templates.SINGLE, 1);
        String lostWork = completed(Templates.EVENTS, 1);
        try (Database db = Database.sqlite(copy.toString())) {
            db.inTx(tx -> {
                exec(tx, "DELETE FROM wf_history WHERE run_id = (SELECT run_id FROM wf_executions WHERE workflow_id"
                        + " = ?) AND first_event_id > 1 AND first_event_id = (SELECT MIN(first_event_id) FROM"
                        + " wf_history h WHERE h.run_id = wf_history.run_id AND h.first_event_id > 1)", lostHistory);
                exec(tx, "UPDATE wf_executions SET status = 1 WHERE workflow_id = ?", wrongStatus);
                exec(tx, "UPDATE wf_current_executions SET run_id = 'not-a-run' WHERE workflow_id = ?", wrongCurrent);
                // A run marked running with a waiting workflow task but no task row: lost work.
                byte[] state;
                try (PreparedStatement ps = tx.connection().prepareStatement(
                        "SELECT state FROM wf_executions WHERE workflow_id = ?")) {
                    ps.setString(1, lostWork);
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                        state = rs.getBytes(1);
                    }
                }
                ObjectMapper json = new ObjectMapper();
                byte[] damaged;
                try {
                    ObjectNode s = (ObjectNode) json.readTree(state);
                    s.put("status", 1);
                    s.putObject("workflowTask").put("scheduledEventId", 999).put("startedEventId", 0);
                    damaged = json.writeValueAsBytes(s);
                } catch (java.io.IOException e) {
                    throw new java.sql.SQLException(e);
                }
                try (PreparedStatement ps = tx.connection().prepareStatement(
                        "UPDATE wf_executions SET status = 1, close_ms = NULL, state = ? WHERE workflow_id = ?")) {
                    ps.setBytes(1, damaged);
                    ps.setString(2, lostWork);
                    ps.executeUpdate();
                }
                return null;
            });
        }
        List<Ledger.Instance> wrongLedger = Ledger.read(driver.ledgerPath());
        Ledger.Instance changed = wrongLedger.stream().filter(i -> i.template.equals(Templates.HUMAN_TASK))
                .findFirst().orElseThrow();
        changed.expected.resultPrefix = "APPROVED by nobody";
        changed.expected.result = null;

        Verifier.Report report = verify(copy, wrongLedger);
        String rendered = report.render(100);
        assertTrue(has(report, lostHistory, "history."), rendered);
        assertTrue(has(report, wrongStatus, "history.status"), rendered);
        assertTrue(has(report, wrongCurrent, "table.current"), rendered);
        assertTrue(has(report, lostWork, "table.lostWork"), rendered);
        assertTrue(has(report, changed.workflowId, "outcome.expected"), rendered);
    }

    private String completed(String template, int nth) {
        return ledger.stream().filter(i -> i.template.equals(template) && "COMPLETED".equals(i.observed.status))
                .skip(nth).findFirst().orElseThrow().workflowId;
    }

    private static boolean has(Verifier.Report report, String workflowId, String checkPrefix) {
        return report.issues.stream().anyMatch(i -> i.workflowId().equals(workflowId)
                && i.check().startsWith(checkPrefix));
    }

    private static void exec(io.ballerina.lib.workflow.engine.store.Tx tx, String sql, String arg)
            throws java.sql.SQLException {
        try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
            ps.setString(1, arg);
            assertEquals(1, ps.executeUpdate(), sql);
        }
    }

    // Two engines on Postgres with one crashing twice; runs when SWR_PG_URL is set.
    @Test
    void survivesEngineCrashesOnPostgres() throws Exception {
        String url = System.getenv().getOrDefault("SWR_PG_URL", "");
        Assumptions.assumeTrue(!url.isEmpty(), "set SWR_PG_URL to run the Postgres plan");
        Plan p = smallPlan();
        p.seed = 5;
        p.duration = "12s";
        p.database.type = "postgres";
        p.database.url = url;
        p.database.user = System.getenv("SWR_PG_USER");
        p.database.password = System.getenv("SWR_PG_PASSWORD");
        p.engines = 2;
        Plan.Chaos crash = new Plan.Chaos();
        crash.at = "3s";
        crash.downFor = "2s";
        Plan.Chaos again = new Plan.Chaos();
        again.at = "8s";
        again.downFor = "1s";
        p.chaos = List.of(crash, again);
        p.ledger = "pg-ledger.jsonl";
        Driver pg = new Driver(p, dir);
        List<Ledger.Instance> instances = pg.run().instances();
        try (Database db = Database.postgres(url, p.database.user, p.database.password, 4)) {
            Verifier.Report report = new Verifier(db).verify(instances);
            assertTrue(report.ok(), report.render(20));
        }
    }
}
