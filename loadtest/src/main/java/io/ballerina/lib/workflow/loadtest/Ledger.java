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

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

// The driver's record of what it did and what it expects, one JSON line per workflow instance. The verifier reads
// it against the database.
final class Ledger implements AutoCloseable {
    static final ObjectMapper JSON = new ObjectMapper()
            .setSerializationInclusion(JsonInclude.Include.NON_NULL)
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    static final class Action {
        // start, signal or update
        public String kind;
        // Milliseconds after the instance's start.
        public long atMs;
        public String target;
        public JsonNode payload;
        // ok, rejected or not_found; alternatives separated by |
        public String expect;
        public String outcome;
        public String detail;
        public long sentAtMs;
        public long latencyMs;

        static Action start(long atMs, Object input) {
            return of("start", atMs, null, input, "ok");
        }

        static Action signal(long atMs, String target, Object payload, String expect) {
            return of("signal", atMs, target, payload, expect);
        }

        static Action update(long atMs, String target, Object payload, String expect) {
            return of("update", atMs, target, payload, expect);
        }

        private static Action of(String kind, long atMs, String target, Object payload, String expect) {
            Action a = new Action();
            a.kind = kind;
            a.atMs = atMs;
            a.target = target;
            a.payload = JSON.valueToTree(payload);
            a.expect = expect;
            return a;
        }

        boolean outcomeAsExpected() {
            return outcome != null && List.of(expect.split("\\|")).contains(outcome);
        }
    }

    static final class Expected {
        // COMPLETED or FAILED
        public String status;
        public String result;
        public String resultPrefix;
        public String failureType;
    }

    static final class Observed {
        public String status;
        public String result;
        public String error;
    }

    static final class Instance {
        public String workflowId;
        public String template;
        public List<String> faults = new ArrayList<>();
        // The run overlapped an engine crash, so its timing (deadlines, late actions) may legitimately shift.
        public boolean disturbed;
        public long scheduledAtMs;
        public long startedAtMs;
        public long closedAtMs;
        public List<Action> actions = new ArrayList<>();
        public Expected expected = new Expected();
        public Observed observed = new Observed();
    }

    private final BufferedWriter out;

    Ledger(Path file) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        this.out = Files.newBufferedWriter(file, StandardCharsets.UTF_8);
    }

    synchronized void write(Instance instance) {
        try {
            out.write(JSON.writeValueAsString(instance));
            out.newLine();
            out.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static List<Instance> read(Path file) throws IOException {
        List<Instance> out = new ArrayList<>();
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            if (!line.isBlank()) {
                out.add(JSON.readValue(line, Instance.class));
            }
        }
        return out;
    }

    @Override
    public synchronized void close() throws IOException {
        out.close();
    }
}
