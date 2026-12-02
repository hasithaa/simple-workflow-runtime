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

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

// A load plan, read from YAML. Durations are written like 500ms, 6s or 2m. See plans/*.yaml.
public final class Plan {
    public long seed = 1;
    public Database database = new Database();
    public int engines = 1;
    public Workers workers = new Workers();
    // Arrivals happen within this window; the run then waits for every instance to finish.
    public String duration = "10s";
    public Arrival arrival = new Arrival();
    public Map<String, Integer> mix = new LinkedHashMap<>(Map.of("single", 1, "humanTask", 1, "events", 1));
    public Faults faults = new Faults();
    public Templates templates = new Templates();
    public List<Chaos> chaos = new ArrayList<>();
    public String ledger = "build/ledger.jsonl";
    public String drainTimeout = "120s";
    // For soak runs: print heap, threads and database rows at this interval ("0s" = off).
    public String reportEvery = "0s";

    public static final class Database {
        // sqlite, postgres, mysql, oracle or mssql
        public String type = "sqlite";
        public String path = "build/loadtest.db";
        public String url;
        public String user;
        public String password;
        // Start from an empty database (drops the engine tables first).
        public boolean reset = true;
    }

    public static final class Workers {
        public int workflowPollers = 8;
        public int activityPollers = 8;
    }

    public static final class Arrival {
        // constant, ramp, burst or poisson
        public String pattern = "constant";
        // Starts per second (constant, poisson), or the end rate of a ramp.
        public double rate = 10;
        public double fromRate = 1;
        // burst: this many starts at once, every burstEvery.
        public int burstSize = 20;
        public String burstEvery = "2s";
    }

    // Probability per instance that a fault pattern applies (where the template supports it).
    public static final class Faults {
        public double reorder;
        public double duplicate;
        public double late;
        public double partial;
        public double wrongCorrelation;
        public double transientFailure;
        public double permanentFailure;
    }

    public static final class Templates {
        public Single single = new Single();
        public HumanTask humanTask = new HumanTask();
        public Events events = new Events();
    }

    public static final class Single {
        public int minSteps = 1;
        public int maxSteps = 4;
    }

    public static final class HumanTask {
        public String deadline = "6s";
        public String reminderEvery = "2s";
    }

    public static final class Events {
        public int minEvents = 2;
        public int maxEvents = 5;
        // Events arrive at random times within the window; the workflow gives up at the deadline.
        public String window = "3s";
        public String deadline = "8s";
    }

    // Kills engine `engine` (never 0, which carries the driver's client) at `at`, restarting it after `downFor`.
    // An engine crash at `at`, back after `downFor`; or, with `command`, that command run at `at` (a database
    // restart, a network cut) with `downFor` as how long runs around it count as disturbed.
    public static final class Chaos {
        public String at = "5s";
        public int engine = 1;
        public String downFor = "3s";
        public String command;
    }

    public static Plan load(Path file) throws IOException {
        ObjectMapper yaml = new ObjectMapper(new YAMLFactory())
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true);
        Plan plan = yaml.readValue(file.toFile(), Plan.class);
        plan.validate();
        return plan;
    }

    void validate() {
        if (!java.util.List.of("sqlite", "postgres", "mysql", "oracle", "mssql").contains(database.type)) {
            throw new IllegalArgumentException("database.type must be sqlite, postgres, mysql, oracle or mssql");
        }
        if (database.type.equals("sqlite") && engines != 1) {
            throw new IllegalArgumentException("SQLite runs one engine; use postgres, mysql or oracle for several");
        }
        for (Chaos c : chaos) {
            if (c.engine < 1 || c.engine >= engines) {
                throw new IllegalArgumentException("chaos.engine must be between 1 and engines - 1");
            }
        }
        if (mix.values().stream().mapToInt(Integer::intValue).sum() <= 0) {
            throw new IllegalArgumentException("mix needs a positive weight");
        }
    }

    private static final Pattern DURATION = Pattern.compile("(\\d+(?:\\.\\d+)?)\\s*(ms|s|m|h)?");

    static long millis(String text) {
        Matcher m = DURATION.matcher(text.trim());
        if (!m.matches()) {
            throw new IllegalArgumentException("invalid duration '" + text + "'");
        }
        double value = Double.parseDouble(m.group(1));
        String unit = m.group(2) == null ? "ms" : m.group(2);
        return (long) switch (unit) {
            case "ms" -> value;
            case "s" -> value * 1000;
            case "m" -> value * 60_000;
            default -> value * 3_600_000;
        };
    }
}
