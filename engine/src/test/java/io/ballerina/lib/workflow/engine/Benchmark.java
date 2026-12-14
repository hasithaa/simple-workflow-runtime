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

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityOptions;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.worker.WorkerOptions;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

// Measures workflow throughput: N workflows of K activities each, spread over E engines (each with its own worker),
// started from engine 1. Usage: ./gradlew benchmark -Pargs="sqlite|postgres N K E".
public final class Benchmark {
    // Pollers per engine for each task kind; SWR_BENCH_POLLERS overrides.
    private static final int POLLERS = Integer.parseInt(System.getenv().getOrDefault("SWR_BENCH_POLLERS", "4"));

    private Benchmark() {
    }

    @ActivityInterface
    public interface Step {
        String step(int i);
    }

    public static final class StepImpl implements Step {
        @Override
        public String step(int i) {
            return "s" + i;
        }
    }

    @WorkflowInterface
    public interface Bench {
        @WorkflowMethod
        int run(int activities);
    }

    public static final class BenchImpl implements Bench {
        @Override
        public int run(int activities) {
            Step step = Workflow.newActivityStub(Step.class, ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(Duration.ofSeconds(30)).build());
            for (int i = 0; i < activities; i++) {
                step.step(i);
            }
            return activities;
        }
    }

    private static long stateTransitions(String db, Path dir, String queue) throws java.sql.SQLException {
        String sql = "SELECT SUM(db_version) FROM wf_executions WHERE task_queue = ?";
        try (java.sql.Connection c = db.equals("postgres")
                ? java.sql.DriverManager.getConnection(
                        System.getenv().getOrDefault("SWR_PG_URL", "jdbc:postgresql://localhost:25432/swr"),
                        System.getenv().getOrDefault("SWR_PG_USER", "swr"),
                        System.getenv().getOrDefault("SWR_PG_PASSWORD", "swr-test"))
                : java.sql.DriverManager.getConnection("jdbc:sqlite:" + dir.resolve("bench.db"));
             java.sql.PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, queue);
            try (java.sql.ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        }
    }

    public static void main(String[] args) throws Exception {
        String db = args.length > 0 ? args[0] : "sqlite";
        int workflows = args.length > 1 ? Integer.parseInt(args[1]) : 200;
        int activities = args.length > 2 ? Integer.parseInt(args[2]) : 3;
        int engines = args.length > 3 ? Integer.parseInt(args[3]) : 1;
        if (db.equals("sqlite") && engines > 1) {
            throw new IllegalArgumentException("SQLite runs one engine");
        }
        Path dir = Files.createTempDirectory("wf-bench");
        List<Engine> started = new ArrayList<>();
        List<SdkHarness> pods = new ArrayList<>();
        String queue = "bench-" + UUID.randomUUID();
        try {
            for (int e = 0; e < engines; e++) {
                Engine.Builder builder = Engine.builder().engineId("bench-" + e);
                if (db.equals("postgres")) {
                    builder.postgres(System.getenv().getOrDefault("SWR_PG_URL",
                                    "jdbc:postgresql://localhost:25432/swr"),
                            System.getenv().getOrDefault("SWR_PG_USER", "swr"),
                            System.getenv().getOrDefault("SWR_PG_PASSWORD", "swr-test"));
                } else {
                    builder.sqlite(dir.resolve("bench.db").toString());
                }
                Engine engine = builder.build().start();
                started.add(engine);
                SdkHarness pod = new SdkHarness(engine);
                pod.worker(queue, WorkerOptions.newBuilder()
                        .setMaxConcurrentWorkflowTaskPollers(POLLERS)
                        .setMaxConcurrentActivityTaskPollers(POLLERS)
                        .build(), w -> {
                            w.registerWorkflowImplementationTypes(BenchImpl.class);
                            w.registerActivitiesImplementations(new StepImpl());
                        });
                pods.add(pod);
            }
            WorkflowClient client = pods.get(0).client;
            long begin = System.nanoTime();
            // Starts come from 16 concurrent callers, as API requests to an integration would.
            List<CompletableFuture<Integer>> results = java.util.Collections.synchronizedList(new ArrayList<>());
            java.util.concurrent.ExecutorService starters = java.util.concurrent.Executors.newFixedThreadPool(16);
            List<java.util.concurrent.Future<?>> starts = new ArrayList<>();
            for (int i = 0; i < workflows; i++) {
                starts.add(starters.submit(() -> {
                    Bench stub = client.newWorkflowStub(Bench.class, WorkflowOptions.newBuilder()
                            .setTaskQueue(queue).setWorkflowId("bench-" + UUID.randomUUID()).build());
                    WorkflowClient.start(stub::run, activities);
                    results.add(WorkflowStub.fromTyped(stub).getResultAsync(Integer.class));
                }));
            }
            for (java.util.concurrent.Future<?> f : starts) {
                f.get();
            }
            starters.shutdown();
            long startedAt = System.nanoTime();
            for (CompletableFuture<Integer> r : new ArrayList<>(results)) {
                r.get(10, TimeUnit.MINUTES);
            }
            double seconds = (System.nanoTime() - begin) / 1e9;
            double startSeconds = (startedAt - begin) / 1e9;
            long workflowTasks = (long) workflows * (activities + 1);
            System.out.printf("db=%s engines=%d pollers=%d workflows=%d activities/workflow=%d%n", db, engines,
                    POLLERS, workflows, activities);
            System.out.printf("starts: %.0f/s (%.2fs)%n", workflows / startSeconds, startSeconds);
            System.out.printf("completed in %.2fs: %.1f workflows/s, %.0f activities/s, ~%.0f workflow tasks/s%n",
                    seconds, workflows / seconds, workflows * activities / seconds, workflowTasks / seconds);
            // db_version starts at 1 and rises on every execution update, as Temporal counts state transitions.
            long transitions = stateTransitions(db, dir, queue);
            System.out.printf("state transitions: %d (%.1f per workflow), %.0f/s%n", transitions,
                    (double) transitions / workflows, transitions / seconds);
        } finally {
            pods.forEach(SdkHarness::close);
            started.forEach(Engine::close);
            try (var files = Files.walk(dir)) {
                files.sorted((a, b) -> b.compareTo(a)).forEach(p -> p.toFile().delete());
            }
            System.out.println("args: " + Arrays.toString(args));
        }
    }
}
