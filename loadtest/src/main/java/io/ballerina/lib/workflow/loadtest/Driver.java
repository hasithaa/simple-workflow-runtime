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

import io.ballerina.lib.workflow.engine.Engine;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.client.WorkflowFailedException;
import io.temporal.client.WorkflowNotFoundException;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.client.WorkflowUpdateException;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import io.temporal.worker.WorkerOptions;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

// Runs a plan against embedded engines: schedules arrivals, plays each instance's script, injects crashes and writes
// the ledger. One engine carries the driver's client; workers run on every engine, as pods of one integration.
final class Driver {
    static final String TASK_QUEUE = "loadtest";

    private final Plan plan;
    private final Path baseDir;
    private final List<Pod> pods = new ArrayList<>();
    private final AtomicInteger restarts = new AtomicInteger();

    Driver(Plan plan, Path baseDir) {
        this.plan = plan;
        this.baseDir = baseDir;
    }

    // One engine plus its SDK client and worker, as an integration pod would be.
    final class Pod implements AutoCloseable {
        final Engine engine;
        final ManagedChannel channel;
        final WorkflowServiceStubs stubs;
        final WorkflowClient client;
        final WorkerFactory factory;

        Pod(String engineId) {
            Engine.Builder builder = Engine.builder().engineId(engineId);
            Plan.Database db = plan.database;
            switch (db.type) {
                case "postgres" -> builder.postgres(db.url, db.user, db.password);
                case "mysql" -> builder.mysql(db.url, db.user, db.password);
                case "oracle" -> builder.oracle(db.url, db.user, db.password);
                case "mssql" -> builder.mssql(db.url, db.user, db.password);
                default -> builder.sqlite(sqlitePath().toString());
            }
            builder.poolSize(Math.max(16, plan.workers.workflowPollers + plan.workers.activityPollers + 8));
            this.engine = builder.build().start();
            this.channel = engine.newChannel();
            this.stubs = WorkflowServiceStubs.newServiceStubs(WorkflowServiceStubsOptions.newBuilder()
                    .setChannel(channel).build());
            this.client = WorkflowClient.newInstance(stubs, WorkflowClientOptions.newBuilder()
                    .setNamespace("default").build());
            this.factory = WorkerFactory.newInstance(client);
            Worker worker = factory.newWorker(TASK_QUEUE, WorkerOptions.newBuilder()
                    .setMaxConcurrentWorkflowTaskPollers(plan.workers.workflowPollers)
                    .setMaxConcurrentActivityTaskPollers(plan.workers.activityPollers)
                    .build());
            worker.registerWorkflowImplementationTypes(Templates.workflowTypes());
            worker.registerWorkflowImplementationTypes(Capacity.workflowTypes());
            worker.registerActivitiesImplementations(new Templates.OpsImpl(), new Capacity.BlobsImpl());
            factory.start();
        }

        @Override
        public void close() {
            factory.shutdownNow();
            factory.awaitTermination(5, TimeUnit.SECONDS);
            stubs.shutdownNow();
            channel.shutdownNow();
            engine.close();
        }
    }

    Path sqlitePath() {
        return baseDir.resolve(plan.database.path);
    }

    Path ledgerPath() {
        return baseDir.resolve(plan.ledger);
    }

    record Result(List<Ledger.Instance> instances, long elapsedMs) {
    }

    Result run() throws Exception {
        if (plan.database.reset) {
            resetDatabase();
        }
        for (int i = 0; i < plan.engines; i++) {
            pods.add(new Pod("lt-engine-" + i));
        }
        List<Ledger.Instance> instances = schedule();
        List<Ledger.Instance> done = Collections.synchronizedList(new ArrayList<>());
        long begin = System.currentTimeMillis();
        try (Ledger ledger = new Ledger(ledgerPath());
             ExecutorService runners = Executors.newVirtualThreadPerTaskExecutor()) {
            Thread reporter = Plan.millis(plan.reportEvery) > 0
                    ? Thread.ofPlatform().daemon().name("lt-report").start(() -> report(begin, done))
                    : null;
            List<Future<?>> chaos = new ArrayList<>();
            for (Plan.Chaos c : plan.chaos) {
                chaos.add(runners.submit(() -> crash(c, begin)));
            }
            List<Future<?>> futures = new ArrayList<>();
            for (Ledger.Instance in : instances) {
                futures.add(runners.submit(() -> {
                    play(in, begin);
                    in.disturbed = overlapsCrash(in);
                    ledger.write(in);
                    done.add(in);
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
            for (Future<?> f : chaos) {
                f.get();
            }
            if (reporter != null) {
                reporter.interrupt();
            }
        } finally {
            for (Pod pod : pods) {
                pod.close();
            }
            pods.clear();
        }
        return new Result(done, System.currentTimeMillis() - begin);
    }

    // ---------------------------------------------------------------- arrivals

    private List<Ledger.Instance> schedule() {
        Random rnd = new Random(plan.seed);
        long window = Plan.millis(plan.duration);
        List<Long> starts = new ArrayList<>();
        Plan.Arrival a = plan.arrival;
        switch (a.pattern) {
            case "constant" -> {
                long gap = (long) (1000 / a.rate);
                for (long t = 0; t < window; t += Math.max(1, gap)) {
                    starts.add(t);
                }
            }
            case "poisson" -> {
                double t = 0;
                while (true) {
                    t += -Math.log(1 - rnd.nextDouble()) * 1000 / a.rate;
                    if (t >= window) {
                        break;
                    }
                    starts.add((long) t);
                }
            }
            case "ramp" -> {
                double t = 0;
                while (t < window) {
                    starts.add((long) t);
                    double rate = a.fromRate + (a.rate - a.fromRate) * (t / window);
                    t += 1000 / Math.max(0.01, rate);
                }
            }
            case "burst" -> {
                long every = Plan.millis(a.burstEvery);
                for (long t = 0; t < window; t += every) {
                    for (int i = 0; i < a.burstSize; i++) {
                        starts.add(t);
                    }
                }
            }
            default -> throw new IllegalArgumentException("unknown arrival pattern " + a.pattern);
        }
        List<String> names = new ArrayList<>(plan.mix.keySet());
        int total = plan.mix.values().stream().mapToInt(Integer::intValue).sum();
        List<Ledger.Instance> out = new ArrayList<>();
        for (int i = 0; i < starts.size(); i++) {
            int pick = rnd.nextInt(total);
            String template = names.get(0);
            for (String name : names) {
                pick -= plan.mix.get(name);
                if (pick < 0) {
                    template = name;
                    break;
                }
            }
            Ledger.Instance in = Model.generate(plan, template, i);
            in.scheduledAtMs = starts.get(i);
            out.add(in);
        }
        return out;
    }

    // ---------------------------------------------------------------- scripts

    private void play(Ledger.Instance in, long begin) {
        WorkflowClient client = pods.get(0).client;
        sleepUntil(begin + in.scheduledAtMs);
        long base = System.currentTimeMillis();
        in.startedAtMs = base - begin;
        WorkflowStub run = null;
        for (Ledger.Action a : in.actions) {
            sleepUntil(base + a.atMs);
            long sent = System.currentTimeMillis();
            a.sentAtMs = sent - begin;
            try {
                if (a.kind.equals("start")) {
                    run = start(client, in);
                } else if (a.kind.equals("signal")) {
                    client.newWorkflowStub(Templates.Events.class, a.target)
                            .event(Ledger.JSON.treeToValue(a.payload, Templates.ShipmentEvent.class));
                } else {
                    client.newWorkflowStub(Templates.HumanTask.class, a.target)
                            .decide(Ledger.JSON.treeToValue(a.payload, Templates.Decision.class));
                }
                a.outcome = "ok";
            } catch (Exception e) {
                a.outcome = classify(e);
                a.detail = String.valueOf(rootMessage(e));
            }
            a.latencyMs = System.currentTimeMillis() - sent;
        }
        if (run == null) {
            in.observed.status = "NOT_STARTED";
            return;
        }
        try {
            in.observed.result = run.getResult(Plan.millis(plan.drainTimeout), TimeUnit.MILLISECONDS, String.class);
            in.observed.status = "COMPLETED";
        } catch (WorkflowFailedException e) {
            in.observed.status = "FAILED";
            in.observed.error = failureType(e);
        } catch (TimeoutException e) {
            in.observed.status = "TIMEOUT";
        } catch (RuntimeException e) {
            in.observed.status = "ERROR";
            in.observed.error = rootMessage(e);
        }
        in.closedAtMs = System.currentTimeMillis() - begin;
    }

    private static WorkflowStub start(WorkflowClient client, Ledger.Instance in) throws IOException {
        WorkflowOptions options = WorkflowOptions.newBuilder()
                .setTaskQueue(TASK_QUEUE).setWorkflowId(in.workflowId).build();
        var payload = in.actions.get(0).payload;
        switch (in.template) {
            case Templates.SINGLE -> {
                Templates.Single stub = client.newWorkflowStub(Templates.Single.class, options);
                WorkflowClient.start(stub::run, Ledger.JSON.treeToValue(payload, Templates.OrderInput.class));
                return WorkflowStub.fromTyped(stub);
            }
            case Templates.HUMAN_TASK -> {
                Templates.HumanTask stub = client.newWorkflowStub(Templates.HumanTask.class, options);
                WorkflowClient.start(stub::run, Ledger.JSON.treeToValue(payload, Templates.ApprovalInput.class));
                return WorkflowStub.fromTyped(stub);
            }
            default -> {
                Templates.Events stub = client.newWorkflowStub(Templates.Events.class, options);
                WorkflowClient.start(stub::run, Ledger.JSON.treeToValue(payload, Templates.ShipmentInput.class));
                return WorkflowStub.fromTyped(stub);
            }
        }
    }

    // ok, rejected (the workflow's validator refused an update) or not_found (no such running workflow).
    static String classify(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof WorkflowNotFoundException) {
                return "not_found";
            }
            if (t instanceof StatusRuntimeException s && s.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return "not_found";
            }
            if (t instanceof WorkflowUpdateException u && u.getCause() instanceof ApplicationFailure) {
                return "rejected";
            }
        }
        return "error";
    }

    static String failureType(WorkflowFailedException e) {
        for (Throwable t = e.getCause(); t != null; t = t.getCause()) {
            if (t instanceof ApplicationFailure a) {
                return a.getType();
            }
            if (!(t instanceof ActivityFailure)) {
                break;
            }
        }
        return e.getCause() == null ? "unknown" : e.getCause().getClass().getSimpleName();
    }

    private static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t.getClass().getSimpleName() + ": " + t.getMessage();
    }

    // ---------------------------------------------------------------- chaos

    // After a crash, work the dead engine held comes back through timeouts: a running workflow task after its 10 s
    // timeout, leased timers after their lease. Runs alive in that period may see shifted timing.
    private static final long CRASH_RECOVERY_MS = 15_000;

    // One line per interval: what a leak or unbounded growth would show over hours.
    private void report(long begin, List<Ledger.Instance> done) {
        long every = Plan.millis(plan.reportEvery);
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(every);
            } catch (InterruptedException e) {
                return;
            }
            System.gc();
            Runtime rt = Runtime.getRuntime();
            long heapMb = (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024);
            String rows;
            try (Connection conn = plan.database.type.equals("sqlite")
                    ? DriverManager.getConnection("jdbc:sqlite:" + sqlitePath())
                    : DriverManager.getConnection(plan.database.url, plan.database.user, plan.database.password);
                 Statement st = conn.createStatement()) {
                StringBuilder b = new StringBuilder();
                for (String t : new String[]{"wf_executions", "wf_history", "wf_tasks", "wf_timers"}) {
                    try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + t)) {
                        rs.next();
                        b.append(t.substring(3)).append('=').append(rs.getLong(1)).append(' ');
                    }
                }
                rows = b.toString().trim();
            } catch (SQLException e) {
                rows = "rows unavailable: " + e.getMessage();
            }
            System.out.printf("report t=%ds done=%d heap=%dMB threads=%d %s%n",
                    (System.currentTimeMillis() - begin) / 1000, done.size(), heapMb, Thread.activeCount(), rows);
        }
    }

    // Runs a chaos command (a database restart, say) and waits for it; the engines are left to cope.
    private static void outage(Plan.Chaos c) {
        try {
            Process p = new ProcessBuilder("sh", "-c", c.command).redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            System.out.println("chaos command finished (exit " + p.waitFor() + "): " + c.command + " " + out.trim());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean overlapsCrash(Ledger.Instance in) {
        long end = in.closedAtMs > 0 ? in.closedAtMs : Long.MAX_VALUE;
        for (Plan.Chaos c : plan.chaos) {
            long from = Plan.millis(c.at);
            long to = from + Plan.millis(c.downFor) + CRASH_RECOVERY_MS;
            if (in.startedAtMs <= to && end >= from) {
                return true;
            }
        }
        return false;
    }

    private void crash(Plan.Chaos c, long begin) {
        sleepUntil(begin + Plan.millis(c.at));
        if (c.command != null) {
            outage(c);
            return;
        }
        Pod victim;
        synchronized (pods) {
            victim = pods.get(c.engine);
        }
        // An abrupt stop: the worker and engine go away with tasks and timers in flight.
        victim.close();
        sleepUntil(System.currentTimeMillis() + Plan.millis(c.downFor));
        Pod replacement = new Pod("lt-engine-" + c.engine + "-r" + restarts.incrementAndGet());
        synchronized (pods) {
            pods.set(c.engine, replacement);
        }
    }

    private static void sleepUntil(long epochMs) {
        long wait = epochMs - System.currentTimeMillis();
        if (wait > 0) {
            try {
                Thread.sleep(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // ---------------------------------------------------------------- database

    void resetDatabaseIfAsked() throws IOException, SQLException {
        if (plan.database.reset) {
            resetDatabase();
        }
    }

    private void resetDatabase() throws IOException, SQLException {
        if (plan.database.type.equals("sqlite")) {
            for (String suffix : new String[]{"", "-wal", "-shm"}) {
                Files.deleteIfExists(Path.of(sqlitePath() + suffix));
            }
            Files.createDirectories(sqlitePath().toAbsolutePath().getParent());
            return;
        }
        try (Connection conn = DriverManager.getConnection(plan.database.url, plan.database.user,
                plan.database.password);
             Statement st = conn.createStatement()) {
            // Catalogs that ignore case return the same table for both patterns.
            java.util.Set<String> tables = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            // The escape for "_" differs per driver (Oracle's is "/").
            String esc = conn.getMetaData().getSearchStringEscape();
            for (String pattern : new String[]{"wf" + esc + "_%", "WF" + esc + "_%"}) {
                try (ResultSet rs = conn.getMetaData().getTables(conn.getCatalog(), conn.getSchema(), pattern,
                        new String[]{"TABLE"})) {
                    while (rs.next()) {
                        tables.add(rs.getString("TABLE_NAME"));
                    }
                }
            }
            for (String table : tables) {
                st.execute("DROP TABLE " + table);
            }
        }
    }

    // ---------------------------------------------------------------- summary

    static String summary(Result result) {
        Map<String, int[]> perTemplate = new ConcurrentHashMap<>();
        List<Long> latencies = new ArrayList<>();
        int unexpectedOutcomes = 0;
        int unexpectedResults = 0;
        int shifted = 0;
        for (Ledger.Instance in : result.instances()) {
            int[] counts = perTemplate.computeIfAbsent(in.template, k -> new int[2]);
            counts[0]++;
            boolean asModelled = Verifier.matches(in.expected, in.observed.status, in.observed.result,
                    in.observed.error) && in.actions.stream().allMatch(Ledger.Action::outcomeAsExpected);
            if (!asModelled && in.disturbed) {
                // A crash shifted this run's timing; the verifier checks it against its own history instead.
                shifted++;
                continue;
            }
            if (!Verifier.matches(in.expected, in.observed.status, in.observed.result, in.observed.error)) {
                counts[1]++;
                unexpectedResults++;
            }
            for (Ledger.Action a : in.actions) {
                if (!a.outcomeAsExpected()) {
                    unexpectedOutcomes++;
                }
            }
            if (in.closedAtMs > 0) {
                latencies.add(in.closedAtMs - in.startedAtMs);
            }
        }
        Collections.sort(latencies);
        StringBuilder out = new StringBuilder();
        out.append(String.format("driver: %d instances in %.1fs%n", result.instances().size(),
                result.elapsedMs() / 1000.0));
        perTemplate.forEach((t, c) -> out.append(String.format("  %-10s %5d runs, %d unexpected results%n", t,
                c[0], c[1])));
        out.append(String.format("  unexpected action outcomes: %d, unexpected results: %d%n", unexpectedOutcomes,
                unexpectedResults));
        if (shifted > 0) {
            out.append(String.format("  %d runs had their timing shifted by a crash%n", shifted));
        }
        if (!latencies.isEmpty()) {
            out.append(String.format("  run time p50=%dms p95=%dms p99=%dms max=%dms%n", pct(latencies, 50),
                    pct(latencies, 95), pct(latencies, 99), latencies.get(latencies.size() - 1)));
        }
        return out.toString();
    }

    private static long pct(List<Long> sorted, int p) {
        return sorted.get(Math.min(sorted.size() - 1, (int) Math.ceil(p / 100.0 * sorted.size()) - 1));
    }
}
