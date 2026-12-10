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

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityOptions;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.common.RetryOptions;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// Capacity checks on a plan's database and engines:
//   waiting  - how many workflows can wait at once: start N, then measure size, timer lateness, decision latency
//              and a pod restart while they wait
//   payloads - how large a payload each path (input, activity result, signal, result) carries, and what it costs
final class Capacity {
    private static final String ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    private static final long MB = 1024L * 1024L;

    private final Plan plan;
    private final Driver driver;
    private final java.util.Set<Integer> decided = new java.util.HashSet<>();

    Capacity(Plan plan, Driver driver) {
        this.plan = plan;
        this.driver = driver;
    }

    // ---------------------------------------------------------------- workflows

    @WorkflowInterface
    public interface Waiter {
        @WorkflowMethod(name = "CapacityWaiter")
        String await(long timeoutMs);

        @SignalMethod
        void decide(String decision);
    }

    public static final class WaiterImpl implements Waiter {
        private String decision;

        @Override
        public String await(long timeoutMs) {
            Workflow.await(Duration.ofMillis(timeoutMs), () -> decision != null);
            return decision != null ? decision : "timeout";
        }

        @Override
        public void decide(String d) {
            decision = d;
        }
    }

    @ActivityInterface(namePrefix = "Capacity")
    public interface Blobs {
        String make(int bytes, long seed);
    }

    public static final class BlobsImpl implements Blobs {
        @Override
        public String make(int bytes, long seed) {
            return blob(bytes, seed);
        }
    }

    @WorkflowInterface
    public interface Carrier {
        @WorkflowMethod(name = "CapacityCarrier")
        String carry(String path, int bytes, String input);

        @SignalMethod
        void data(String value);
    }

    public static final class CarrierImpl implements Carrier {
        private String received;

        @Override
        public String carry(String path, int bytes, String input) {
            switch (path) {
                case "input" -> {
                    return "len=" + input.length();
                }
                case "activity" -> {
                    Blobs blobs = Workflow.newActivityStub(Blobs.class, ActivityOptions.newBuilder()
                            .setStartToCloseTimeout(Duration.ofMinutes(5))
                            .setRetryOptions(RetryOptions.newBuilder().setMaximumAttempts(1).build()).build());
                    return "len=" + blobs.make(bytes, 7).length();
                }
                case "signal" -> {
                    Workflow.await(() -> received != null);
                    return "len=" + received.length();
                }
                default -> {
                    return blob(bytes, 11);
                }
            }
        }

        @Override
        public void data(String value) {
            received = value;
        }
    }

    static Class<?>[] workflowTypes() {
        return new Class<?>[]{WaiterImpl.class, CarrierImpl.class};
    }

    // Random letters: stored bytes then match the payload size instead of shrinking under the database's compression.
    static String blob(int bytes, long seed) {
        SplittableRandom rnd = new SplittableRandom(seed);
        char[] chars = new char[bytes];
        for (int i = 0; i < bytes; i++) {
            chars[i] = ALPHABET.charAt(rnd.nextInt(64));
        }
        return new String(chars);
    }

    // ---------------------------------------------------------------- waiting

    void waiting(int count, int probes, int decisions) throws Exception {
        driver.resetDatabaseIfAsked();
        List<Driver.Pod> pods = new ArrayList<>();
        try {
            for (int i = 0; i < plan.engines; i++) {
                pods.add(driver.new Pod("cap-engine-" + i));
            }
            WorkflowClient client = pods.get(0).client;
            long base = dbBytes();
            say("start: %d engines, database %s, empty size %s", plan.engines, plan.database.type, mb(base));

            // 1. Start the waiting workflows: each waits up to a day for a decision.
            long t0 = System.currentTimeMillis();
            parallel(count, 64, i -> start(client, "wait-" + i, Duration.ofDays(1).toMillis()), i -> {
                if ((i + 1) % 10_000 == 0) {
                    say("  started %d (%.0f/s)", i + 1, (i + 1) * 1000.0 / (System.currentTimeMillis() - t0));
                }
            });
            long started = System.currentTimeMillis() - t0;
            long settled = waitForNoTasks(Duration.ofMinutes(30)) - t0;
            say("started %d in %.1f s (%.0f/s); every first step done after %.1f s", count, started / 1000.0,
                    count * 1000.0 / started, settled / 1000.0);

            // 2. What they cost while they wait.
            long size = dbBytes();
            say("waiting: %d open, %d timers; database %s (%s per workflow); heap %s for %d engines",
                    scalar("SELECT COUNT(*) FROM wf_executions WHERE status = 1"),
                    scalar("SELECT COUNT(*) FROM wf_timers"), mb(size), kb((size - base) / Math.max(1, count)),
                    mb(heap()), plan.engines);

            // 3. Timer lateness with them all waiting: probes due over the next minute.
            Random rnd = new Random(plan.seed);
            List<String> probeIds = new ArrayList<>();
            for (int i = 0; i < probes; i++) {
                probeIds.add("probe-" + i);
            }
            parallel(probes, 32, i -> start(client, probeIds.get(i), 30_000 + rnd.nextInt(30_000)), i -> { });
            say("probes: %d timers due 30-60 s from now", probes);
            Thread.sleep(65_000);
            waitForNoTasks(Duration.ofMinutes(5));
            List<Long> lateness = Collections.synchronizedList(new ArrayList<>());
            parallel(probes, 16, i -> lateness.add(timerLateness(client, probeIds.get(i))), i -> { });
            say("timer lateness over %d probes: %s", probes, stats(lateness));

            // 4. Decisions on random waiting workflows, a few at a time, as managers would send them.
            say("decisions: %s", decide(client, count, decisions, 8, 1));

            // 5. Restart one pod while they wait; decisions keep flowing through the others.
            if (pods.size() > 1) {
                Driver.Pod last = pods.remove(pods.size() - 1);
                last.close();
                long r0 = System.currentTimeMillis();
                pods.add(driver.new Pod("cap-engine-restarted"));
                say("restart: an engine closed and a new one started in %d ms", System.currentTimeMillis() - r0);
                say("decisions after restart: %s", decide(client, count, decisions, 8, 2));
            }
            say("end: database %s; heap %s", mb(dbBytes()), mb(heap()));
        } finally {
            for (Driver.Pod pod : pods) {
                pod.close();
            }
        }
    }

    private static void start(WorkflowClient client, String id, long timeoutMs) {
        Waiter stub = client.newWorkflowStub(Waiter.class, WorkflowOptions.newBuilder()
                .setTaskQueue(Driver.TASK_QUEUE).setWorkflowId(id).build());
        WorkflowClient.start(stub::await, timeoutMs);
    }

    // Sends decisions to distinct random waiters and times each one from the signal to its result.
    private String decide(WorkflowClient client, int count, int n, int concurrency, long seed) throws Exception {
        Random rnd = new Random(plan.seed * 31 + seed);
        List<String> ids = new ArrayList<>();
        while (ids.size() < Math.min(n, count - decided.size())) {
            int i = rnd.nextInt(count);
            // A decided workflow has finished, and a second decision would find it closed.
            if (decided.add(i)) {
                ids.add("wait-" + i);
            }
        }
        List<Long> took = Collections.synchronizedList(new ArrayList<>());
        List<Long> signalled = Collections.synchronizedList(new ArrayList<>());
        long t0 = System.currentTimeMillis();
        parallel(ids.size(), concurrency, i -> {
            long s = System.currentTimeMillis();
            client.newWorkflowStub(Waiter.class, ids.get(i)).decide("approved");
            signalled.add(System.currentTimeMillis() - s);
            String r = client.newUntypedWorkflowStub(ids.get(i)).getResult(2, TimeUnit.MINUTES, String.class);
            if (!"approved".equals(r)) {
                throw new IllegalStateException(ids.get(i) + " returned " + r);
            }
            took.add(System.currentTimeMillis() - s);
        }, i -> { });
        return String.format("%d in %.1f s, signal call %s; signal to result %s", ids.size(),
                (System.currentTimeMillis() - t0) / 1000.0, stats(signalled), stats(took));
    }

    // How long after its due time a probe's timer fired, from the history's own event times.
    private static long timerLateness(WorkflowClient client, String id) {
        HistoryEvent startedEvent = null;
        for (HistoryEvent e : client.fetchHistory(id).getEvents()) {
            if (e.getEventType() == EventType.EVENT_TYPE_TIMER_STARTED) {
                startedEvent = e;
            } else if (e.getEventType() == EventType.EVENT_TYPE_TIMER_FIRED && startedEvent != null) {
                long due = millis(startedEvent.getEventTime())
                        + millis(startedEvent.getTimerStartedEventAttributes().getStartToFireTimeout());
                return millis(e.getEventTime()) - due;
            }
        }
        throw new IllegalStateException(id + ": the timer did not fire");
    }

    // ---------------------------------------------------------------- payloads

    void payloads(int[] sizesMb, String[] paths) throws Exception {
        driver.resetDatabaseIfAsked();
        List<Driver.Pod> pods = new ArrayList<>();
        try {
            pods.add(driver.new Pod("cap-engine-0"));
            WorkflowClient client = pods.get(0).client;
            say("payloads on %s; heap limit %s", plan.database.type, mb(Runtime.getRuntime().maxMemory()));
            say("%-9s %7s  %-6s %9s %12s %12s %9s  %s", "path", "size", "result", "seconds", "stored", "db growth",
                    "heap", "error");
            for (String path : paths) {
                for (int sizeMb : sizesMb) {
                    if (!payload(client, path, sizeMb)) {
                        break;
                    }
                }
            }
            say("end: database %s", mb(dbBytes()));
        } finally {
            for (Driver.Pod pod : pods) {
                pod.close();
            }
        }
    }

    // One workflow carrying one payload of sizeMb on one path; false when it failed, so larger sizes are skipped.
    private boolean payload(WorkflowClient client, String path, int sizeMb) throws Exception {
        int bytes = (int) Math.min(Integer.MAX_VALUE - 16, sizeMb * MB);
        String id = "payload-" + path + "-" + sizeMb;
        String input = path.equals("input") ? blob(bytes, 3) : "";
        String data = path.equals("signal") ? blob(bytes, 5) : null;
        long before = dbBytes();
        long t0 = System.currentTimeMillis();
        String outcome = "ok";
        String error = "";
        String runId = null;
        WorkflowStub stub = client.newUntypedWorkflowStub("CapacityCarrier", WorkflowOptions.newBuilder()
                .setTaskQueue(Driver.TASK_QUEUE).setWorkflowId(id)
                .setWorkflowExecutionTimeout(Duration.ofMinutes(10)).build());
        try {
            WorkflowExecution run = stub.start(path, bytes, input);
            runId = run.getRunId();
            if (data != null) {
                stub.signal("data", data);
            }
            String result = stub.getResult(5, TimeUnit.MINUTES, String.class);
            int got = result.startsWith("len=") ? Integer.parseInt(result.substring(4)) : result.length();
            if (got != bytes) {
                outcome = "WRONG";
                error = "carried " + got + " of " + bytes + " bytes";
            }
        } catch (Exception e) {
            outcome = "FAIL";
            error = rootMessage(e);
            if (runId != null) {
                try {
                    stub.terminate("payload check failed");
                } catch (Exception ignored) {
                    // already closed
                }
            }
        }
        long took = System.currentTimeMillis() - t0;
        input = null;
        data = null;
        long stored = runId == null ? 0 : storedBytes(runId);
        say("%-9s %5d MB  %-6s %9.1f %12s %12s %9s  %s", path, sizeMb, outcome, took / 1000.0, mb(stored),
                mb(dbBytes() - before), mb(heap()), error);
        return outcome.equals("ok");
    }

    private static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        String m = t.getClass().getSimpleName() + ": " + t.getMessage();
        return m.length() > 160 ? m.substring(0, 160) + "..." : m;
    }

    // ---------------------------------------------------------------- database

    private Connection connect() throws Exception {
        Plan.Database d = plan.database;
        if (d.type.equals("sqlite")) {
            return DriverManager.getConnection("jdbc:sqlite:" + driver.sqlitePath());
        }
        return DriverManager.getConnection(d.url, d.user, d.password);
    }

    private long scalar(String sql, Object... args) throws Exception {
        try (Connection c = connect(); PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                ps.setObject(i + 1, args[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        }
    }

    // The database's size on disk, as the database itself reports it.
    long dbBytes() throws Exception {
        return switch (plan.database.type) {
            case "postgres" -> scalar("SELECT pg_database_size(current_database())");
            case "mysql" -> scalar("SELECT COALESCE(SUM(data_length + index_length), 0) FROM information_schema.tables"
                    + " WHERE table_schema = DATABASE()");
            case "mssql" -> scalar("SELECT SUM(reserved_page_count) * 8192 FROM sys.dm_db_partition_stats");
            case "oracle" -> scalar("SELECT COALESCE(SUM(bytes), 0) FROM user_segments");
            default -> {
                long total = 0;
                for (String suffix : new String[]{"", "-wal"}) {
                    File f = new File(driver.sqlitePath() + suffix);
                    total += f.exists() ? f.length() : 0;
                }
                yield total;
            }
        };
    }

    // The bytes one run keeps in its history and state, before the database's own compression.
    private long storedBytes(String runId) throws Exception {
        String len = switch (plan.database.type) {
            case "postgres" -> "octet_length";
            case "mssql" -> "datalength";
            case "oracle" -> "dbms_lob.getlength";
            default -> "length";
        };
        return scalar("SELECT COALESCE(SUM(" + len + "(data)), 0) FROM wf_history WHERE run_id = ?", runId)
                + scalar("SELECT COALESCE(SUM(" + len + "(state)), 0) FROM wf_executions WHERE run_id = ?", runId);
    }

    private long waitForNoTasks(Duration max) throws Exception {
        long deadline = System.currentTimeMillis() + max.toMillis();
        while (scalar("SELECT COUNT(*) FROM wf_tasks") > 0) {
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("tasks still queued after " + max);
            }
            Thread.sleep(500);
        }
        return System.currentTimeMillis();
    }

    // ---------------------------------------------------------------- helpers

    interface Step {
        void run(int i) throws Exception;
    }

    interface Progress {
        void done(int i);
    }

    // Runs n steps on virtual threads, at most `limit` at once; the first failure stops the run.
    private static void parallel(int n, int limit, Step step, Progress progress) throws Exception {
        Semaphore permits = new Semaphore(limit);
        AtomicLong done = new AtomicLong();
        List<Future<?>> futures = new ArrayList<>(n);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < n; i++) {
                permits.acquire();
                int index = i;
                futures.add(pool.submit(() -> {
                    try {
                        step.run(index);
                        progress.done((int) done.getAndIncrement());
                        return null;
                    } finally {
                        permits.release();
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        }
    }

    private static long heap() {
        System.gc();
        Runtime r = Runtime.getRuntime();
        return r.totalMemory() - r.freeMemory();
    }

    private static String stats(List<Long> values) {
        if (values.isEmpty()) {
            return "none";
        }
        List<Long> v = new ArrayList<>(values);
        Collections.sort(v);
        return String.format("p50 %d ms, p95 %d ms, p99 %d ms, max %d ms", v.get(v.size() / 2),
                v.get((int) (v.size() * 0.95)), v.get(Math.min(v.size() - 1, (int) (v.size() * 0.99))),
                v.get(v.size() - 1));
    }

    private static long millis(com.google.protobuf.Timestamp t) {
        return t.getSeconds() * 1000 + t.getNanos() / 1_000_000;
    }

    private static long millis(com.google.protobuf.Duration d) {
        return d.getSeconds() * 1000 + d.getNanos() / 1_000_000;
    }

    private static String mb(long bytes) {
        return String.format("%.1f MB", bytes / (double) MB);
    }

    private static String kb(long bytes) {
        return String.format("%.1f KB", bytes / 1024.0);
    }

    private static void say(String format, Object... args) {
        System.out.println(String.format(format, args));
        System.out.flush();
    }
}
