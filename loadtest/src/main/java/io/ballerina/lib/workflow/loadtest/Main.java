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

import io.ballerina.lib.workflow.engine.store.Database;

import java.nio.file.Path;
import java.util.List;

// loadtest run <plan.yaml>                     drive the plan, then verify the database against the ledger
// loadtest verify <plan.yaml> [--ledger file]  verify only (for example against a restored dump or a copied file)
public final class Main {
    private Main() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length >= 2 && (args[0].equals("waiting") || args[0].equals("payloads"))) {
            capacity(args);
            return;
        }
        if (args.length < 2 || !(args[0].equals("run") || args[0].equals("verify"))) {
            System.err.println("usage: loadtest run <plan.yaml> | verify <plan.yaml> [--ledger <file>]");
            System.exit(2);
        }
        Path planFile = Path.of(args[1]).toAbsolutePath();
        Plan plan = Plan.load(planFile);
        // Relative paths in the plan (database file, ledger) resolve against the working directory.
        Driver driver = new Driver(plan, Path.of("").toAbsolutePath());
        Path ledgerPath = driver.ledgerPath();
        if (args[0].equals("run")) {
            Driver.Result result = driver.run();
            System.out.print(Driver.summary(result));
        }
        for (int i = 2; i + 1 < args.length; i++) {
            if (args[i].equals("--ledger")) {
                ledgerPath = Path.of(args[i + 1]);
            }
        }
        Verifier.Report report = verify(plan, driver, Ledger.read(ledgerPath));
        System.out.print(report.render(50));
        System.out.println("ledger: " + ledgerPath);
        System.exit(report.ok() ? 0 : 1);
    }

    // waiting <plan.yaml> [--count n] [--probes n] [--decisions n]
    // payloads <plan.yaml> [--sizes 1,5,25,50,100] [--paths input,activity,signal,result]
    private static void capacity(String[] args) throws Exception {
        Plan plan = Plan.load(Path.of(args[1]).toAbsolutePath());
        Capacity capacity = new Capacity(plan, new Driver(plan, Path.of("").toAbsolutePath()));
        java.util.Map<String, String> opts = new java.util.HashMap<>();
        for (int i = 2; i + 1 < args.length; i += 2) {
            opts.put(args[i], args[i + 1]);
        }
        if (args[0].equals("waiting")) {
            capacity.waiting(Integer.parseInt(opts.getOrDefault("--count", "100000")),
                    Integer.parseInt(opts.getOrDefault("--probes", "500")),
                    Integer.parseInt(opts.getOrDefault("--decisions", "500")));
        } else {
            capacity.payloads(java.util.Arrays.stream(opts.getOrDefault("--sizes", "1,5,25,50,100").split(","))
                            .mapToInt(Integer::parseInt).toArray(),
                    opts.getOrDefault("--paths", "input,activity,signal,result").split(","));
        }
        System.exit(0);
    }

    static Verifier.Report verify(Plan plan, Driver driver, List<Ledger.Instance> ledger) {
        Plan.Database d = plan.database;
        try (Database db = switch (d.type) {
            case "postgres" -> Database.postgres(d.url, d.user, d.password, 4);
            case "mysql" -> Database.mysql(d.url, d.user, d.password, 4);
            case "oracle" -> Database.oracle(d.url, d.user, d.password, 4);
            case "mssql" -> Database.mssql(d.url, d.user, d.password, 4);
            default -> Database.sqlite(driver.sqlitePath().toString());
        }) {
            return new Verifier(db).verify(ledger);
        }
    }
}
