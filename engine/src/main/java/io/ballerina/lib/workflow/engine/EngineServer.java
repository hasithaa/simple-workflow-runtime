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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

// Runs the engine as a standalone server, for tools and for running Temporal-based test suites against it:
//   engine-server --port 7233 --sqlite workflow.db
//   engine-server --port 7233 --postgres jdbc:postgresql://localhost:5432/wf --user u --password p
//   (or --mysql jdbc:mysql://... / --oracle jdbc:oracle:thin:@...; the server distribution carries both drivers)
public final class EngineServer {
    private EngineServer() {
    }

    public static void main(String[] args) throws InterruptedException {
        Engine.Builder builder = Engine.builder();
        int port = 7233;
        String postgres = null;
        String mysql = null;
        String oracle = null;
        String mssql = null;
        String user = null;
        String password = null;
        String sqlite = "workflow.db";
        for (int i = 0; i + 1 < args.length; i += 2) {
            switch (args[i]) {
                case "--port" -> port = Integer.parseInt(args[i + 1]);
                case "--sqlite" -> sqlite = args[i + 1];
                case "--postgres" -> postgres = args[i + 1];
                case "--mysql" -> mysql = args[i + 1];
                case "--oracle" -> oracle = args[i + 1];
                case "--mssql" -> mssql = args[i + 1];
                case "--user" -> user = args[i + 1];
                case "--password" -> password = args[i + 1];
                case "--namespace" -> builder.namespace(args[i + 1]);
                case "--retention-days" -> builder.retention(TimeUnit.DAYS.toMillis(Long.parseLong(args[i + 1])));
                default -> throw new IllegalArgumentException("unknown option " + args[i]);
            }
        }
        if (postgres != null) {
            builder.postgres(postgres, user, password);
        } else if (mysql != null) {
            builder.mysql(mysql, user, password);
        } else if (oracle != null) {
            builder.oracle(oracle, user, password);
        } else if (mssql != null) {
            builder.mssql(mssql, user, password);
        } else {
            builder.sqlite(sqlite);
        }
        Engine engine = builder.listen(port).build().start();
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            engine.close();
            stopped.countDown();
        }));
        System.out.println("workflow engine serving on port " + port);
        stopped.await();
    }
}
