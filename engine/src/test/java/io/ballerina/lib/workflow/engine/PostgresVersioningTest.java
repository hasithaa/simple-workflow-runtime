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

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;

// Runs when SWR_PG_URL points at a Postgres database.
class PostgresVersioningTest extends VersioningScenarios {
    @BeforeAll
    static void requirePostgres() {
        Assumptions.assumeTrue(!PostgresEngineTest.URL.isEmpty(), "set SWR_PG_URL to run the Postgres tests");
    }

    @Override
    protected Engine.Builder engineBuilder() {
        return Engine.builder().postgres(PostgresEngineTest.URL, System.getenv("SWR_PG_USER"),
                System.getenv("SWR_PG_PASSWORD"));
    }
}
