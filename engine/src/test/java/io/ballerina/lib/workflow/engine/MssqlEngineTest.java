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

// Runs when SWR_MSSQL_URL points at a SQL Server database.
class MssqlEngineTest extends ClusterScenarios {
    static final String URL = System.getenv().getOrDefault("SWR_MSSQL_URL", "");
    static final String USER = System.getenv("SWR_MSSQL_USER");
    static final String PASSWORD = System.getenv("SWR_MSSQL_PASSWORD");

    @BeforeAll
    static void requireSqlServer() {
        Assumptions.assumeTrue(!URL.isEmpty(), "set SWR_MSSQL_URL to run the SQL Server tests");
    }

    @Override
    protected Engine.Builder builder(String engineId) {
        return Engine.builder().mssql(URL, USER, PASSWORD).engineId(engineId);
    }

    @Override
    protected java.sql.Connection connect() throws java.sql.SQLException {
        return java.sql.DriverManager.getConnection(URL, USER, PASSWORD);
    }
}
