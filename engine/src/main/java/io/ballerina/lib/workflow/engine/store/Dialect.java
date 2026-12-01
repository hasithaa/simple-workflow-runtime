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

package io.ballerina.lib.workflow.engine.store;

import java.sql.SQLException;

// SQL differences between the supported databases; every time comparison uses the database clock.
public enum Dialect {
    POSTGRES("(CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT))",
            " FOR UPDATE SKIP LOCKED", " FOR UPDATE", "postgres.sql", true),
    SQLITE("(CAST(unixepoch('subsec') * 1000 AS INTEGER))", "", "", "sqlite.sql", false);

    private final String nowMillis;
    private final String skipLocked;
    private final String forUpdate;
    private final String schemaResource;
    private final boolean clustered;

    Dialect(String nowMillis, String skipLocked, String forUpdate, String schemaResource, boolean clustered) {
        this.nowMillis = nowMillis;
        this.skipLocked = skipLocked;
        this.forUpdate = forUpdate;
        this.schemaResource = schemaResource;
        this.clustered = clustered;
    }

    public String nowMillis() {
        return nowMillis;
    }

    public String skipLocked() {
        return skipLocked;
    }

    public String forUpdate() {
        return forUpdate;
    }

    public String schemaResource() {
        return "/io/ballerina/lib/workflow/engine/schema/" + schemaResource;
    }

    // Whether several engines may share one database.
    public boolean clustered() {
        return clustered;
    }

    public boolean isUniqueViolation(SQLException e) {
        return switch (this) {
            case POSTGRES -> "23505".equals(e.getSQLState());
            case SQLITE -> e.getErrorCode() == 19 || String.valueOf(e.getMessage()).contains("UNIQUE constraint");
        };
    }

    // Errors after which the whole transaction can be retried.
    public boolean isRetryable(SQLException e) {
        return switch (this) {
            case POSTGRES -> "40001".equals(e.getSQLState()) || "40P01".equals(e.getSQLState());
            case SQLITE -> e.getErrorCode() == 5 || e.getErrorCode() == 6;
        };
    }
}
