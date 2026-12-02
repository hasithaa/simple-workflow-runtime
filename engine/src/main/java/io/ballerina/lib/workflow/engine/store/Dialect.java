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

// Every SQL difference between the supported databases. Statements are written once in plain SQL; they ask the
// dialect only for the pieces that differ: row locks, row limits, the clock, and catalog lookups.
public enum Dialect {
    POSTGRES("(CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT))", "postgres.sql", true),
    SQLITE("(CAST(unixepoch('subsec') * 1000 AS INTEGER))", "sqlite.sql", false),
    // SYSDATE(3), unlike NOW(3), is the time of the call, not of the statement's start.
    MYSQL("(CAST(UNIX_TIMESTAMP(SYSDATE(3)) * 1000 AS SIGNED))", "mysql.sql", true),
    ORACLE("(EXTRACT(DAY FROM (SYS_EXTRACT_UTC(SYSTIMESTAMP) - TIMESTAMP '1970-01-01 00:00:00')) * 86400000"
            + " + EXTRACT(HOUR FROM (SYS_EXTRACT_UTC(SYSTIMESTAMP) - TIMESTAMP '1970-01-01 00:00:00')) * 3600000"
            + " + EXTRACT(MINUTE FROM (SYS_EXTRACT_UTC(SYSTIMESTAMP) - TIMESTAMP '1970-01-01 00:00:00')) * 60000"
            + " + ROUND(EXTRACT(SECOND FROM (SYS_EXTRACT_UTC(SYSTIMESTAMP) - TIMESTAMP '1970-01-01 00:00:00'))"
            + " * 1000))", "oracle.sql", true),
    MSSQL("DATEDIFF_BIG(MILLISECOND, CAST('1970-01-01' AS DATETIME2), SYSUTCDATETIME())", "mssql.sql", true);

    // How a select locks the rows it reads.
    public enum Lock {
        NONE, UPDATE, SKIP_LOCKED
    }

    private final String nowMillis;
    private final String schemaResource;
    private final boolean clustered;

    Dialect(String nowMillis, String schemaResource, boolean clustered) {
        this.nowMillis = nowMillis;
        this.schemaResource = schemaResource;
        this.clustered = clustered;
    }

    public String nowMillis() {
        return nowMillis;
    }

    public String schemaResource() {
        return "/io/ballerina/lib/workflow/engine/schema/" + schemaResource;
    }

    // Whether several engines may share one database.
    public boolean clustered() {
        return clustered;
    }

    // A table in a FROM clause; SQL Server takes its row locks here as table hints.
    public String from(String table, Lock lock) {
        if (this != MSSQL || lock == Lock.NONE) {
            return table;
        }
        return table + (lock == Lock.SKIP_LOCKED ? " WITH (UPDLOCK, ROWLOCK, READPAST)" : " WITH (UPDLOCK, ROWLOCK)");
    }

    // The end of a locking select, after any row limit.
    public String lockClause(Lock lock) {
        if (lock == Lock.NONE || this == SQLITE || this == MSSQL) {
            return "";
        }
        return lock == Lock.SKIP_LOCKED ? " FOR UPDATE SKIP LOCKED" : " FOR UPDATE";
    }

    // Postgres and SQLite skip a conflicting row in the statement; the others fail only that statement, which the
    // transaction survives, so the conflict is caught instead.
    public boolean hasInsertIgnore() {
        return this == POSTGRES || this == SQLITE;
    }

    public boolean hasReturning() {
        return this == POSTGRES || this == SQLITE;
    }

    // Whether the schema script can run in one transaction; MySQL and Oracle commit each DDL statement.
    public boolean transactionalDdl() {
        return this == POSTGRES || this == SQLITE;
    }

    // Oracle cannot combine a row limit with FOR UPDATE; there the statement's max rows limit a locking select.
    public boolean limitsLockedSelect() {
        return this != ORACLE;
    }

    // A row limit after ORDER BY, with one parameter.
    public String limit() {
        return switch (this) {
            case ORACLE -> " FETCH FIRST ? ROWS ONLY";
            case MSSQL -> " OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY";
            default -> " LIMIT ?";
        };
    }

    // A page after ORDER BY: offsetFirst() says whether the offset or the limit is bound first.
    public String limitOffset() {
        return offsetFirst() ? " OFFSET ? ROWS FETCH NEXT ? ROWS ONLY" : " LIMIT ? OFFSET ?";
    }

    public boolean offsetFirst() {
        return this == ORACLE || this == MSSQL;
    }

    // Counts tables and indexes with the name bound catalogBinds() times.
    public String catalogQuery() {
        return switch (this) {
            case POSTGRES -> "SELECT COUNT(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                    + " WHERE n.nspname = current_schema() AND c.relname = ?";
            case SQLITE -> "SELECT COUNT(*) FROM sqlite_master WHERE name = ?";
            case MYSQL -> "SELECT (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()"
                    + " AND table_name = ?) + (SELECT COUNT(*) FROM information_schema.statistics"
                    + " WHERE table_schema = DATABASE() AND index_name = ?)";
            case ORACLE -> "SELECT COUNT(*) FROM user_objects WHERE object_name = UPPER(?)";
            case MSSQL -> "SELECT (SELECT COUNT(*) FROM sys.objects WHERE name = ?)"
                    + " + (SELECT COUNT(*) FROM sys.indexes WHERE name = ?)";
        };
    }

    public int catalogBinds() {
        return this == MYSQL || this == MSSQL ? 2 : 1;
    }

    // DDL for an object that exists already: two engines creating the schema at once.
    public boolean isAlreadyExists(SQLException e) {
        return switch (this) {
            case MYSQL -> e.getErrorCode() == 1050 || e.getErrorCode() == 1061;
            case ORACLE -> e.getErrorCode() == 955 || e.getErrorCode() == 1408;
            case MSSQL -> e.getErrorCode() == 2714 || e.getErrorCode() == 1913;
            default -> false;
        };
    }

    public boolean isUniqueViolation(SQLException e) {
        return switch (this) {
            case POSTGRES -> "23505".equals(e.getSQLState());
            case SQLITE -> e.getErrorCode() == 19 || String.valueOf(e.getMessage()).contains("UNIQUE constraint");
            case MYSQL -> e.getErrorCode() == 1062;
            case ORACLE -> e.getErrorCode() == 1;
            case MSSQL -> e.getErrorCode() == 2627 || e.getErrorCode() == 2601;
        };
    }

    // Errors after which the whole transaction can be retried.
    public boolean isRetryable(SQLException e) {
        return switch (this) {
            case POSTGRES -> "40001".equals(e.getSQLState()) || "40P01".equals(e.getSQLState());
            case SQLITE -> e.getErrorCode() == 5 || e.getErrorCode() == 6;
            // Deadlock and lock wait timeout.
            case MYSQL -> e.getErrorCode() == 1213 || e.getErrorCode() == 1205;
            // Deadlock, serialization failure, and a busy resource with NOWAIT.
            case ORACLE -> e.getErrorCode() == 60 || e.getErrorCode() == 8177 || e.getErrorCode() == 54;
            // Deadlock, lock timeout and a snapshot update conflict.
            case MSSQL -> e.getErrorCode() == 1205 || e.getErrorCode() == 1222 || e.getErrorCode() == 3960;
        };
    }
}
