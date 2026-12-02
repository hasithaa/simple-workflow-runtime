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

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

// One database transaction plus the work to run only once it commits.
public final class Tx {
    private final Connection connection;
    private final Dialect dialect;
    private final List<Runnable> afterCommit = new ArrayList<>();
    private final Set<String> published = new LinkedHashSet<>();

    Tx(Connection connection, Dialect dialect) {
        this.connection = connection;
        this.dialect = dialect;
    }

    public Connection connection() {
        return connection;
    }

    public Dialect dialect() {
        return dialect;
    }

    // Runs a plain INSERT that is skipped when the row exists; returns the rows inserted (0 or 1).
    public int insertIgnore(String insertSql, Binder binder) throws SQLException {
        String sql = dialect.hasInsertIgnore() ? insertSql + " ON CONFLICT DO NOTHING" : insertSql;
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            binder.bind(ps);
            return ps.executeUpdate();
        } catch (SQLException e) {
            if (!dialect.hasInsertIgnore() && dialect.isUniqueViolation(e)) {
                return 0;
            }
            throw e;
        }
    }

    // Runs a plain INSERT and returns the generated id of its "id" column.
    public long insertReturningId(String insertSql, Binder binder) throws SQLException {
        if (dialect.hasReturning()) {
            try (PreparedStatement ps = connection.prepareStatement(insertSql + " RETURNING id")) {
                binder.bind(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getLong(1);
                }
            }
        }
        // Oracle returns a ROWID unless the column is named; SQL Server's driver takes only the flag.
        try (PreparedStatement ps = dialect == Dialect.ORACLE
                ? connection.prepareStatement(insertSql, new String[]{"id"})
                : connection.prepareStatement(insertSql, java.sql.Statement.RETURN_GENERATED_KEYS)) {
            binder.bind(ps);
            ps.executeUpdate();
            try (ResultSet rs = ps.getGeneratedKeys()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    // A locking select's row limit: the dialect's limit where the database allows it with a lock, else nothing
    // (then limitLocked caps the rows fetched and locked).
    public String lockedLimit() {
        return dialect.limitsLockedSelect() ? dialect.limit() : "";
    }

    // Binds what lockedLimit() wrote; returns the next parameter index.
    public int limitLocked(PreparedStatement ps, int index, int limit) throws SQLException {
        if (dialect.limitsLockedSelect()) {
            ps.setInt(index, limit);
            return index + 1;
        }
        ps.setMaxRows(limit);
        ps.setFetchSize(limit);
        return index;
    }

    @FunctionalInterface
    public interface Binder {
        void bind(PreparedStatement ps) throws SQLException;
    }

    public void afterCommit(Runnable action) {
        afterCommit.add(action);
    }

    // A wake-up key for long polls, delivered to this engine after commit and, on Postgres, to the other engines.
    public void publish(String key) {
        published.add(key);
    }

    Set<String> publishedKeys() {
        return published;
    }

    List<Runnable> afterCommitActions() {
        return afterCommit;
    }
}
