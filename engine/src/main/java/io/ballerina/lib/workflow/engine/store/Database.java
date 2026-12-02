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

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.sqlite.SQLiteConfig;
import org.sqlite.SQLiteDataSource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantLock;

// Connection pool and transaction runner shared by the engine.
public final class Database implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(Database.class);
    private static final int MAX_TX_ATTEMPTS = 8;
    public static final String NOTIFY_CHANNEL = "wf_engine";
    // pg_notify payloads are limited to 8000 bytes.
    private static final int MAX_NOTIFY_PAYLOAD = 7000;

    private final HikariDataSource dataSource;
    private final Dialect dialect;
    // SQLite has one writer per file; queue writers in the JVM instead of spinning on SQLITE_BUSY.
    private final ReentrantLock writeLock;
    private volatile java.util.function.Consumer<String> publishListener = key -> { };

    private Database(HikariDataSource dataSource, Dialect dialect) {
        this.dataSource = dataSource;
        this.dialect = dialect;
        this.writeLock = dialect == Dialect.SQLITE ? new ReentrantLock(true) : null;
    }

    public static Database postgres(String jdbcUrl, String user, String password, int poolSize) {
        return server(Dialect.POSTGRES, jdbcUrl, user, password, poolSize);
    }

    public static Database mysql(String jdbcUrl, String user, String password, int poolSize) {
        return server(Dialect.MYSQL, jdbcUrl, user, password, poolSize);
    }

    public static Database oracle(String jdbcUrl, String user, String password, int poolSize) {
        return server(Dialect.ORACLE, jdbcUrl, user, password, poolSize);
    }

    public static Database mssql(String jdbcUrl, String user, String password, int poolSize) {
        return server(Dialect.MSSQL, jdbcUrl, user, password, poolSize);
    }

    // A database server several engines share. Read committed everywhere: MySQL's default repeatable read would
    // serve stale snapshots within a transaction and take gap locks that deadlock task claims. On SQL Server, read
    // committed snapshot should be on, so plain reads do not wait for writers.
    private static Database server(Dialect dialect, String jdbcUrl, String user, String password, int poolSize) {
        requireDriver(dialect);
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(user);
        config.setPassword(password);
        config.setMaximumPoolSize(poolSize);
        config.setAutoCommit(true);
        config.setPoolName("wf-engine-" + dialect.name().toLowerCase(java.util.Locale.ROOT));
        config.setTransactionIsolation("TRANSACTION_READ_COMMITTED");
        return new Database(new HikariDataSource(config), dialect);
    }

    // The engine carries no driver for the server databases: the integration brings the one it uses.
    private static void requireDriver(Dialect dialect) {
        String[] driver = switch (dialect) {
            case POSTGRES -> new String[]{"org.postgresql.Driver", "Postgres", "ballerinax/postgresql.driver",
                    "org.postgresql:postgresql"};
            case MYSQL -> new String[]{"com.mysql.cj.jdbc.Driver", "MySQL", "ballerinax/mysql.driver",
                    "com.mysql:mysql-connector-j"};
            case ORACLE -> new String[]{"oracle.jdbc.OracleDriver", "Oracle", "ballerinax/oracledb.driver",
                    "com.oracle.database.jdbc:ojdbc11"};
            case MSSQL -> new String[]{"com.microsoft.sqlserver.jdbc.SQLServerDriver", "SQL Server",
                    "ballerinax/mssql.driver", "com.microsoft.sqlserver:mssql-jdbc"};
            default -> null;
        };
        if (driver == null) {
            return;
        }
        try {
            Class.forName(driver[0], false, Database.class.getClassLoader());
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("the " + driver[1] + " JDBC driver is missing; in a Ballerina integration"
                    + " add `import " + driver[2] + " as _;`, in Java add " + driver[3]);
        }
    }

    public static Database sqlite(String path) {
        SQLiteConfig sqliteConfig = new SQLiteConfig();
        sqliteConfig.setJournalMode(SQLiteConfig.JournalMode.WAL);
        sqliteConfig.setSynchronous(SQLiteConfig.SynchronousMode.NORMAL);
        sqliteConfig.setBusyTimeout(30_000);
        sqliteConfig.setTransactionMode(SQLiteConfig.TransactionMode.IMMEDIATE);
        sqliteConfig.enforceForeignKeys(false);
        // STARTS_WITH compiles to LIKE, which must be case-sensitive as on the other databases.
        sqliteConfig.enableCaseSensitiveLike(true);
        SQLiteDataSource sqlite = new SQLiteDataSource(sqliteConfig);
        sqlite.setUrl("jdbc:sqlite:" + path);
        HikariConfig config = new HikariConfig();
        config.setDataSource(sqlite);
        config.setMaximumPoolSize(4);
        config.setAutoCommit(true);
        config.setPoolName("wf-engine-sqlite");
        return new Database(new HikariDataSource(config), Dialect.SQLITE);
    }

    public void setPublishListener(java.util.function.Consumer<String> listener) {
        this.publishListener = listener;
    }

    // A connection for the notification listener; it is held for the engine's lifetime.
    public Connection listenerConnection() throws SQLException {
        return dataSource.getConnection();
    }

    public Dialect dialect() {
        return dialect;
    }

    private static final java.util.regex.Pattern CREATE_STATEMENT = java.util.regex.Pattern.compile(
            "(?is)^CREATE\\s+(?:UNIQUE\\s+)?(?:TABLE|INDEX)\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?(\\w+)");
    // Any constant works; it only has to be the same for every engine version.
    private static final long SCHEMA_LOCK_KEY = 0x5752_4B46_4C4F_5701L;

    public void applySchema() {
        String script;
        try (InputStream in = Database.class.getResourceAsStream(dialect.schemaResource())) {
            if (in == null) {
                throw new IllegalStateException("missing schema resource " + dialect.schemaResource());
            }
            script = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("cannot read schema", e);
        }
        // Each object is created only when the catalog lacks it: CREATE ... IF NOT EXISTS locks the table even when
        // the object exists (Postgres and Oracle), which deadlocks or fails against engines already writing to it.
        if (dialect.transactionalDdl()) {
            inTx(tx -> {
                try (Statement st = tx.connection().createStatement()) {
                    if (dialect == Dialect.POSTGRES) {
                        // Engines starting together on an empty database create the schema one at a time.
                        st.execute("SELECT pg_advisory_xact_lock(" + SCHEMA_LOCK_KEY + ")");
                    }
                    for (String sql : splitStatements(script)) {
                        if (!objectExists(tx.connection(), createdObject(sql))) {
                            st.execute(sql);
                        }
                    }
                }
                return null;
            });
            return;
        }
        // The others commit each DDL statement on its own; one that another engine ran meanwhile is skipped.
        try (Connection conn = dataSource.getConnection(); Statement st = conn.createStatement()) {
            for (String sql : splitStatements(script)) {
                if (objectExists(conn, createdObject(sql))) {
                    continue;
                }
                try {
                    st.execute(sql);
                } catch (SQLException e) {
                    if (!dialect.isAlreadyExists(e)) {
                        throw new StoreException(e);
                    }
                }
            }
        } catch (SQLException e) {
            throw new StoreException(e);
        }
    }

    // The table or index a CREATE statement makes, or null for another statement.
    private static String createdObject(String sql) {
        java.util.regex.Matcher m = CREATE_STATEMENT.matcher(sql);
        return m.find() ? m.group(1) : null;
    }

    private boolean objectExists(Connection conn, String name) throws SQLException {
        if (name == null) {
            return false;
        }
        try (PreparedStatement ps = conn.prepareStatement(dialect.catalogQuery())) {
            for (int i = 1; i <= dialect.catalogBinds(); i++) {
                ps.setString(i, name);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        }
    }

    // Refuses a schema written for a newer engine; with manageSchema, records this engine's level on a new database.
    public void checkSchema(int engineLevel, boolean manage) {
        inTx(tx -> {
            if (manage) {
                tx.insertIgnore("INSERT INTO wf_schema_version (id, version, min_engine) VALUES (1, ?, ?)", ps -> {
                    ps.setInt(1, engineLevel);
                    ps.setInt(2, engineLevel);
                });
            }
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT version, min_engine FROM wf_schema_version WHERE id = 1");
                 ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw new IllegalStateException("the workflow schema is not installed; enable schema management"
                            + " or install it");
                }
                int version = rs.getInt(1);
                int minEngine = rs.getInt(2);
                if (minEngine > engineLevel) {
                    throw new IllegalStateException("the workflow schema (level " + version + ") needs engine level "
                            + minEngine + " or later; this engine is level " + engineLevel);
                }
            }
            return null;
        });
    }

    // Runs fn in one transaction, retrying on CAS conflicts and retryable database errors.
    public <T> T inTx(TxFunction<T> fn) {
        for (int attempt = 1; ; attempt++) {
            Tx tx = null;
            boolean locked = false;
            try (Connection conn = dataSource.getConnection()) {
                if (writeLock != null) {
                    writeLock.lock();
                    locked = true;
                }
                conn.setAutoCommit(false);
                tx = new Tx(conn, dialect);
                T result;
                try {
                    result = fn.apply(tx);
                    if (dialect == Dialect.POSTGRES) {
                        notifyCluster(conn, tx.publishedKeys());
                    } else if (dialect.clustered()) {
                        PollingListener.publish(conn, dialect, tx.publishedKeys());
                    }
                    conn.commit();
                } catch (Throwable t) {
                    rollbackQuietly(conn);
                    throw t;
                } finally {
                    conn.setAutoCommit(true);
                }
                if (locked) {
                    writeLock.unlock();
                    locked = false;
                }
                for (Runnable action : tx.afterCommitActions()) {
                    runQuietly(action);
                }
                java.util.function.Consumer<String> listener = publishListener;
                for (String key : tx.publishedKeys()) {
                    runQuietly(() -> listener.accept(key));
                }
                return result;
            } catch (ConflictException e) {
                if (attempt >= MAX_TX_ATTEMPTS) {
                    throw e;
                }
            } catch (SQLException e) {
                if (!dialect.isRetryable(e) || attempt >= MAX_TX_ATTEMPTS) {
                    throw new StoreException(e);
                }
            } finally {
                if (locked) {
                    writeLock.unlock();
                }
            }
            backoff(attempt);
        }
    }

    // Runs fn on an auto-commit connection; for reads that need no transaction.
    public <T> T read(TxFunction<T> fn) {
        try (Connection conn = dataSource.getConnection()) {
            return fn.apply(new Tx(conn, dialect));
        } catch (SQLException e) {
            throw new StoreException(e);
        }
    }

    @Override
    public void close() {
        dataSource.close();
    }

    // Sent inside the transaction: Postgres delivers the notification only if it commits.
    private static void notifyCluster(Connection conn, java.util.Set<String> keys) throws SQLException {
        if (keys.isEmpty()) {
            return;
        }
        StringBuilder payload = new StringBuilder();
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_notify('" + NOTIFY_CHANNEL + "', ?)")) {
            for (String key : keys) {
                if (payload.length() > 0 && payload.length() + key.length() + 1 > MAX_NOTIFY_PAYLOAD) {
                    ps.setString(1, payload.toString());
                    ps.execute();
                    payload.setLength(0);
                }
                if (payload.length() > 0) {
                    payload.append('\n');
                }
                payload.append(key);
            }
            ps.setString(1, payload.toString());
            ps.execute();
        }
    }

    private static void backoff(int attempt) {
        try {
            Thread.sleep(ThreadLocalRandom.current().nextLong(1, 5L * attempt));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new StoreException(new SQLException("interrupted"));
        }
    }

    private static void rollbackQuietly(Connection conn) {
        try {
            conn.rollback();
        } catch (SQLException e) {
            LOG.warn("rollback failed", e);
        }
    }

    private static void runQuietly(Runnable action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            LOG.warn("after-commit action failed", e);
        }
    }

    private static String[] splitStatements(String script) {
        StringBuilder sb = new StringBuilder();
        for (String line : script.split("\n")) {
            if (!line.trim().startsWith("--")) {
                sb.append(line).append('\n');
            }
        }
        return java.util.Arrays.stream(sb.toString().split(";"))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toArray(String[]::new);
    }

    @FunctionalInterface
    public interface TxFunction<T> {
        T apply(Tx tx) throws SQLException;
    }
}
