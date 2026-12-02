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

package io.ballerina.lib.workflow.engine.core;

import io.ballerina.lib.workflow.engine.store.Database;
import io.ballerina.lib.workflow.engine.store.Tx;

import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

// Namespace registry. Ids derive from names so engines that register the same namespace concurrently agree.
public final class Namespaces {
    public record Namespace(String id, String name, long retentionMs) {
    }

    private final Database db;
    private final ConcurrentHashMap<String, Namespace> byName = new ConcurrentHashMap<>();

    Namespaces(Database db) {
        this.db = db;
    }

    public Namespace register(String name, long retentionMs) {
        return register(name, retentionMs, null);
    }

    // With an owner (the integration), refuses a namespace another integration already holds, before changing it.
    // Versions of one integration share the owner, so a rolling update still shares the namespace.
    public Namespace register(String name, long retentionMs, String owner) {
        String id = UUID.nameUUIDFromBytes(("namespace:" + name).getBytes(StandardCharsets.UTF_8)).toString();
        db.inTx(tx -> {
            if (owner != null && !owner.isEmpty()) {
                claim(tx, id, name, owner);
            }
            // The latest configured retention wins, so changing it applies to runs that already closed too.
            String sql = "INSERT INTO wf_namespaces (id, name, retention_ms, created_ms) VALUES (?, ?, ?, ?)"
                    + " ON CONFLICT (id) DO UPDATE SET retention_ms = excluded.retention_ms";
            try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
                ps.setString(1, id);
                ps.setString(2, name);
                ps.setLong(3, retentionMs);
                ps.setLong(4, System.currentTimeMillis());
                ps.executeUpdate();
            }
            return null;
        });
        byName.remove(name);
        return resolve(name);
    }

    private static void claim(Tx tx, String id, String name, String owner) throws SQLException {
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "INSERT INTO wf_namespace_owners (namespace_id, owner, claimed_ms) VALUES (?, ?, ?)"
                        + " ON CONFLICT (namespace_id) DO NOTHING")) {
            ps.setString(1, id);
            ps.setString(2, owner);
            ps.setLong(3, System.currentTimeMillis());
            ps.executeUpdate();
        }
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "SELECT owner FROM wf_namespace_owners WHERE namespace_id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                String holder = rs.next() ? rs.getString(1) : owner;
                if (!holder.equals(owner)) {
                    throw new NamespaceOwnedException("workflow namespace '" + name + "' in this database belongs to "
                            + "integration '" + holder + "', not '" + owner + "'; give each integration its own "
                            + "namespace or database (if '" + holder + "' was renamed to '" + owner + "', delete its "
                            + "row from wf_namespace_owners)");
                }
            }
        }
    }

    // A second integration tried to use a namespace that belongs to another one.
    public static final class NamespaceOwnedException extends IllegalStateException {
        NamespaceOwnedException(String message) {
            super(message);
        }
    }

    public Namespace resolve(String name) {
        Namespace cached = byName.get(name);
        if (cached != null) {
            return cached;
        }
        Namespace loaded = db.read(tx -> {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT id, name, retention_ms FROM wf_namespaces WHERE name = ?")) {
                ps.setString(1, name);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? new Namespace(rs.getString(1), rs.getString(2), rs.getLong(3)) : null;
                }
            }
        });
        if (loaded == null) {
            throw Errors.namespaceNotFound(name);
        }
        byName.put(name, loaded);
        return loaded;
    }
}
