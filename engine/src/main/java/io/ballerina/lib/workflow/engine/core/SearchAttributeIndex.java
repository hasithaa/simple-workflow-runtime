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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.InvalidProtocolBufferException;
import io.ballerina.lib.workflow.engine.store.Database;
import io.ballerina.lib.workflow.engine.store.Tx;
import io.temporal.api.common.v1.Payload;
import io.temporal.api.enums.v1.IndexedValueType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

// Custom search attributes: the registry of names and types, and the per-run index rows visibility queries read.
public final class SearchAttributeIndex {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String TYPE_METADATA = "type";

    private final Database db;
    private final ConcurrentHashMap<String, Map<String, IndexedValueType>> defs = new ConcurrentHashMap<>();

    SearchAttributeIndex(Database db) {
        this.db = db;
    }

    // Registers names; an existing name with the same type is accepted, a different type is rejected.
    public void register(String namespaceId, Map<String, IndexedValueType> attributes) {
        Map<String, IndexedValueType> existing = definitions(namespaceId);
        for (Map.Entry<String, IndexedValueType> e : attributes.entrySet()) {
            if (Visibility.isSystemAttribute(e.getKey())) {
                throw Errors.invalidArgument(e.getKey() + " is a system search attribute");
            }
            IndexedValueType current = existing.get(e.getKey());
            if (current != null && current != e.getValue()) {
                throw Errors.invalidArgument("search attribute " + e.getKey() + " is already registered as " + current);
            }
        }
        db.inTx(tx -> {
            String sql = "INSERT INTO wf_search_attribute_defs (namespace_id, name, type) VALUES (?, ?, ?)"
                    + " ON CONFLICT DO NOTHING";
            try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
                for (Map.Entry<String, IndexedValueType> e : attributes.entrySet()) {
                    ps.setString(1, namespaceId);
                    ps.setString(2, e.getKey());
                    ps.setInt(3, e.getValue().getNumber());
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            return null;
        });
        defs.remove(namespaceId);
    }

    public void remove(String namespaceId, List<String> names) {
        db.inTx(tx -> {
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "DELETE FROM wf_search_attribute_defs WHERE namespace_id = ? AND name = ?")) {
                for (String name : names) {
                    ps.setString(1, namespaceId);
                    ps.setString(2, name);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            return null;
        });
        defs.remove(namespaceId);
    }

    // Cached per engine; a name registered through another engine is found by reloading on a miss.
    public Map<String, IndexedValueType> definitions(String namespaceId) {
        return defs.computeIfAbsent(namespaceId, this::load);
    }

    IndexedValueType type(String namespaceId, String name) {
        IndexedValueType type = definitions(namespaceId).get(name);
        if (type == null) {
            defs.remove(namespaceId);
            type = definitions(namespaceId).get(name);
        }
        return type;
    }

    private Map<String, IndexedValueType> load(String namespaceId) {
        return db.read(tx -> {
            Map<String, IndexedValueType> out = new LinkedHashMap<>();
            try (PreparedStatement ps = tx.connection().prepareStatement(
                    "SELECT name, type FROM wf_search_attribute_defs WHERE namespace_id = ? ORDER BY name")) {
                ps.setString(1, namespaceId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        IndexedValueType type = IndexedValueType.forNumber(rs.getInt(2));
                        if (type != null) {
                            out.put(rs.getString(1), type);
                        }
                    }
                }
            }
            return out;
        });
    }

    // Rewrites the index rows of one run from its current attributes.
    static void reindex(Tx tx, MutableState ms) throws SQLException {
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "DELETE FROM wf_search_attributes WHERE namespace_id = ? AND run_id = ?")) {
            ps.setString(1, ms.namespaceId);
            ps.setString(2, ms.runId);
            ps.executeUpdate();
        }
        if (ms.searchAttributes.isEmpty()) {
            return;
        }
        try (PreparedStatement ps = tx.connection().prepareStatement(
                "INSERT INTO wf_search_attributes (namespace_id, run_id, name, kw, num) VALUES (?, ?, ?, ?, ?)")) {
            for (Map.Entry<String, byte[]> e : ms.searchAttributes.entrySet()) {
                for (Value v : decode(parse(e.getValue()))) {
                    ps.setString(1, ms.namespaceId);
                    ps.setString(2, ms.runId);
                    ps.setString(3, e.getKey());
                    if (v.keyword() != null) {
                        ps.setString(4, v.keyword());
                        ps.setNull(5, Types.DOUBLE);
                    } else {
                        ps.setNull(4, Types.VARCHAR);
                        ps.setDouble(5, v.number());
                    }
                    ps.addBatch();
                }
            }
            ps.executeBatch();
        }
    }

    // Applies an upsert: an empty or null payload removes the attribute, as the SDK uses it to unset.
    static void upsert(MutableState ms, Map<String, Payload> attributes) {
        attributes.forEach((name, payload) -> {
            if (isUnset(payload)) {
                ms.searchAttributes.remove(name);
            } else {
                ms.searchAttributes.put(name, payload.toByteArray());
            }
        });
    }

    private static boolean isUnset(Payload payload) {
        String data = payload.getData().toString(StandardCharsets.UTF_8).trim();
        return data.isEmpty() || data.equals("null") || data.equals("[]");
    }

    record Value(String keyword, double number) {
    }

    // Keyword, Text and KeywordList index as text; Int, Double, Bool and Datetime as numbers (Datetime in ms).
    static List<Value> decode(Payload payload) {
        List<Value> values = new ArrayList<>();
        JsonNode node;
        try {
            node = JSON.readTree(payload.getData().toByteArray());
        } catch (IOException e) {
            return values;
        }
        String type = payload.getMetadataOrDefault(TYPE_METADATA, com.google.protobuf.ByteString.EMPTY)
                .toString(StandardCharsets.UTF_8);
        if (node == null || node.isNull()) {
            return values;
        }
        if (node.isArray()) {
            node.forEach(item -> values.addAll(decodeScalar(item, type)));
        } else {
            values.addAll(decodeScalar(node, type));
        }
        return values;
    }

    private static List<Value> decodeScalar(JsonNode node, String type) {
        if (node.isNumber()) {
            return List.of(new Value(null, node.asDouble()));
        }
        if (node.isBoolean()) {
            return List.of(new Value(null, node.asBoolean() ? 1 : 0));
        }
        String text = node.asText();
        if ("Datetime".equalsIgnoreCase(type)) {
            Long ms = parseTime(text);
            return ms == null ? List.of() : List.of(new Value(null, ms));
        }
        return List.of(new Value(text, 0));
    }

    static Long parseTime(String text) {
        try {
            return OffsetDateTime.parse(text).toInstant().toEpochMilli();
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static Payload parse(byte[] bytes) {
        try {
            return Payload.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("corrupt search attribute", e);
        }
    }
}
