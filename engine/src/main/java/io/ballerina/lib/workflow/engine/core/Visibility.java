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

import com.google.protobuf.ByteString;
import com.google.protobuf.util.Timestamps;
import io.ballerina.lib.workflow.engine.store.Database;
import io.temporal.api.common.v1.Memo;
import io.temporal.api.common.v1.SearchAttributes;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.common.v1.WorkflowType;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.workflow.v1.WorkflowExecutionInfo;
import io.temporal.api.workflowservice.v1.ListClosedWorkflowExecutionsRequest;
import io.temporal.api.workflowservice.v1.ListOpenWorkflowExecutionsRequest;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

// Lists and counts executions straight from the executions table and the search attribute index.
public final class Visibility {
    private static final int DEFAULT_PAGE_SIZE = 1000;
    private static final int MAX_PAGE_SIZE = 1000;
    private static final byte TOKEN_KEYSET = 1;
    private static final byte TOKEN_OFFSET = 2;
    private static final Set<String> SYSTEM_ATTRIBUTES = Set.of("WorkflowId", "RunId", "WorkflowType", "TaskQueue",
            "ExecutionStatus", "StartTime", "ExecutionTime", "CloseTime");

    private final Database db;
    private final SearchAttributeIndex searchAttributes;

    Visibility(Database db, SearchAttributeIndex searchAttributes) {
        this.db = db;
        this.searchAttributes = searchAttributes;
    }

    static boolean isSystemAttribute(String name) {
        return SYSTEM_ATTRIBUTES.contains(name);
    }

    public record Page(List<WorkflowExecutionInfo> executions, ByteString nextPageToken) {
    }

    public Page list(String namespaceId, String query, int pageSize, ByteString pageToken) {
        return page(namespaceId, compile(namespaceId, query), pageSize, pageToken);
    }

    public long count(String namespaceId, String query) {
        VisibilityQuery.Compiled q = compile(namespaceId, query);
        return db.read(tx -> {
            String sql = "SELECT COUNT(*) FROM wf_executions e WHERE e.namespace_id = ? AND " + q.where();
            try (PreparedStatement ps = tx.connection().prepareStatement(sql)) {
                int i = bind(ps, 1, List.of(namespaceId));
                bind(ps, i, q.params());
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    return rs.getLong(1);
                }
            }
        });
    }

    public Page listOpen(String namespaceId, ListOpenWorkflowExecutionsRequest req) {
        List<Object> params = new ArrayList<>();
        StringBuilder where = new StringBuilder("e.status = ?");
        params.add(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE);
        if (req.hasStartTimeFilter()) {
            startTime(where, params, req.getStartTimeFilter());
        }
        if (req.hasExecutionFilter()) {
            execution(where, params, req.getExecutionFilter().getWorkflowId(), req.getExecutionFilter().getRunId());
        } else if (req.hasTypeFilter()) {
            where.append(" AND e.workflow_type = ?");
            params.add(req.getTypeFilter().getName());
        }
        return page(namespaceId, new VisibilityQuery.Compiled(where.toString(), params, null),
                req.getMaximumPageSize(), req.getNextPageToken());
    }

    public Page listClosed(String namespaceId, ListClosedWorkflowExecutionsRequest req) {
        List<Object> params = new ArrayList<>();
        StringBuilder where = new StringBuilder("e.status != ?");
        params.add(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE);
        if (req.hasStartTimeFilter()) {
            startTime(where, params, req.getStartTimeFilter());
        }
        if (req.hasExecutionFilter()) {
            execution(where, params, req.getExecutionFilter().getWorkflowId(), req.getExecutionFilter().getRunId());
        } else if (req.hasTypeFilter()) {
            where.append(" AND e.workflow_type = ?");
            params.add(req.getTypeFilter().getName());
        } else if (req.hasStatusFilter()) {
            where.append(" AND e.status = ?");
            params.add(req.getStatusFilter().getStatusValue());
        }
        return page(namespaceId, new VisibilityQuery.Compiled(where.toString(), params, null),
                req.getMaximumPageSize(), req.getNextPageToken());
    }

    private static void startTime(StringBuilder where, List<Object> params,
                                  io.temporal.api.filter.v1.StartTimeFilter filter) {
        if (filter.hasEarliestTime()) {
            where.append(" AND e.start_ms >= ?");
            params.add(Timestamps.toMillis(filter.getEarliestTime()));
        }
        if (filter.hasLatestTime() && Timestamps.toMillis(filter.getLatestTime()) > 0) {
            where.append(" AND e.start_ms <= ?");
            params.add(Timestamps.toMillis(filter.getLatestTime()));
        }
    }

    private static void execution(StringBuilder where, List<Object> params, String workflowId, String runId) {
        if (!workflowId.isEmpty()) {
            where.append(" AND e.workflow_id = ?");
            params.add(workflowId);
        }
        if (!runId.isEmpty()) {
            where.append(" AND e.run_id = ?");
            params.add(runId);
        }
    }

    private VisibilityQuery.Compiled compile(String namespaceId, String query) {
        return VisibilityQuery.compile(query, name -> searchAttributes.type(namespaceId, name));
    }

    // Default order (newest first) pages by keyset, so runs started while paging do not shift pages; an explicit
    // ORDER BY pages by offset.
    private Page page(String namespaceId, VisibilityQuery.Compiled q, int requestedSize, ByteString token) {
        int size = requestedSize <= 0 ? DEFAULT_PAGE_SIZE : Math.min(requestedSize, MAX_PAGE_SIZE);
        Cursor cursor = Cursor.decode(token);
        return db.read(tx -> {
            StringBuilder sql = new StringBuilder("SELECT e.state, e.start_ms, e.run_id FROM wf_executions e"
                    + " WHERE e.namespace_id = ? AND ").append(q.where());
            List<Object> params = new ArrayList<>();
            params.add(namespaceId);
            params.addAll(q.params());
            if (q.defaultOrder()) {
                if (cursor != null && cursor.keyset()) {
                    sql.append(" AND (e.start_ms < ? OR (e.start_ms = ? AND e.run_id < ?))");
                    params.add(cursor.startMs());
                    params.add(cursor.startMs());
                    params.add(cursor.runId());
                }
                sql.append(" ORDER BY e.start_ms DESC, e.run_id DESC").append(tx.dialect().limit());
                params.add(size + 1);
            } else {
                sql.append(" ORDER BY ").append(q.orderBy()).append(tx.dialect().limitOffset());
                long offset = cursor != null && !cursor.keyset() ? cursor.offset() : 0;
                if (tx.dialect().offsetFirst()) {
                    params.add(offset);
                    params.add(size + 1);
                } else {
                    params.add(size + 1);
                    params.add(offset);
                }
            }
            List<WorkflowExecutionInfo> out = new ArrayList<>();
            long lastStart = 0;
            String lastRun = null;
            boolean more = false;
            try (PreparedStatement ps = tx.connection().prepareStatement(sql.toString())) {
                bind(ps, 1, params);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        if (out.size() == size) {
                            more = true;
                            break;
                        }
                        out.add(info(ExecutionStore.fromJson(rs.getBytes(1))));
                        lastStart = rs.getLong(2);
                        lastRun = rs.getString(3);
                    }
                }
            }
            ByteString next = ByteString.EMPTY;
            if (more) {
                long offset = (cursor != null && !cursor.keyset() ? cursor.offset() : 0) + out.size();
                next = q.defaultOrder() ? new Cursor(true, lastStart, lastRun, 0).encode()
                        : new Cursor(false, 0, null, offset).encode();
            }
            return new Page(out, next);
        });
    }

    private static int bind(PreparedStatement ps, int start, List<Object> params) throws SQLException {
        int i = start;
        for (Object p : params) {
            if (p instanceof Integer v) {
                ps.setInt(i++, v);
            } else if (p instanceof Long v) {
                ps.setLong(i++, v);
            } else if (p instanceof Double v) {
                ps.setDouble(i++, v);
            } else {
                ps.setString(i++, String.valueOf(p));
            }
        }
        return i;
    }

    static WorkflowExecutionInfo info(MutableState ms) {
        WorkflowExecutionInfo.Builder info = WorkflowExecutionInfo.newBuilder()
                .setExecution(Ops.execution(ms))
                .setType(WorkflowType.newBuilder().setName(ms.workflowType))
                .setStartTime(Timestamps.fromMillis(ms.startMs))
                .setExecutionTime(Timestamps.fromMillis(ms.startMs))
                .setStatus(WorkflowExecutionStatus.forNumber(ms.status))
                .setHistoryLength(ms.nextEventId - 1)
                .setTaskQueue(ms.taskQueue)
                .setFirstRunId(ms.firstRunId)
                .setMemo(Memo.newBuilder().putAllFields(HistoryEngine.payloadMap(ms.memo)))
                .setSearchAttributes(SearchAttributes.newBuilder()
                        .putAllIndexedFields(HistoryEngine.payloadMap(ms.searchAttributes)));
        if (ms.closeMs > 0) {
            info.setCloseTime(Timestamps.fromMillis(ms.closeMs));
        }
        if (ms.parentRunId != null) {
            info.setParentNamespaceId(ms.parentNamespaceId)
                    .setParentExecution(WorkflowExecution.newBuilder()
                            .setWorkflowId(ms.parentWorkflowId).setRunId(ms.parentRunId));
        }
        if (ms.deploymentName != null) {
            var versioning = io.temporal.api.workflow.v1.WorkflowExecutionVersioningInfo.newBuilder()
                    .setBehaviorValue(ms.versioningBehavior);
            if (ms.buildId != null) {
                versioning.setDeploymentVersion(io.temporal.api.deployment.v1.WorkerDeploymentVersion.newBuilder()
                        .setDeploymentName(ms.deploymentName).setBuildId(ms.buildId));
            }
            info.setVersioningInfo(versioning);
        }
        if (ms.rootRunId != null) {
            info.setRootExecution(WorkflowExecution.newBuilder()
                    .setWorkflowId(ms.rootWorkflowId).setRunId(ms.rootRunId));
        }
        return info.build();
    }

    private record Cursor(boolean keyset, long startMs, String runId, long offset) {
        ByteString encode() {
            try {
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(bytes);
                out.writeByte(keyset ? TOKEN_KEYSET : TOKEN_OFFSET);
                if (keyset) {
                    out.writeLong(startMs);
                    out.writeUTF(runId);
                } else {
                    out.writeLong(offset);
                }
                return ByteString.copyFrom(bytes.toByteArray());
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }

        static Cursor decode(ByteString token) {
            if (token == null || token.isEmpty()) {
                return null;
            }
            try (DataInputStream in = new DataInputStream(token.newInput())) {
                byte kind = in.readByte();
                if (kind == TOKEN_KEYSET) {
                    return new Cursor(true, in.readLong(), in.readUTF(), 0);
                }
                if (kind == TOKEN_OFFSET) {
                    return new Cursor(false, 0, null, in.readLong());
                }
            } catch (IOException e) {
                // fall through to the error below
            }
            throw Errors.invalidArgument("malformed page token");
        }
    }
}
