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

import io.temporal.api.enums.v1.IndexedValueType;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

// Compiles the supported subset of Temporal's visibility query language to a parameterized SQL condition on the
// executions table (alias e). Supported: = != <> < <= > >=, STARTS_WITH, [NOT] IN, [NOT] BETWEEN, IS [NOT] NULL,
// AND, OR, NOT, parentheses and ORDER BY. Values are never spliced into the SQL.
final class VisibilityQuery {
    record Compiled(String where, List<Object> params, String orderBy) {
        boolean defaultOrder() {
            return orderBy == null;
        }
    }

    private enum Kind { IDENT, STRING, NUMBER, OP, LPAREN, RPAREN, COMMA, END }

    private record Token(Kind kind, String text) {
    }

    private record Column(String sql, IndexedValueType type, boolean status) {
    }

    private final List<Token> tokens;
    private final Function<String, IndexedValueType> customType;
    private final List<Object> params = new ArrayList<>();
    private int pos;

    private VisibilityQuery(String query, Function<String, IndexedValueType> customType) {
        this.tokens = tokenize(query);
        this.customType = customType;
    }

    static Compiled compile(String query, Function<String, IndexedValueType> customType) {
        if (query == null || query.isBlank()) {
            return new Compiled("1 = 1", List.of(), null);
        }
        VisibilityQuery q = new VisibilityQuery(query, customType);
        String where = q.peekKeyword("ORDER") ? "1 = 1" : q.or();
        String orderBy = q.orderBy();
        if (q.peek().kind() != Kind.END) {
            throw Errors.invalidArgument("unexpected '" + q.peek().text() + "' in query");
        }
        return new Compiled(where, q.params, orderBy);
    }

    // ---------------------------------------------------------------- grammar

    private String or() {
        StringBuilder sql = new StringBuilder(and());
        while (acceptKeyword("OR")) {
            sql.append(" OR ").append(and());
        }
        return "(" + sql + ")";
    }

    private String and() {
        StringBuilder sql = new StringBuilder(unary());
        while (acceptKeyword("AND")) {
            sql.append(" AND ").append(unary());
        }
        return sql.toString();
    }

    private String unary() {
        if (acceptKeyword("NOT")) {
            return "NOT (" + unary() + ")";
        }
        if (peek().kind() == Kind.LPAREN) {
            pos++;
            String inner = or();
            expect(Kind.RPAREN);
            return inner;
        }
        return comparison();
    }

    private String comparison() {
        Token field = expect(Kind.IDENT);
        String name = field.text();
        if (acceptKeyword("IS")) {
            boolean not = acceptKeyword("NOT");
            expectKeyword("NULL");
            return isNull(name, not);
        }
        boolean not = acceptKeyword("NOT");
        if (acceptKeyword("IN")) {
            expect(Kind.LPAREN);
            List<Token> values = new ArrayList<>();
            do {
                values.add(literal());
            } while (accept(Kind.COMMA));
            expect(Kind.RPAREN);
            return predicate(name, column -> {
                StringBuilder sql = new StringBuilder(column.sql()).append(not ? " NOT IN (" : " IN (");
                for (int i = 0; i < values.size(); i++) {
                    sql.append(i == 0 ? "?" : ", ?");
                    params.add(value(column, values.get(i)));
                }
                return sql.append(')').toString();
            });
        }
        if (acceptKeyword("BETWEEN")) {
            Token low = literal();
            expectKeyword("AND");
            Token high = literal();
            return predicate(name, column -> {
                params.add(value(column, low));
                params.add(value(column, high));
                return column.sql() + (not ? " NOT BETWEEN ? AND ?" : " BETWEEN ? AND ?");
            });
        }
        if (not) {
            throw Errors.invalidArgument("NOT must be followed by IN or BETWEEN after " + name);
        }
        if (acceptKeyword("STARTS_WITH")) {
            Token prefix = literal();
            return predicate(name, column -> {
                if (column.type() != IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD
                        && column.type() != IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD_LIST) {
                    throw Errors.invalidArgument("STARTS_WITH needs a Keyword attribute, not " + name);
                }
                params.add(likePrefix(prefix.text()));
                return column.sql() + " LIKE ? ESCAPE '!'";
            });
        }
        Token op = expect(Kind.OP);
        String sqlOp = op.text().equals("<>") ? "!=" : op.text();
        Token value = literal();
        return predicate(name, column -> {
            params.add(value(column, value));
            return column.sql() + " " + sqlOp + " ?";
        });
    }

    private String orderBy() {
        if (!acceptKeyword("ORDER")) {
            return null;
        }
        expectKeyword("BY");
        List<String> parts = new ArrayList<>();
        do {
            String name = expect(Kind.IDENT).text();
            Column column = systemColumn(name);
            if (column == null) {
                throw Errors.invalidArgument("ORDER BY supports system attributes only, not " + name);
            }
            String direction = acceptKeyword("DESC") ? " DESC" : (acceptKeyword("ASC") ? " ASC" : " ASC");
            parts.add(column.sql() + direction);
        } while (accept(Kind.COMMA));
        parts.add("e.run_id");
        return String.join(", ", parts);
    }

    // ---------------------------------------------------------------- fields

    // System attributes map to execution columns; custom ones test the run's index rows.
    private String predicate(String name, Function<Column, String> condition) {
        Column column = systemColumn(name);
        if (column != null) {
            return condition.apply(column);
        }
        Column custom = customColumn(name);
        // The name parameter precedes the condition's parameters, as in the SQL text.
        params.add(name);
        String inner = condition.apply(custom);
        return "EXISTS (SELECT 1 FROM wf_search_attributes s WHERE s.namespace_id = e.namespace_id"
                + " AND s.run_id = e.run_id AND s.name = ? AND " + inner + ")";
    }

    private String isNull(String name, boolean not) {
        Column column = systemColumn(name);
        if (column != null) {
            return column.sql() + (not ? " IS NOT NULL" : " IS NULL");
        }
        customColumn(name);
        params.add(name);
        return (not ? "" : "NOT ") + "EXISTS (SELECT 1 FROM wf_search_attributes s WHERE"
                + " s.namespace_id = e.namespace_id AND s.run_id = e.run_id AND s.name = ?)";
    }

    private static Column systemColumn(String name) {
        return switch (name) {
            case "WorkflowId" -> new Column("e.workflow_id", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, false);
            case "RunId" -> new Column("e.run_id", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, false);
            case "WorkflowType" -> new Column("e.workflow_type", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, false);
            case "TaskQueue" -> new Column("e.task_queue", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, false);
            case "ExecutionStatus" -> new Column("e.status", IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD, true);
            case "StartTime", "ExecutionTime" -> new Column("e.start_ms", IndexedValueType.INDEXED_VALUE_TYPE_DATETIME,
                    false);
            case "CloseTime" -> new Column("e.close_ms", IndexedValueType.INDEXED_VALUE_TYPE_DATETIME, false);
            default -> null;
        };
    }

    private Column customColumn(String name) {
        IndexedValueType type = customType.apply(name);
        if (type == null) {
            throw Errors.invalidArgument("unknown search attribute " + name);
        }
        return switch (type) {
            case INDEXED_VALUE_TYPE_KEYWORD, INDEXED_VALUE_TYPE_TEXT, INDEXED_VALUE_TYPE_KEYWORD_LIST ->
                    new Column("s.kw", type, false);
            default -> new Column("s.num", type, false);
        };
    }

    private static Object value(Column column, Token literal) {
        if (column.status()) {
            return statusValue(literal.text());
        }
        return switch (column.type()) {
            case INDEXED_VALUE_TYPE_DATETIME -> {
                if (literal.kind() == Kind.NUMBER) {
                    // Numeric times are epoch nanoseconds, as Temporal accepts them.
                    yield Long.parseLong(literal.text()) / 1_000_000;
                }
                Long ms = SearchAttributeIndex.parseTime(literal.text());
                if (ms == null) {
                    throw Errors.invalidArgument("invalid time '" + literal.text() + "'");
                }
                yield ms;
            }
            case INDEXED_VALUE_TYPE_INT, INDEXED_VALUE_TYPE_DOUBLE -> {
                try {
                    yield Double.parseDouble(literal.text());
                } catch (NumberFormatException e) {
                    throw Errors.invalidArgument("invalid number '" + literal.text() + "'");
                }
            }
            case INDEXED_VALUE_TYPE_BOOL -> Boolean.parseBoolean(literal.text()) ? 1.0 : 0.0;
            default -> literal.text();
        };
    }

    private static final Map<String, Integer> STATUSES = Map.of(
            "running", WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING_VALUE,
            "completed", WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED_VALUE,
            "failed", WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED_VALUE,
            "canceled", WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED_VALUE,
            "terminated", WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED_VALUE,
            "continuedasnew", WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW_VALUE,
            "timedout", WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT_VALUE);

    private static int statusValue(String text) {
        Integer status = STATUSES.get(text.toLowerCase(Locale.ROOT).replace("_", ""));
        if (status == null) {
            throw Errors.invalidArgument("unknown ExecutionStatus '" + text + "'");
        }
        return status;
    }

    // ---------------------------------------------------------------- tokens

    private Token peek() {
        return tokens.get(pos);
    }

    private boolean peekKeyword(String keyword) {
        Token t = peek();
        return t.kind() == Kind.IDENT && t.text().equalsIgnoreCase(keyword);
    }

    private boolean acceptKeyword(String keyword) {
        if (peekKeyword(keyword)) {
            pos++;
            return true;
        }
        return false;
    }

    private void expectKeyword(String keyword) {
        if (!acceptKeyword(keyword)) {
            throw Errors.invalidArgument("expected " + keyword + " but found '" + peek().text() + "'");
        }
    }

    private boolean accept(Kind kind) {
        if (peek().kind() == kind) {
            pos++;
            return true;
        }
        return false;
    }

    private Token expect(Kind kind) {
        Token t = peek();
        if (t.kind() != kind) {
            throw Errors.invalidArgument("expected " + kind.name().toLowerCase(Locale.ROOT) + " but found '"
                    + t.text() + "'");
        }
        pos++;
        return t;
    }

    private Token literal() {
        Token t = peek();
        if (t.kind() == Kind.STRING || t.kind() == Kind.NUMBER
                || (t.kind() == Kind.IDENT && (t.text().equalsIgnoreCase("true")
                || t.text().equalsIgnoreCase("false")))) {
            pos++;
            return t;
        }
        throw Errors.invalidArgument("expected a value but found '" + t.text() + "'");
    }

    private static List<Token> tokenize(String query) {
        List<Token> out = new ArrayList<>();
        int i = 0;
        int n = query.length();
        while (i < n) {
            char c = query.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
            } else if (c == '\'' || c == '"') {
                StringBuilder text = new StringBuilder();
                i++;
                while (true) {
                    if (i >= n) {
                        throw Errors.invalidArgument("unterminated string in query");
                    }
                    char d = query.charAt(i);
                    if (d == '\\' && i + 1 < n) {
                        text.append(query.charAt(i + 1));
                        i += 2;
                    } else if (d == c && i + 1 < n && query.charAt(i + 1) == c) {
                        text.append(c);
                        i += 2;
                    } else if (d == c) {
                        i++;
                        break;
                    } else {
                        text.append(d);
                        i++;
                    }
                }
                out.add(new Token(Kind.STRING, text.toString()));
            } else if (c == '`') {
                int end = query.indexOf('`', i + 1);
                if (end < 0) {
                    throw Errors.invalidArgument("unterminated `name` in query");
                }
                out.add(new Token(Kind.IDENT, query.substring(i + 1, end)));
                i = end + 1;
            } else if (Character.isLetter(c) || c == '_') {
                int start = i;
                while (i < n && (Character.isLetterOrDigit(query.charAt(i)) || query.charAt(i) == '_')) {
                    i++;
                }
                out.add(new Token(Kind.IDENT, query.substring(start, i)));
            } else if (Character.isDigit(c) || (c == '-' && i + 1 < n && Character.isDigit(query.charAt(i + 1)))) {
                int start = i++;
                while (i < n && (Character.isDigit(query.charAt(i)) || query.charAt(i) == '.')) {
                    i++;
                }
                out.add(new Token(Kind.NUMBER, query.substring(start, i)));
            } else if (c == '(') {
                out.add(new Token(Kind.LPAREN, "("));
                i++;
            } else if (c == ')') {
                out.add(new Token(Kind.RPAREN, ")"));
                i++;
            } else if (c == ',') {
                out.add(new Token(Kind.COMMA, ","));
                i++;
            } else if ("=!<>".indexOf(c) >= 0) {
                String two = i + 1 < n ? query.substring(i, i + 2) : "";
                if (two.equals("!=") || two.equals("<>") || two.equals("<=") || two.equals(">=")) {
                    out.add(new Token(Kind.OP, two));
                    i += 2;
                } else if (c == '!') {
                    throw Errors.invalidArgument("unexpected '!' in query");
                } else {
                    out.add(new Token(Kind.OP, String.valueOf(c)));
                    i++;
                }
            } else {
                throw Errors.invalidArgument("unexpected '" + c + "' in query");
            }
        }
        out.add(new Token(Kind.END, "end of query"));
        return out;
    }

    // A LIKE pattern matching values that start with prefix; '!' escapes the wildcards (and SQL Server's '[').
    static String likePrefix(String prefix) {
        StringBuilder out = new StringBuilder();
        for (char c : prefix.toCharArray()) {
            if (c == '!' || c == '%' || c == '_' || c == '[') {
                out.append('!');
            }
            out.append(c);
        }
        return out.append('%').toString();
    }
}
