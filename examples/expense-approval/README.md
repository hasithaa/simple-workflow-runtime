# Expense approval on the embedded workflow runtime

A small integration with a durable approval workflow and no workflow server. Employees submit expense claims over
HTTP. Small claims are paid at once. Larger claims wait for a manager's decision, and the wait survives restarts.
Claims over the policy limit are rejected.

```
POST /expenses                 submit a claim            → {"id": "..."}
POST /expenses/{id}/decision   a manager's decision      → 202
GET  /expenses/{id}            status, and the result once finished
```

## What makes it embedded

Two imports in [main.bal](main.bal) and one line in [Config.toml](Config.toml):

```ballerina
import ballerina/workflow;
import ballerina/workflow.runtime as _;      // the embedded workflow runtime
import ballerinax/postgresql.driver as _;    // only needed when Config.toml picks Postgres
```

```toml
[ballerina.workflow]
mode = "EMBEDDED"
```

With no `[ballerina.workflow.embedded]` section, workflows are kept in a `workflow.db` SQLite file next to the
integration. The workflow code is the same as on Temporal: changing `mode` back moves it there.

The settings are read by `ballerina/workflow`, which is why they live under `[ballerina.workflow]`. The
`ballerina/workflow.runtime` package has no settings of its own; importing it is what plugs the runtime in.

## Before Ballerina Central has the packages

`ballerina/workflow` with `EMBEDDED` mode and `ballerina/workflow.runtime` are not published yet. Push both into a
local repository first, as [Ballerina.toml](Ballerina.toml) expects:

```sh
# the runtime package, from this repository's root
./gradlew :engine:jar
(cd ballerina && bal pack && bal push --repository=local target/bala/ballerina-workflow.runtime-java25-0.1.0.bala)
# the workflow module bala built from its EMBEDDED-mode branch
bal push --repository=local <path to>/ballerina-workflow-java25-1.0.5.bala
```

Ballerina 2201.14 or later, on Java 25.

## Run it locally (SQLite)

```sh
bal run
```

```sh
# under the auto-approval limit (100): paid at once
curl -s -XPOST localhost:8090/expenses -H 'content-type: application/json' \
     -d '{"employee":"ann","amount":42.5,"description":"taxi"}'

# above it: waits for a manager
curl -s -XPOST localhost:8090/expenses -H 'content-type: application/json' \
     -d '{"employee":"bob","amount":900,"description":"conference"}'
curl -s localhost:8090/expenses/<id>                     # "status": "RUNNING"
```

Now stop the integration (even with `kill -9`) and start it again with `bal run`. The claim is still waiting:

```sh
curl -s -XPOST localhost:8090/expenses/<id>/decision -H 'content-type: application/json' \
     -d '{"approved":true,"approver":"maya"}'
curl -s localhost:8090/expenses/<id>
# {"status":"COMPLETED", "result":{"status":"PAID", "reason":"approved by maya", "paymentRef":"PAY-..."}}
```

A claim no one decides on within `decisionWaitMinutes` (10 by default) ends as `ESCALATED`.

## Several pods (Postgres)

[Config-postgres.toml](Config-postgres.toml) points the runtime at Postgres. Start two copies, as two pods would:

```sh
bal build
BAL_CONFIG_FILES=Config-postgres.toml java -jar target/bin/expense_approval.jar -Cport=8090
BAL_CONFIG_FILES=Config-postgres.toml java -jar target/bin/expense_approval.jar -Cport=8091
```

Submit a claim on one port and decide on it, or read it, on the other: the two copies share only the database. Stop
either one and the other finishes its work.

MySQL, Oracle and SQL Server work the same way with their driver package (`ballerinax/mysql.driver`,
`ballerinax/oracledb.driver`, `ballerinax/mssql.driver`) and `database = "mysql"`, `"oracle"` or `"mssql"`.

## Settings

| Setting | Default | Meaning |
|---|---|---|
| `port` | 8090 | HTTP port |
| `autoApproveLimit` | 100 | Claims up to this amount are paid without a manager |
| `decisionWaitMinutes` | 10 | How long a claim waits for a decision before it is escalated |
