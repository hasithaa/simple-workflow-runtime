# ballerina/workflow.runtime

An embedded workflow engine for `ballerina/workflow`. With it, an integration runs its durable workflows without a
separate workflow server: every pod of the integration runs the engine in-process, and the pods share one database
(Postgres, MySQL, Oracle or SQL Server for several pods, SQLite for one).

## Use

Import the package for its engine, import the driver of your database, and select the `EMBEDDED` mode:

```ballerina
import ballerina/workflow;
import ballerina/workflow.runtime as _;
import ballerinax/postgresql.driver as _;   // or mysql.driver, oracledb.driver, mssql.driver; none for SQLite
```

| Database | `database` | Driver import | Pods |
|---|---|---|---|
| SQLite (default) | `sqlite` | none (built in) | one |
| Postgres | `postgres` | `ballerinax/postgresql.driver` | many |
| MySQL 8.0+ | `mysql` | `ballerinax/mysql.driver` | many |
| Oracle 19c+ | `oracle` | `ballerinax/oracledb.driver` | many |
| SQL Server 2019+ (read committed snapshot on) | `mssql` | `ballerinax/mssql.driver` | many |

A missing driver stops the integration at start with the import to add.

```toml
[ballerina.workflow]
mode = "EMBEDDED"
# Optional worker versioning: each instance stays on the version that started it during a rollout,
# and instances whose history replays on the new version move to it.
deploymentName = "orders"
buildId = "1.4.0"

[ballerina.workflow.embedded]
database = "postgres"            # or "mysql", "oracle", "mssql", or "sqlite" for one pod (path = "workflow.db")
url = "jdbc:postgresql://db:5432/workflow"   # jdbc:mysql://db:3306/workflow, jdbc:oracle:thin:@db:1521/FREEPDB1
user = "workflow"
password = "..."
retentionDays = 30               # closed instances are deleted after this; 0 keeps them
```

With no `[ballerina.workflow.embedded]` section the engine keeps workflows in `workflow.db` (SQLite) in the working
directory. The engine creates its tables (`wf_*`) on first start.

- Each integration runs in its own namespace, `<org>.<package>` unless `namespace` is set, so several integrations
  can share one database. The database records which integration owns each namespace and refuses another one;
  versions of the same integration share it during a rollout.
- Without this import, `EMBEDDED` warns and runs workflows in memory (lost on restart).
- The deprecated `IN_MEMORY` mode runs on this engine with a throwaway database when the package is imported. See the engine's design for clustering, versioning and the
safe upgrade of long-running workflows to a new version.
