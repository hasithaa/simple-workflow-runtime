# ballerina/workflow.runtime

An embedded workflow engine for `ballerina/workflow`. With it, an integration runs its durable workflows without a
separate workflow server: every pod of the integration runs the engine in-process, and the pods share one database
(Postgres for several pods, SQLite for one).

## Use

Import the package for its engine and select the `EMBEDDED` mode:

```ballerina
import ballerina/workflow;
import ballerina/workflow.runtime as _;
```

```toml
[ballerina.workflow]
mode = "EMBEDDED"
# Optional worker versioning: each instance stays on the version that started it during a rollout,
# and instances whose history replays on the new version move to it.
deploymentName = "orders"
buildId = "1.4.0"

[ballerina.workflow.embedded]
database = "postgres"            # or "sqlite" for one pod, with path = "workflow.db"
url = "jdbc:postgresql://db:5432/workflow"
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
