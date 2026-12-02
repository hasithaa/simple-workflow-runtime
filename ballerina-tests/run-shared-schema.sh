#!/usr/bin/env bash
# Two different integrations (orders, billing) on one Postgres schema, run at the same time: with default settings
# (each gets its own namespace), own task queues, own namespaces, and both naming the same namespace (one refused). Prints each integration's report and the
# database's view. Needs the swr-pg container from the README.
#   WORKFLOW_BALA=<module bala> ./ballerina-tests/run-shared-schema.sh [same|queues|namespaces|clash]...
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/.." && pwd)"
: "${BAL:=bal}"
: "${WORKFLOW_BALA:?set WORKFLOW_BALA to the ballerina/workflow bala built with EMBEDDED mode}"
export BALLERINA_HOME_DIR="${BALLERINA_HOME_DIR:-$root/build/ballerina-home}"
mkdir -p "$BALLERINA_HOME_DIR"
(cd "$root" && ./gradlew -q :engine:jar)
(cd "$root/ballerina" && "$BAL" pack >/dev/null)
rm -rf "$BALLERINA_HOME_DIR/repositories/local"
"$BAL" push --repository=local "$WORKFLOW_BALA" >/dev/null
"$BAL" push --repository=local "$root/ballerina/target/bala/ballerina-workflow.runtime-java25-0.1.0.bala" >/dev/null
psql() { docker exec -i swr-pg psql -U swr -d "$@"; }
for app in orders billing; do
    rm -rf "$here/shared-$app/target"
    (cd "$here/shared-$app" && "$BAL" build >/dev/null) || exit 1
done
logs="$root/build/shared-schema"
mkdir -p "$logs"
for setup in "${@:-same queues namespaces clash}"; do
  for s in $setup; do
    echo "=== $s"
    psql swr -qc "DROP DATABASE IF EXISTS shared" -c "CREATE DATABASE shared" >/dev/null
    for app in orders billing; do
        (cd "$here/shared-$app" && BAL_CONFIG_FILES="Config-$s.toml" java -jar "target/bin/shared_$app.jar" \
            > "$logs/$s-$app.log" 2>&1) &
    done
    wait
    grep -h "^\[" "$logs/$s-orders.log" "$logs/$s-billing.log"
    psql shared -c "SELECT n.name AS namespace, e.workflow_type, e.status, count(*) FROM wf_executions e
        JOIN wf_namespaces n ON n.id = e.namespace_id GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"
    echo "-- errors in the logs:"
    grep -hoE "(belongs to integration [^,]*|not registered|NotFound|ALREADY_EXISTS|AlreadyStarted|Workflow type [^ ]+|Activity [^,]+ is not registered|WARN[^:]*: [^\"]{0,120})" \
        "$logs/$s-orders.log" "$logs/$s-billing.log" | sort | uniq -c | sort -rn | head -8
  done
done
