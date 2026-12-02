#!/usr/bin/env bash
# One integration as two pods on Postgres, MySQL, Oracle and SQL Server (each importing its driver package): pod 1 starts an
# order and stays up, pod 2 pays for it and gets the result. Then MySQL without its driver import must stop at start
# with the import to add. Needs the swr-pg, swr-mysql and swr-oracle containers from the README.
#   WORKFLOW_BALA=<module bala> ./ballerina-tests/run-databases.sh [postgres|mysql|oracle|mssql|nodriver]...
set -euo pipefail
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
logs="$root/build/databases"
mkdir -p "$logs"
for db in ${@:-postgres mysql oracle mssql nodriver}; do
    if [ "$db" = nodriver ]; then
        echo "=== mysql without its driver import"
        project="$here/embedded-nodriver"
        rm -rf "$project/target"
        (cd "$project" && "$BAL" build >/dev/null)
        if (cd "$project" && java -jar target/bin/embedded_nodriver.jar > "$logs/nodriver.log" 2>&1); then
            echo "expected the integration to stop without a driver"; exit 1
        fi
        grep -o "the MySQL JDBC driver is missing[^\"]*" "$logs/nodriver.log" | head -1
        grep -q "import ballerinax/mysql.driver as _;" "$logs/nodriver.log"
        continue
    fi
    project="$here/embedded-$db"
    rm -rf "$project/target"
    (cd "$project" && "$BAL" build >/dev/null)
    jar="$project/target/bin/embedded_$db.jar"
    order="ORDER-$db-$(date +%s)"
    echo "=== $db"
    (cd "$project" && java -jar "$jar" -Cstep=start -CorderId="$order" > "$logs/$db-pod1.log" 2>&1) &
    pod1=$!
    (cd "$project" && java -jar "$jar" -Cstep=finish -CorderId="$order" > "$logs/$db-pod2.log" 2>&1) || {
        cat "$logs/$db-pod2.log"; exit 1; }
    wait $pod1 || { cat "$logs/$db-pod1.log"; exit 1; }
    grep -h "^POD" "$logs/$db-pod1.log" "$logs/$db-pod2.log"
done
echo "DATABASES OK"
