#!/usr/bin/env bash
# Runs the embedded smoke integration against freshly built balas, in an isolated Ballerina home so the user's
# ~/.ballerina local repository is not touched.
#   WORKFLOW_BALA=<module bala> ./ballerina-tests/run-smoke.sh
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/.." && pwd)"
: "${BAL:=bal}"
: "${WORKFLOW_BALA:?set WORKFLOW_BALA to the ballerina/workflow bala built with EMBEDDED mode}"
export BALLERINA_HOME_DIR="${BALLERINA_HOME_DIR:-$root/build/ballerina-home}"
mkdir -p "$BALLERINA_HOME_DIR"
(cd "$root" && ./gradlew -q :engine:jar)
(cd "$root/ballerina" && "$BAL" pack)
rm -rf "$BALLERINA_HOME_DIR/repositories/local"
"$BAL" push --repository=local "$WORKFLOW_BALA"
"$BAL" push --repository=local "$root/ballerina/target/bala/ballerina-workflow.runtime-java25-0.1.0.bala"
# Each project is rebuilt from scratch: bal does not notice a replaced dependency bala of the same version.
for project in embedded-smoke embedded-rollout embedded-fallback; do
    rm -rf "$here/$project/target"
done
cd "$here/embedded-smoke"
"$BAL" run

# A rolling update: v1 leaves an order waiting, then v2 alone must finish it (safe upgrade by replay).
cd "$here/embedded-rollout"
rm -rf target/rollout.db*
BAL_CONFIG_FILES=Config-v1.toml "$BAL" run
test "$(sqlite3 target/rollout.db "select build_id from wf_executions where workflow_id='rollout-order-1'")" = v1
BAL_CONFIG_FILES=Config-v2.toml "$BAL" run
test "$(sqlite3 target/rollout.db "select status || build_id from wf_executions where workflow_id='rollout-order-1'")" = 2v2

# The same rollout with v2 code that conflicts with the run's history: the run must stay on v1, recorded.
rm -rf target/rollout.db*
BAL_CONFIG_FILES=Config-v1.toml "$BAL" run
BAL_CONFIG_FILES=Config-v2-changed.toml "$BAL" run
test "$(sqlite3 target/rollout.db "select status || build_id from wf_executions where workflow_id='rollout-order-1'")" = 1v1
test "$(sqlite3 target/rollout.db "select count(*) from wf_upgrade_failures where to_build='v2'")" = 1
# Deprecated IN_MEMORY with the runtime imported: the engine with a throwaway database, nothing left behind.
cd "$here/embedded-smoke"
rm -rf target/embedded-smoke.db*
BAL_CONFIG_FILES=Config-inmemory.toml "$BAL" run 2>&1 | tee target/inmemory.log
grep -q "EMBEDDED SMOKE OK" target/inmemory.log
grep -q "IN_MEMORY is deprecated" target/inmemory.log
grep -q "started on SQLITE" target/inmemory.log
test ! -e target/embedded-smoke.db

# EMBEDDED without importing the runtime: a loud warning, then the in-memory fallback.
cd "$here/embedded-fallback"
"$BAL" run 2>&1 | tee target-fallback.log
grep -q "EMBEDDED FALLBACK OK" target-fallback.log
grep -q "LOST on restart" target-fallback.log
rm -f target-fallback.log
echo "ALL EMBEDDED INTEGRATIONS PASSED"
