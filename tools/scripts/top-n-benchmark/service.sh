#!/usr/bin/env bash
# Start one part of the local benchmark stack in the foreground.
set -euo pipefail

usage() {
    cat <<'HELP'
Usage: service.sh configure | spider | api | coordinator

Set CLP_HOME (private stack directory), CLP_BIN (directory containing query-coordinator,
api_server and libclp_tdl_package.so), SPIDER_BIN (matching Spider release binaries),
TOPN_ARCHIVES (fixture archive root) and TOPN_CLP_S (absolute path to the clp-s binary).
Set CLP_DB_USER, CLP_DB_PASS, SPIDER_STORAGE_DB_USERNAME, SPIDER_STORAGE_DB_PASSWORD,
SPIDER_EXTERNAL_RESOURCE_GROUP_ID and SPIDER_RESOURCE_GROUP_PASSWORD in the caller's environment.

configure expands stack-config.json, creates run directories and symlinks the execution package
and scan logger. Use a fresh CLP_HOME. The template uses loopback, MariaDB port 32822 and MongoDB
port 57281; edit the generated configs for your environment. Create isolated MariaDB databases
topn_clp and topn_spider, initialize CLP's schema, then register the fixtures.

Run 'service.sh spider' and 'service.sh api' as separate foreground processes. Spider runs four
execution managers by default (WORKERS overrides this). The HTTP benchmark starts one coordinator
at a time via '--coordinator-command bash <absolute-path-to-service.sh> coordinator'.
A batch size of zero selects the flat baseline. A positive size selects adaptive batching;
CLP_TOP_N_BATCH_POLICY=fixed selects the fixed reference. The HTTP driver sets these per block.
HELP
}

case "${1:-}" in
    -h|--help) usage; exit 0 ;;
    configure|spider|api|coordinator) ;;
    *) usage >&2; exit 2 ;;
esac
: "${CLP_HOME:?}" "${CLP_BIN:?}" "${SPIDER_BIN:?}"
script_dir=$(cd -- "$(dirname -- "$0")" && pwd)
export CLP_CONFIG_PATH="$CLP_HOME/clp.json" CLP_LOGS_DIR="$CLP_HOME/logs"
export TOKIO_WORKER_THREADS="${TOKIO_WORKER_THREADS:-2}" CLP_DISABLE_TELEMETRY=1
export CLP_LOGGING_LEVEL="${CLP_LOGGING_LEVEL:-INFO}" RUST_LOG="${RUST_LOG:-info}"

case "$1" in
    configure)
        : "${TOPN_ARCHIVES:?}" "${TOPN_CLP_S:?}"
        mkdir -p "$CLP_HOME"/{bin,data,streams,tmp,packages/clp,logs}
        python3 - "$script_dir/stack-config.json" <<'PY'
import json
import os
import sys
from pathlib import Path
from string import Template

for name, config in json.loads(Path(sys.argv[1]).read_text()).items():
    path = Path(os.environ["CLP_HOME"], name + ".json")
    with path.open("x") as out:
        out.write(Template(json.dumps(config, indent=2)).substitute(os.environ) + "\n")
PY
        ln -s "$TOPN_CLP_S" "$CLP_HOME/bin/clp-s.real"
        ln -s "$script_dir/record-scans.sh" "$CLP_HOME/bin/clp-s"
        ln -s "$CLP_BIN/libclp_tdl_package.so" "$CLP_HOME/packages/clp/libclp.so"
        ;;
    api)
        exec "$CLP_BIN/api_server" --config "$CLP_CONFIG_PATH" \
            --query-result-listener-advertised-host 127.0.0.1 ;;
    coordinator)
        exec "$CLP_BIN/query-coordinator" --config "$CLP_CONFIG_PATH" ;;
    spider)
        unset SPIDER_EXTERNAL_RESOURCE_GROUP_ID SPIDER_RESOURCE_GROUP_PASSWORD
        export RUST_LOG=warn
        children=()
        cleanup() {
            for pid in "${children[@]}"; do kill "$pid" 2>/dev/null || true; done
            wait || true
        }
        trap cleanup EXIT
        trap 'exit 143' TERM
        trap 'exit 130' INT
        for name in storage scheduler; do
            "$SPIDER_BIN/spider-$name" --config "$CLP_HOME/$name.json" \
                > "$CLP_LOGS_DIR/$name.console" 2>&1 &
            children+=("$!")
            python3 - "$CLP_HOME/$name.json" <<'PY'
import json
import socket
import sys
import time

with open(sys.argv[1]) as config_file:
    config = json.load(config_file)
for _ in range(300):
    try:
        with socket.create_connection((config["host"], config["port"]), timeout=0.2):
            break
    except OSError:
        time.sleep(0.1)
else:
    raise TimeoutError(config["port"])
PY
        done
        for ((i=0; i<${WORKERS:-4}; i++)); do
            "$SPIDER_BIN/spider-execution-manager" --config "$CLP_HOME/worker.json" \
                > "$CLP_LOGS_DIR/worker-$i.console" 2>&1 &
            children+=("$!")
        done
        wait -n
        exit 1
        ;;
esac
