#!/usr/bin/env bash
# Install as CLP_HOME/bin/clp-s with the actual binary at CLP_HOME/bin/clp-s.real.
set -eu
args=("$@")
archive=""
collection=""
kind="hit"
for ((i=0; i<${#args[@]}; i++)); do
    case ${args[i]} in
        --archive-id) archive=${args[i+1]} ;;
        --collection) collection=${args[i+1]} ;;
        --count-by-time) kind="timeline" ;;
    esac
done
printf '%s\t%s\t%s\n' "$collection" "$archive" "$kind" >> "$CLP_HOME/logs/scans.tsv"
gate="$CLP_HOME/data/hold-$kind-$archive"
if [[ -e $gate ]]; then
    printf '%s\n' "$collection" > "$gate.entered"
    while [[ -e $gate ]]; do
        if [[ -e $gate.fail ]]; then exit 42; fi
        sleep 0.05
    done
fi
retry="$CLP_HOME/data/retry-hit-$archive"
after_write="$CLP_HOME/data/hold-written-hit-$archive"
if [[ $kind == hit && -e $after_write ]]; then
    "$CLP_HOME/bin/clp-s.real" "$@"
    printf '%s\n' "$collection" >> "$after_write.attempts"
    while [[ -e $after_write ]]; do
        if [[ -e $after_write.fail ]]; then exit 42; fi
        if [[ -e $after_write.retry ]] && mv "$after_write.retry" "$after_write.consumed"; then
            exit 42
        fi
        sleep 0.05
    done
    exit 0
fi
if [[ $kind == hit && -f $retry ]] && mv "$retry" "$retry.consumed"; then
    "$CLP_HOME/bin/clp-s.real" "$@"
    exit 42
fi
exec "$CLP_HOME/bin/clp-s.real" "$@"
