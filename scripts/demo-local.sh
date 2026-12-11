#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
mkdir -p runs
run=$(mktemp -d "$PWD/runs/demo-XXXXXX")
uv run --locked python -m health_warehouse.generate "$run/raw" --rows "${1:-10000}"
uv run --locked python -m health_warehouse.local "$run/raw" "$run/output"
uv run --locked python -m health_warehouse.queries local "$run/output/curated" \
  > "$run/query-report.json"
printf 'Five analytical query results: %s\n' "$run/query-report.json"
printf '\nRun directory: %s\n' "$run"
