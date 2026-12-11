#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
mkdir -p runs
run=$(mktemp -d "$PWD/runs/demo-XXXXXX")
uv run --locked python -m health_warehouse.generate "$run/raw" --rows "${1:-10000}"
uv run --locked python -m health_warehouse.local "$run/raw" "$run/output"
printf '\nRun directory: %s\n' "$run"
