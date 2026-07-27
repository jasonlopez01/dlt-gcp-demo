#!/usr/bin/env bash

# Drive the parquet-vs-jsonl matrix: format {parquet,jsonl} x volume {100k,1M} x 3 repeats.
# Each run is a fresh process under /usr/bin/time -l so peak RSS is measured cleanly per run.
# Resumable: skips a (format,volume,run) whose result json already exists. See the DESIGN doc.
#
# Usage:  APP_CONFIG_FILE=stage.env bash scripts/benchmark/parquet_vs_jsonl_matrix.sh

set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$(dirname "${SCRIPT_DIR}")")"
RESULTS="${ROOT}/secrets/benchmark/pq_jsonl_results"
mkdir -p "${RESULTS}"

FORMATS=(parquet jsonl)
VOLUMES=(100000 1000000)
REPEATS=3

for vol in "${VOLUMES[@]}"; do
  for fmt in "${FORMATS[@]}"; do
    for run in $(seq 1 ${REPEATS}); do
      out="${RESULTS}/${fmt}_${vol}__run${run}.json"
      rss="${RESULTS}/${fmt}_${vol}__run${run}.rss"
      if [[ -f "${out}" ]]; then
        echo "skip (exists): ${fmt}_${vol}_run${run}"
        continue
      fi
      echo "=== ${fmt} rows=${vol} run=${run} ==="
      # /usr/bin/time -l prints peak RSS to stderr; capture it alongside the result json.
      /usr/bin/time -l uv run python "${SCRIPT_DIR}/parquet_vs_jsonl.py" \
        --format "${fmt}" --rows "${vol}" --run "${run}" 2>"${rss}.raw" || { echo "run failed"; cat "${rss}.raw" | tail -5; }
      # extract "maximum resident set size" (bytes) into a small sidecar
      grep "maximum resident set size" "${rss}.raw" | awk '{print $1}' > "${rss}" || true
      rm -f "${rss}.raw"
      sleep 5  # brief cooldown between runs
    done
  done
done
echo "Matrix complete."
