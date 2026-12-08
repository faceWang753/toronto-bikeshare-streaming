#!/usr/bin/env bash
# Replays the sample capture through the whole stack and checks the output against the reference.
set -uo pipefail
cd "$(dirname "$0")/.."

export PRODUCER_ARGS="replay /data/sample.jsonl.gz --speed 0"
docker compose up -d --build --quiet-pull || exit 1

python e2e/check.py --capture data/sample.jsonl.gz --bootstrap localhost:19092 --dashboard http://localhost:8000
status=$?

if [ "$status" -ne 0 ]; then
  docker compose ps
  docker compose logs --tail 40 producer jobmanager taskmanager dashboard
fi
docker compose down -v --remove-orphans >/dev/null 2>&1
exit "$status"
