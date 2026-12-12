#!/usr/bin/env bash
# Verify the HDFS client against the optional local Docker HDFS cluster.
#
# Run from the repository root:
#   ./scripts/verify_hdfs_in_container.sh
#
# The test runs in a container attached to the Compose network because Docker
# Desktop on WSL may not route the DataNode's internal IP from the host. This
# is a real HDFS test, not a local filesystem mock.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

HOST_PYTHON="$(uv python find 3.12)"
HOST_PYTHON_ROOT="$(cd "$(dirname "$HOST_PYTHON")/.." && pwd)"
NETWORK="${HDFS_NETWORK:-data-audit-pipeline-hdfs_default}"
IMAGE="${HDFS_TEST_IMAGE:-python:3.12-slim}"

echo "Starting HDFS cluster..."
docker compose -f docker-compose.hdfs.yml up -d

for _ in $(seq 1 60); do
  if curl -fs http://localhost:9870/ >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

if ! curl -fs http://localhost:9870/ >/dev/null 2>&1; then
  echo "NameNode did not become ready" >&2
  exit 1
fi

echo "Running HDFS test inside Docker network '$NETWORK'..."
docker run --rm --network "$NETWORK" \
  -e HDFS_URI=hdfs://namenode:9000 \
  -e REQUIRE_HDFS=1 \
  -e SPARK_LOCAL_IP=127.0.0.1 \
  -e PYTHONPATH="/app:/app/.venv312/lib/python3.12/site-packages" \
  -v "$ROOT:/app" \
  -v "$HOST_PYTHON_ROOT:$HOST_PYTHON_ROOT:ro" \
  -w /app \
  "$IMAGE" bash -c "
    apt-get update -qq &&
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq openjdk-21-jre-headless >/dev/null &&
    '$HOST_PYTHON' -m pytest tests/test_spark.py -v -m hdfs &&
    '$HOST_PYTHON' -m examples.spark_hdfs_etl
  "

echo "HDFS integration tests and end-to-end example passed. Cluster remains running; stop it with:"
echo "  docker compose -f docker-compose.hdfs.yml down"
