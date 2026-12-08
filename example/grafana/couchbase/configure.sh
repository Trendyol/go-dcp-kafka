#!/bin/bash

set -m
set -euo pipefail

CB_USERNAME="${CB_USERNAME:-user}"
CB_PASSWORD="${CB_PASSWORD:-password}"

rm -f /tmp/cb-ready

/entrypoint.sh couchbase-server &

until curl --silent --fail --max-time 5 http://127.0.0.1:8091/pools > /dev/null; do
  sleep 1
done

for _ in $(seq 1 15); do
  if couchbase-cli cluster-init -c 127.0.0.1:8091 \
    --cluster-name Cluster \
    --cluster-username "$CB_USERNAME" \
    --cluster-password "$CB_PASSWORD" \
    --services data \
    --cluster-ramsize 512; then
    break
  fi
  sleep 2
done

couchbase-cli bucket-create -c 127.0.0.1:8091 \
  --username "$CB_USERNAME" --password "$CB_PASSWORD" \
  --bucket dcp-test --bucket-type couchbase --bucket-ramsize 256 \
  --bucket-replica 0 --wait

couchbase-cli bucket-create -c 127.0.0.1:8091 \
  --username "$CB_USERNAME" --password "$CB_PASSWORD" \
  --bucket checkpoint --bucket-type couchbase --bucket-ramsize 128 \
  --bucket-replica 0 --wait

touch /tmp/cb-ready

fg 1
