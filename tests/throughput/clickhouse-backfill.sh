#!/usr/bin/env bash
# Queues a clickhouse_backfill run for the task worker and waits for it, so the
# restored aux history is in ClickHouse before any alert arrives.

set -euo pipefail

URI="mongodb://mongoadmin:mongoadminsecret@mongo:27017/$DB_NAME?authSource=admin"

mongosh "$URI" --quiet --eval "
    db.tasks.insertOne({
        _id: 'throughput-clickhouse-backfill-' + Date.now(),
        task_type: 'clickhouse_backfill',
        params: {},
        status: 'queued',
        actor: { user_id: 'benchmarking', username: 'benchmarking' },
        trigger: 'api',
        requested_at: Date.now() / 1000,
    });"

START=$(date +%s)
while true; do
    STATUS=$(mongosh "$URI" --quiet --eval "
        const t = db.tasks.find({ task_type: 'clickhouse_backfill' }).sort({ requested_at: -1 }).limit(1).next();
        print(t.status + ' ' + (t.error || ''));")
    case "$STATUS" in
        succeeded*)
            echo "clickhouse_backfill succeeded in $(($(date +%s) - START)) seconds"
            exit 0
            ;;
        failed*|canceled*)
            echo "clickhouse_backfill did not succeed: $STATUS"
            exit 1
            ;;
    esac
    sleep 2
done
