#!/usr/bin/env bash
# Usage: run_one.sh <label> <worktree> <alert> <enrich> <filter> <consumers>
# Runs tests/throughput once from <worktree>, keeps the stack up long enough to
# read ClickHouse's query log, then takes it down. The image must already be
# tagged boom-astro/boom:tput-<label up to its first _>; DATA_DIR is a directory
# whose data/ holds the throughput alerts; OUT collects each run (default ./runs).
set -uo pipefail
label=$1 root=$2 na=$3 ne=$4 nf=$5 nc=$6
here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$PWD/runs}/$label
mkdir -p "$out"
cd "${DATA_DIR:?set DATA_DIR}" || exit 1
export BOOM_REPO_ROOT=$root CONSUMER_PROCESSES=$nc
export EXTRA_COMPOSE_FILES=$here/no-build.yaml
docker tag "boom-astro/boom:tput-${label%%_*}" boom-astro/boom:latest || exit 1
compose=(docker compose -f "$root/tests/throughput/compose.yaml" -f "$root/tests/throughput/compose.cutouts-mongo.yaml" -f "$EXTRA_COMPOSE_FILES")

start=$(date +%s) since=$(date -u +%Y-%m-%dT%H:%M:%S)
uv run "$root/tests/throughput/run.py" --boom-repo-dir "$root" \
  --n-alert-workers "$na" --n-enrichment-workers "$ne" --n-filter-workers "$nf" \
  --timeout 900 --keep-up --base-enrichment > "$out/run.log" 2>&1
status=$?
echo "run.py exit $status after $(( $(date +%s) - start )) s" | tee -a "$out/run.log"

logs="$root/logs/boom-na=$na-ne=$ne-nf=$nf-gpu=0"
cp -r "$logs" "$out/logs" 2>/dev/null

# The query goes on stdin; the credentials come from the container's environment.
ch() { "${compose[@]}" exec -T clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"' <<< "$1"; }
ch "SYSTEM FLUSH LOGS" >/dev/null 2>&1
ch "
SELECT query_kind AS kind,
       arrayStringConcat(arraySort(tables), ',') AS tbls,
       multiIf(query ILIKE '%FINAL%', 'final', query ILIKE '%LIMIT 1 BY%', 'limit1by', '') AS dedup,
       if(position(query, 'SELECT *') > 0, 'star', 'cols') AS sel,
       if(position(query, 'jd >=') > 0, 'window', '') AS win,
       if(Settings['async_insert'] = '1', 'async', '') AS mode,
       count() AS n,
       round(avg(query_duration_ms), 1) AS avg_ms,
       quantile(0.5)(query_duration_ms) AS p50_ms,
       quantile(0.9)(query_duration_ms) AS p90_ms,
       round(avg(read_rows)) AS avg_read_rows,
       round(avg(written_rows)) AS avg_written_rows,
       round(avg(result_bytes)) AS avg_result_bytes,
       min(event_time) AS first, max(event_time) AS last
FROM system.query_log
WHERE type = 'QueryFinish' AND user = 'boom' AND query_kind IN ('Select', 'Insert')
  AND has(databases, 'boom')
GROUP BY kind, tbls, dedup, sel, win, mode
ORDER BY first
FORMAT PrettyCompactMonoBlock" > "$out/query_log.txt" 2>&1
ch "SELECT normalized_query_hash, any(substring(query, 1, 400)) FROM system.query_log
    WHERE type='QueryFinish' AND user='boom' AND has(databases,'boom') GROUP BY normalized_query_hash
    FORMAT TSV" > "$out/query_samples.tsv" 2>&1
"${compose[@]}" down > /dev/null 2>&1
# The stack's anonymous volumes outlive `down`; remove the ones this run made.
for v in $(docker volume ls -q --filter dangling=true --filter label=com.docker.volume.anonymous); do
  [[ "$(docker volume inspect "$v" --format '{{.CreatedAt}}')" > "$since" ]] && docker volume rm "$v" > /dev/null
done
echo "disk after: $(docker run --rm alpine df -h / | tail -1)" >> "$out/run.log"
grep -h "ingested in\|classified in\|filtered in\|wall time\|exit\|Timeout\|ERROR" "$out/run.log" | tail -7
