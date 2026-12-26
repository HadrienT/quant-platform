#!/usr/bin/env bash
# Record that a scheduled task has just succeeded, for the alerts qp-backup-late and
# qp-maintenance-late (issue #33). Called by the systemd units, after their work.
#
#   scripts/record_task.sh TASK          e.g. audit-backup
#
# Writes run/textfile/qp_task_<TASK>.prom, which node-exporter serves to Prometheus.
set -euo pipefail
cd "$(dirname "$0")/.."

task="${1:?usage: record_task.sh TASK}"
if [[ ! "$task" =~ ^[a-z][a-z-]*$ ]]; then
  echo "✗ invalid task name: $task" >&2
  exit 1
fi

dir=run/textfile
# node-exporter runs as `nobody`: the directory and the file must be readable by all.
install -d -m 755 "$dir"
# Written aside then renamed: a scrape never sees half a file.
tmp="$(mktemp "$dir/.$task.XXXXXX")"
trap 'rm -f "$tmp"' EXIT
cat >"$tmp" <<EOF
# HELP qp_task_last_success_timestamp_seconds Unix time of the last success of a scheduled task.
# TYPE qp_task_last_success_timestamp_seconds gauge
qp_task_last_success_timestamp_seconds{task="$task"} $(date +%s)
EOF
chmod 644 "$tmp"
mv "$tmp" "$dir/qp_task_$task.prom"
