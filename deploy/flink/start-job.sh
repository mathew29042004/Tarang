#!/usr/bin/env bash
# JobManager entrypoint: start the TARANG job, restoring state when there is any.
#   RESTORE_FROM=s3://...   restore from this savepoint or checkpoint (upgrades, drills)
#   AUTO_RESTORE=0          start empty even if retained checkpoints exist
#   ALLOW_NON_RESTORED=1    allow state for operators the new job no longer has
set -euo pipefail
from="${RESTORE_FROM:-}"
if [[ -z "$from" && "${AUTO_RESTORE:-1}" == "1" ]]; then
  from="$(java -Xmx256m -cp '/opt/flink/lib/*:/opt/flink/usrlib/tarang.jar' io.tarang.stream.LatestCheckpoint \
          s3://tarang-lake/checkpoints "${AUTO_RESTORE_MAX_AGE_H:-168}" 2>/tmp/latest-checkpoint.err || true)"
  if [[ -n "$from" ]]; then
    echo "start-job: resuming from retained checkpoint $from"
  else
    echo "start-job: no retained checkpoint, starting with empty state"
    tail -5 /tmp/latest-checkpoint.err >&2 || true
  fi
fi
args=(standalone-job --job-classname io.tarang.stream.TarangJob)
if [[ -n "$from" ]]; then args+=(--fromSavepoint "$from"); fi
if [[ -n "${ALLOW_NON_RESTORED:-}" ]]; then args+=(--allowNonRestoredState); fi
exec /docker-entrypoint.sh "${args[@]}"
