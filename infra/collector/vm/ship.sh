#!/usr/bin/env bash
# Hourly: upload closed (*.gz) files to the raw container, then prune local
# copies older than 7 days. Uploads authenticate with the VM's managed identity.
set -euo pipefail
# shellcheck source=/dev/null
source /etc/ptp/config.env

DATA_DIR="/var/lib/ptp/data"
STATE_DIR="/var/lib/ptp/azcopy"

export AZCOPY_AUTO_LOGIN_TYPE=MSI
export AZCOPY_MSI_CLIENT_ID="$IDENTITY_CLIENT_ID"
export AZCOPY_LOG_LOCATION="$STATE_DIR/logs"
export AZCOPY_JOB_PLAN_LOCATION="$STATE_DIR/plans"
mkdir -p "$AZCOPY_LOG_LOCATION" "$AZCOPY_JOB_PLAN_LOCATION"

if [[ ! -d "$DATA_DIR" ]]; then
  echo "No data yet in $DATA_DIR - nothing to upload."
  exit 0
fi

# Only closed hours (*.gz); the current hour's .jsonl is still being written.
azcopy sync "$DATA_DIR" "https://${STORAGE_ACCOUNT}.blob.core.windows.net/${CONTAINER}" \
  --recursive --include-pattern "*.gz" --log-level WARNING

# Uploaded above, so old local copies can go. Remote copies are never deleted.
find "$DATA_DIR" -type f -name '*.jsonl.gz' -mtime +7 -delete
find "$DATA_DIR" -mindepth 2 -type d -empty -delete

# azcopy keeps a log and a job plan per run; keep a week of them.
find "$STATE_DIR" -type f -mtime +7 -delete
