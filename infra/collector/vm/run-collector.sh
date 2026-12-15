#!/usr/bin/env bash
# Starts the collector with the API key read from Key Vault.
# The key lives only in this process's environment - never in a file.
set -euo pipefail

if ! ZTM_API_KEY="$(/opt/ptp/get-secret.sh ztm-api-key)"; then
  echo "Cannot read secret 'ztm-api-key' from Key Vault (not set yet?). systemd will retry." >&2
  exit 1
fi
export ZTM_API_KEY

exec /usr/bin/python3 /opt/ptp/collector.py
