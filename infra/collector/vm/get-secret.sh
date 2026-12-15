#!/usr/bin/env bash
# Prints one Key Vault secret using the VM's managed identity - no keys on disk.
# Usage: get-secret.sh <secret-name>
set -euo pipefail
# shellcheck source=/dev/null
source /etc/ptp/config.env

name="${1:?usage: get-secret.sh <secret-name>}"

token="$(curl -sf -H "Metadata: true" \
  "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https%3A%2F%2Fvault.azure.net&client_id=${IDENTITY_CLIENT_ID}" \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])')"

curl -sf -H "Authorization: Bearer ${token}" \
  "https://${KEY_VAULT_NAME}.vault.azure.net/secrets/${name}?api-version=7.4" \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["value"])'
