#!/usr/bin/env bash
# Runs in the QoD container of service.yaml: copies the DuckDB file to the local disk, completes the
# bootstrap file, then starts QoD.
set -euo pipefail

# Every start builds a new control plane. A container restarted in place can find the old one.
rm -rf /data/cp /tmp/cp

# The embedded Postgres runs its programs from this folder, so the folder must allow it.
control_plane=/data/cp
mkdir -p "$control_plane"
printf '#!/bin/sh\n' > "$control_plane/probe"
chmod +x "$control_plane/probe"
"$control_plane/probe" 2>/dev/null || control_plane=/tmp/cp
rm -f /data/cp/probe
export QOD_PG_EMBEDDED_DATA_DIR="$control_plane"

# The path bootstrap.yaml gives as dataPath.
cp "/bucket/$DATA_OBJECT" /data/warehouse.duckdb

# A user needs a password. This one is random and shown nowhere, so the token is the only way in.
password="$(openssl rand -hex 32)"
export QOD_BOOTSTRAP_YAML=/tmp/bootstrap.yaml
(umask 077; sed "s/__RANDOM_PASSWORD__/$password/g" /etc/qod/bootstrap.yaml > "$QOD_BOOTSTRAP_YAML")
unset password

exec /usr/bin/tini -- /usr/local/bin/qod-entrypoint
