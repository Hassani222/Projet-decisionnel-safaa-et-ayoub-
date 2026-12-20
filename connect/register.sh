#!/usr/bin/env bash
set -euo pipefail

base="http://connect:8083/connectors"
for file in /opt/bikeflow/connect/gbfs-status.json \
            /opt/bikeflow/connect/gbfs-information.json; do
  name="$(jq -r '.name' "$file")"
  if curl -fsS "$base/$name" >/dev/null 2>&1; then
    jq '.config' "$file" | curl -fsS -X PUT "$base/$name/config" \
      -H 'Content-Type: application/json' --data-binary @- >/dev/null
    echo "Updated connector: $name"
  else
    curl -fsS -X POST "$base" -H 'Content-Type: application/json' \
      --data-binary "@$file" >/dev/null
    echo "Created connector: $name"
  fi
done
