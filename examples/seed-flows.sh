#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
API_BASE="${DAGFLOW_API_BASE:-http://127.0.0.1:8080/api/v1}"
RESET=0

if [[ "${1:-}" == "--reset" ]]; then
  RESET=1
fi

existing_json="$(curl -sf "${API_BASE}/flows?page=1&page_size=100")"

for file in "${SCRIPT_DIR}"/flows/*.json; do
  [[ -f "${file}" ]] || continue
  name="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["name"])' "${file}")"
  existing_id="$(python3 -c '
import json, sys
data = json.loads(sys.argv[1]).get("data", {})
target = sys.argv[2]
for item in data.get("items") or []:
    if item.get("name") == target:
        print(item.get("id", ""))
        break
' "${existing_json}" "${name}")"

  if [[ -n "${existing_id}" ]]; then
    if [[ "${RESET}" -eq 1 ]]; then
      echo "[seed] deleting existing flow: ${name} (${existing_id})"
      curl -sf -X DELETE "${API_BASE}/flows/${existing_id}" >/dev/null
    else
      echo "[seed] flow already exists, skipping: ${name} (${existing_id})"
      continue
    fi
  fi

  resp="$(curl -sf -X POST "${API_BASE}/flows" -H "Content-Type: application/json" --data-binary @"${file}")"
  flow_id="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1]).get("data",{}).get("flow",{}).get("id",""))' "${resp}")"
  echo "[seed] created flow: ${name} (${flow_id})"
done
