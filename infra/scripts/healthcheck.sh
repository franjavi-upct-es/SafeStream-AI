#!/usr/bin/env bash
# infra/scripts/healthcheck.sh
# Host-side summary of the Compose stack: every long-running service must be
# running and healthy, and every one-shot init job must have exited 0.
#
# Usage: infra/scripts/healthcheck.sh   (from the repository root)
# Exit code: 0 when everything is healthy, 1 otherwise.

set -euo pipefail

# One-shot jobs: success means "exited with code 0".
INIT_JOBS=" redpanda-init minio-init db-migrate "

# Images with nothing but their binary: Compose cannot probe them, so ask for
# their readiness from the Grafana container, which shares their network.
declare -A PROBES=(
  [otel-collector]="http://otel-collector:13133/"
  [tempo]="http://tempo:3200/ready"
  [loki]="http://loki:3100/ready"
)

# Loki and Tempo answer 503 for up to a minute after they start.
probe() {
  local attempt
  for attempt in {1..15}; do
    if docker compose exec -T grafana \
      wget -q -O /dev/null "$1" < /dev/null 2> /dev/null; then
      return 0
    fi
    [[ "${attempt}" == 15 ]] || sleep 5
  done
  return 1
}

status=0
rows="$(docker compose ps --all --format '{{.Service}}|{{.State}}|{{.Health}}|{{.ExitCode}}')"

if [[ -z "${rows}" ]]; then
  echo "No Compose services found. Start the stack with: make up" >&2
  exit 1
fi

printf '%-22s %-10s %-10s %s\n' SERVICE STATE HEALTH RESULT
while IFS='|' read -r service state health exit_code; do
  if [[ "${INIT_JOBS}" == *" ${service} "* ]]; then
    if [[ "${state}" == "exited" && "${exit_code}" == "0" ]]; then
      result=ok
    elif [[ "${state}" == "running" ]]; then
      result=pending
      status=1
    else
      result="FAILED (exit ${exit_code})"
      status=1
    fi
  elif [[ -n "${PROBES[${service}]:-}" ]]; then
    if probe "${PROBES[${service}]}"; then
      health=ready
      result=ok
    else
      result=FAILED
      status=1
    fi
  elif [[ "${state}" == "running" && "${health}" == "healthy" ]]; then
    result=ok
  else
    result=FAILED
    status=1
  fi
  printf '%-22s %-10s %-10s %s\n' "${service}" "${state}" "${health:--}" "${result}"
done <<< "${rows}"

exit "${status}"
