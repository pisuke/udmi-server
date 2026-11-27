#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Ensure .env exists
if [[ ! -f .env ]]; then
  cp .env.example .env
  echo "Created .env from .env.example"
fi

# Load .env for status output
set -a
# shellcheck disable=SC1091
source .env
set +a

# Detect podman compose vs podman-compose
detect_compose() {
  if ! command -v podman >/dev/null 2>&1; then
    echo "Error: podman is not installed or not in PATH." >&2
    exit 1
  fi
  if podman compose version >/dev/null 2>&1; then
    COMPOSE_CMD=(podman compose)
    # Avoid leftover Docker Desktop credsStore errors when docker-compose is invoked by podman compose
    local docker_cfg="${DOCKER_CONFIG:-$HOME/.docker}/config.json"
    if [[ -f "$docker_cfg" ]] && grep -q '"credsStore"[[:space:]]*:[[:space:]]*"desktop"' "$docker_cfg" 2>/dev/null; then
      if ! command -v docker-credential-desktop >/dev/null 2>&1; then
        mkdir -p "$SCRIPT_DIR/.docker-empty"
        echo '{}' > "$SCRIPT_DIR/.docker-empty/config.json"
        export DOCKER_CONFIG="$SCRIPT_DIR/.docker-empty"
      fi
    fi
  elif command -v podman-compose >/dev/null 2>&1; then
    COMPOSE_CMD=(podman-compose)
  else
    echo "Error: Neither 'podman compose' nor 'podman-compose' is available." >&2
    exit 1
  fi
}

usage() {
  cat <<EOF
Usage: $(basename "$0") <command> [options]

Commands:
  up [--monitoring]               Start Mosquitto UDMI broker (and optionally InfluxDB + Grafana)
  down [--volumes]                Stop all services (optionally remove persistent volumes)
  restart [--monitoring]          Restart services
  status                          Show container status and service URLs
  logs [service]                  Follow logs (optional: mosquitto, influxdb, udmi-ingestor, grafana)
  watch [device_id] [registry_id]         Subscribe to live UDMI MQTT traffic
  pub-config <device_id> <file> [reg_id]  Publish retained UDMI config JSON
  simulate [device_id] [registry_id]      Run a simulated UDMI device
EOF
}

detect_compose

CMD="${1:-}"
shift || true

case "$CMD" in
  up)
    PROFILE_ARGS=()
    MONITORING=false
    for arg in "$@"; do
      case "$arg" in
        --monitoring|-m)
          PROFILE_ARGS=(--profile monitoring)
          MONITORING=true
          ;;
        *)
          echo "Unknown option: $arg" >&2
          usage
          exit 1
          ;;
      esac
    done
    "${COMPOSE_CMD[@]}" ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"} up -d --build
    echo ""
    echo "UDMI Server started."
    echo "  MQTT Broker:  mqtt://localhost:${MQTT_PORT:-1883} (WebSockets: ${MQTT_WS_PORT:-9001})"
    echo "  Live Web UI:  http://localhost:${WEB_PORT:-8080}"
    if [[ "$MONITORING" == true ]]; then
      echo "  InfluxDB:     http://localhost:${INFLUXDB_PORT:-8086} (org: ${INFLUXDB_ORG:-udmi}, bucket: ${INFLUXDB_BUCKET:-udmi_telemetry})"
      echo "  Grafana:      http://localhost:${GRAFANA_PORT:-3000} (user: ${GRAFANA_ADMIN_USER:-admin})"
    fi
    ;;

  down)
    EXTRA_ARGS=()
    for arg in "$@"; do
      case "$arg" in
        --volumes|-v)
          EXTRA_ARGS+=(-v)
          ;;
        *)
          echo "Unknown option: $arg" >&2
          usage
          exit 1
          ;;
      esac
    done
    "${COMPOSE_CMD[@]}" --profile monitoring down ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
    ;;

  restart)
    "$0" down
    "$0" up "$@"
    ;;

  status)
    "${COMPOSE_CMD[@]}" --profile monitoring ps
    echo ""
    echo "Endpoints:"
    echo "  MQTT Broker:  mqtt://localhost:${MQTT_PORT:-1883}"
    echo "  WebSockets:   ws://localhost:${MQTT_WS_PORT:-9001}"
    echo "  Live Web UI:  http://localhost:${WEB_PORT:-8080}"
    echo "  InfluxDB:     http://localhost:${INFLUXDB_PORT:-8086}"
    echo "  Grafana:      http://localhost:${GRAFANA_PORT:-3000}"
    ;;

  logs)
    "${COMPOSE_CMD[@]}" --profile monitoring logs -f "$@"
    ;;

  watch)
    DEVICE_ID="${1:-}"
    REGISTRY_ID="${2:-}"
    if [[ -n "$REGISTRY_ID" ]]; then
      TOPICS=(-t "/r/${REGISTRY_ID}/d/${DEVICE_ID:-+}/#")
    elif [[ -n "$DEVICE_ID" ]]; then
      TOPICS=(-t "/devices/${DEVICE_ID}/#" -t "/r/+/d/${DEVICE_ID}/#")
    else
      TOPICS=(-t "/devices/#" -t "/r/#")
    fi
    echo "Subscribing to ${TOPICS[*]} (Ctrl+C to stop)..."
    podman exec -it udmi-mosquitto mosquitto_sub -h localhost -p 1883 "${TOPICS[@]}" -v
    ;;

  pub-config)
    DEVICE_ID="${1:-}"
    CONFIG_FILE="${2:-}"
    REGISTRY_ID="${3:-}"
    if [[ -z "$DEVICE_ID" || -z "$CONFIG_FILE" ]]; then
      echo "Usage: $(basename "$0") pub-config <device_id> <config.json> [registry_id]" >&2
      exit 1
    fi
    if [[ ! -f "$CONFIG_FILE" ]]; then
      echo "Error: Config file not found: $CONFIG_FILE" >&2
      exit 1
    fi
    if [[ -n "$REGISTRY_ID" && "$REGISTRY_ID" != "default" ]]; then
      TOPIC="/r/${REGISTRY_ID}/d/${DEVICE_ID}/config"
    else
      TOPIC="/devices/${DEVICE_ID}/config"
    fi
    podman exec -i udmi-mosquitto mosquitto_pub -h localhost -p 1883 -t "$TOPIC" -r -s < "$CONFIG_FILE"
    echo "Published retained config to ${TOPIC}"
    ;;

  simulate)
    DEVICE_ID="${1:-ESP-1}"
    REGISTRY_ID="${2:-}"
    if podman ps --format '{{.Names}}' | grep -q '^udmi-ingestor$'; then
      echo "Running simulated device '${DEVICE_ID}' (registry='${REGISTRY_ID:-default}') using udmi-ingestor container..."
      podman exec -i udmi-ingestor python - "$DEVICE_ID" "$REGISTRY_ID" < scripts/simulate_device.py
    else
      echo "Running simulated device '${DEVICE_ID}' (registry='${REGISTRY_ID:-default}') on host python3..."
      MQTT_HOST=localhost MQTT_PORT="${MQTT_PORT:-1883}" python3 scripts/simulate_device.py "$DEVICE_ID" "$REGISTRY_ID"
    fi
    ;;

  *)
    usage
    exit 1
    ;;
esac
