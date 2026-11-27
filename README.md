# UDMI Server (Podman + Mosquitto + Optional InfluxDB & Grafana)

A self-contained, Podman-first UDMI server stack.
Run either a lightweight **Mosquitto UDMI MQTT broker** by itself, or enable the **`monitoring` profile** to add **InfluxDB v2**, a **UDMI-to-InfluxDB Python ingestor**, and a pre-provisioned **Grafana** dashboard.

## Architecture

| Service | Profile | Port(s) | Purpose |
|---|---|---|---|
| `mosquitto` | *(default)* | `1883` (MQTT), `9001` (WS) | UDMI MQTT broker with retained `config`/`state` persistence and `$SYS/broker/*` metrics |
| `udmi-web` | *(default)* | `8080` | Live Web Inspector UI showing real-time telemetry, state, and config messages |
| `influxdb` | `monitoring` | `8186` | Time-series database (`udmi` org, `udmi_telemetry` bucket) |
| `udmi-ingestor` | `monitoring` | — | Subscribes to `/devices/+/state`, `/devices/+/events/pointset`, `/devices/+/events/system`, and `$SYS/broker/#` |
| `grafana` | `monitoring` | `3000` | Pre-provisioned **UDMI Server & Devices Overview** dashboard |

## Prerequisites

- **Podman** with `podman compose` (Podman 4.7+ / 5.x) or `podman-compose`.
- On **macOS**, ensure your Podman machine is running:
  ```bash
  podman machine start
  ```

## Quick Start

```bash
cd udmi-server
chmod +x udmi-ctl.sh
```

### 1. Start Mosquitto only (minimal UDMI broker)

```bash
./udmi-ctl.sh up
```

### 2. Start Mosquitto + InfluxDB + Grafana (full monitoring)

```bash
./udmi-ctl.sh up --monitoring
```

Once started:
- **MQTT Broker**: `mqtt://localhost:1883` (WebSockets: `ws://localhost:9001`)
- **Live Web UI**: http://localhost:8080 (real-time telemetry, state & config inspector)
- **Grafana**: http://localhost:3000 (default login: `admin` / `admin`)
- **InfluxDB**: http://localhost:8086 (default login: `admin` / `udmi-admin-password`)

### 3. Test with the built-in device simulator

```bash
./udmi-ctl.sh simulate ESP-1
```

In another terminal, publish a sample retained UDMI `config` message to the device:

```bash
./udmi-ctl.sh pub-config ESP-1 scripts/sample_config.json
```

Watch live MQTT traffic across all devices:

```bash
./udmi-ctl.sh watch
```

## Connecting an ESP8266 Device

In `examples/BasicUdmiDevice/BasicUdmiDevice.ino` (or `SiteModelRefDevice.ino`):
1. Set `MQTT_HOST` to your host machine's LAN IP address (not `localhost`).
2. Set `MQTT_PORT` to `1883` (or whatever `MQTT_PORT` is configured in `.env`).
3. Ensure your ESP8266's `DEVICE_ID` matches the config topic `/devices/<device_id>/config`.

## CLI Reference (`./udmi-ctl.sh`)

| Command | Description |
|---|---|
| `./udmi-ctl.sh up` | Start Mosquitto broker only |
| `./udmi-ctl.sh up --monitoring` | Start Mosquitto + InfluxDB + Ingestor + Grafana |
| `./udmi-ctl.sh down` | Stop all containers |
| `./udmi-ctl.sh down --volumes` | Stop all containers and delete persistent volumes |
| `./udmi-ctl.sh status` | Show container status and endpoints |
| `./udmi-ctl.sh logs [service]` | Tail logs (e.g. `udmi-ingestor`, `mosquitto`) |
| `./udmi-ctl.sh watch [device_id] [reg_id]` | Subscribe to live UDMI traffic (all or scoped by device/registry) |
| `./udmi-ctl.sh pub-config <id> <file> [reg_id]` | Publish retained UDMI config JSON (to `/r/<reg>/d/<id>/config` or `/devices/<id>/config`) |
| `./udmi-ctl.sh simulate [device_id] [reg_id]` | Run a simulated UDMI device (single- or multi-registry) |

## Configuration

Copy `.env.example` to `.env` (done automatically on first run of `udmi-ctl.sh`) to customize ports, InfluxDB org/bucket/token, or Grafana credentials.

---

## Multi-Registry Support

`udmi-server` (both `udmi-web` and `udmi-ingestor` / Grafana) supports **multiple registries** simultaneously alongside legacy single-registry devices:

| Mode | MQTT Topic Prefix | Registry Tag |
|---|---|---|
| **Multi-registry** | `/r/<registry_id>/d/<device_id>/{state,config,events/pointset,events/system}` | `<registry_id>` |
| **Single-registry (legacy)** | `/devices/<device_id>/{state,config,events/pointset,events/system}` | `default` |

### Sample Multi-Registry Layout (`sample-registries/`, BDNS Naming)

The sample registries follow the **BDNS (Building Device Naming Standard)** `<COUNTRY>-<CITY>-<BUILDING>` convention for site/registry IDs and `<TYPE>-<NUM>` (no leading zeros) for device IDs:

```text
sample-registries/
├── UK-LON-LAB1/
│   ├── site_metadata.json
│   ├── cloud_iot_config.json
│   └── devices/ESP-1/metadata.json
└── US-NYC-LAB2/
    ├── site_metadata.json
    ├── cloud_iot_config.json
    └── devices/ESP-2/metadata.json
```

Simulate devices in two separate registries and push config to one of them:

```bash
./udmi-ctl.sh simulate ESP-1 UK-LON-LAB1
./udmi-ctl.sh simulate ESP-2 US-NYC-LAB2
./udmi-ctl.sh pub-config ESP-1 scripts/sample_config.json UK-LON-LAB1
```

On an `esp8266-udmi` device, set `cfg.topic_prefix = "/r/UK-LON-LAB1/d/ESP-1";` in `UdmiConfig` to connect to a specific registry.

---

## UDMI Registry (Site Model)

In UDMI, a **device registry** is defined declaratively as a **site model** directory on disk. Standard UDMI tools read this directory to validate device metadata, generate/push device `config` messages, and register device public keys.

### Sample Registry

This repository includes a ready-to-use sample registry in `sample-registry/`:

```text
sample-registry/
├── site_metadata.json              # Site-wide UDMI version & site name
├── cloud_iot_config.json           # Registry ID, region, and site binding
└── devices/
    └── ESP-1/
        └── metadata.json           # Device location, asset tag, auth_type, and pointset refs
```

### Creating Your Own UDMI Registry

1. **Create the directory layout**:
   ```bash
   mkdir -p my-registry/devices/my-device-01
   ```
2. **Add `site_metadata.json`** at the root of `my-registry/`:
   ```json
   {
     "version": "1.5.7",
     "timestamp": "2026-11-25T00:00:00Z",
     "name": "MY-UDMI-SITE",
     "strict_warnings": true
   }
   ```
3. **Add `cloud_iot_config.json`** at the root of `my-registry/`:
   ```json
   {
     "registry_id": "my-udmi-registry",
     "cloud_region": "us-central1",
     "site_name": "MY-UDMI-SITE",
     "reflect_region": "us-central1"
   }
   ```
4. **Add `devices/<device_id>/metadata.json`** for each device (see `sample-registry/devices/ESP-1/metadata.json` for a complete example with `pointset.points` and `ref` pin mappings).
5. **(Optional) Generate ES256/RS256 device keys** if using JWT authentication over TLS:
   ```bash
   # ES256 keypair (recommended for ESP8266)
   openssl ecparam -genkey -name prime256v1 -noout -out my-registry/devices/my-device-01/ec_private.pem
   openssl ec -in my-registry/devices/my-device-01/ec_private.pem -pubout -out my-registry/devices/my-device-01/ec_public.pem
   ```
   *(Keep `ec_private.pem` on the device only; only `*_public.pem` belongs in the registry.)*

---

## Updating & Validating the Registry with Standard UDMI Tools

The official [Google/faucetsdn UDMI](https://github.com/faucetsdn/udmi) repository provides CLI tools (`bin/registrar`, `bin/validator`, `bin/pubber`) for managing a site model and pushing updates to a broker.

### 1. Install / Build the UDMI Tools

```bash
git clone https://github.com/faucetsdn/udmi.git
cd udmi
bin/build
```

*(Requires Java 17+ and Maven/Gradle as documented in `faucetsdn/udmi`.)*

### 2. Validate & Update the Device Registry (`registrar`)

`registrar` checks every `devices/<id>/metadata.json` against the UDMI JSON schema, syncs device registrations, and publishes generated `config` messages:

- **Against a local Mosquitto broker** (using the `udmi-server` broker on `localhost:1883`):
  ```bash
  # Validate site model locally without cloud credentials:
  ./bin/registrar /path/to/udmi-server/sample-registry -- --local

  # Or target a specific MQTT broker host/port:
  ./bin/registrar /path/to/udmi-server/sample-registry mqtt://localhost:1883
  ```
- **Against a Cloud / PubSub / IoT registry** (using `cloud_iot_config.json` and GCP project ID):
  ```bash
  ./bin/registrar /path/to/udmi-server/sample-registry <gcp-project-id>
  ```
- **Target a single device** (faster iteration when updating one device):
  ```bash
  ./bin/registrar /path/to/udmi-server/sample-registry mqtt://localhost:1883 ESP-1
  ```

### 3. Validate Live Device Messages (`validator`)

`validator` subscribes to device `state` and `events/*` messages and checks them against `metadata.json` and the UDMI schema:

```bash
./bin/validator /path/to/udmi-server/sample-registry mqtt://localhost:1883
```

### 4. Lightweight Local Config Push (No Java Toolchain Required)

If you only want to push a `config` JSON directly to the local Mosquitto broker without installing `faucetsdn/udmi`:

```bash
./udmi-ctl.sh pub-config ESP-1 scripts/sample_config.json
```
