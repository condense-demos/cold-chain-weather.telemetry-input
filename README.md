# cold-chain-weather.telemetry-input

**Condense custom input connector #1: TCP telemetry → Kafka.**

Connects (as a TCP *client*) to a telematics gateway that pushes newline-delimited JSON, validates each
record, stamps lineage metadata (`_meta`) and produces it to a Kafka topic keyed by `vehicleId`.
Reconnects automatically if the gateway drops.

```
telematics gateway (TCP, NDJSON)  ──►  [this connector]  ──►  cw.telemetry.raw
```

## Configuration (environment variables)

| Variable | Default | Purpose |
|---|---|---|
| `HTTP_INGEST` | `true` | Also accept telemetry over HTTP on the connector's HTTP port (`HEALTH_PORT`, default 8080): `POST` newline-delimited JSON or a JSON array to any path with `Authorization: Bearer <TCP_AUTH_TOKEN>`. Use it when only an HTTPS ingress path is available |
| `TCP_MODE` | `client` | `client`: dial out to a gateway at `TCP_HOST`/`TCP_PORT`. `listen`: **expose a TCP port** (`LISTEN_PORT`, default `9100`) and let the telemetry source connect in and push (use this on Condense) |
| `TCP_HOST` / `TCP_PORT` | `localhost` / `9100` | Gateway to connect to (client mode) |
| `LISTEN_PORT` | `$tcpPortNumber`, else `9100` | On Condense, turn on the app's **TCP** toggle: the platform injects the locked variable `tcpPortNumber` and the connector listens on it. Locally, `LISTEN_PORT` overrides it. |
| `TOPIC_TELEMETRY` | `cw.telemetry.raw` | Output topic |
| `TCP_AUTH_TOKEN` | – | Sent as the first line `AUTH <token>` if the gateway requires it |
| `FLUSH_MS` | `250` | Micro-batch interval for producing |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated brokers |
| `KAFKA_SSL`, `KAFKA_SASL_MECHANISM`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` | – | Secured clusters (`plain`, `scram-sha-256`, `scram-sha-512`) |
| `KAFKA_AUTO_CREATE_TOPICS` | `false` | Local/dev only; Condense provisions topics |
| `HEALTH_PORT` | `8080` | `GET /` returns status + counters |

## Input / output

Input line (one per vehicle per tick): `{"vehicleId","ts","lat","lon","speedKmh","headingDeg","cargoTempC","doorOpen","fuelPct"}`.
Records missing `vehicleId`, `lat`, `lon`, `speedKmh` or `ts` are counted as `rejected` and dropped.
See the contract in [cold-chain-weather.docs/docs/DATA_CONTRACTS.md](../cold-chain-weather.docs/docs/DATA_CONTRACTS.md).

## Run

```bash
npm install
TCP_HOST=localhost TCP_PORT=9100 KAFKA_BROKERS=localhost:19092 KAFKA_AUTO_CREATE_TOPICS=true npm start
docker build -t cw-telemetry-input .
```

Versioning: the `version` in `package.json` is written into every record's `_meta.version`. Bump it, tag the release (`git tag v1.0.1`), redeploy.
