# zCDP → OTLP Bridge (with Nginx + OpenTelemetry Collector)

Turn-key stack for ingesting z/OS zCDP JSON-over-HTTP metrics and exporting proper OTLP/HTTP to your backend.

## What’s inside
- **Nginx** (edge, TLS optional) — `nginx/nginx.http.conf` (HTTP only), `nginx/nginx.https.conf` (HTTPS + HTTP).
- **Go bridge** (stateless) — parses `message[]` CSV payloads and maps selected columns to OTLP metrics.
- **OpenTelemetry Collector (contrib image)** — batches/queues and exports to your OTLP/HTTP backend.
- **docker-compose.yml** — wires everything together.
- **bridge-config.yaml** — runtime-tunable allowlist/sum/units/timestamps (hot-reload on `SIGHUP`).
- **sample-metric.json** — a sample payload to try.

## Quick start (HTTP only)
```bash
docker compose up --build -d
curl -s -X POST http://localhost/ingest/metrics   -H 'Content-Type: application/json'   --data @sample-metric.json
```

## Switch to HTTPS (customer-provided certs)
1. Put `tls.crt` and `tls.key` (and optional `client-ca.crt`) into `./nginx/certs/`.
2. Swap Nginx config to HTTPS and reload:
   ```bash
   docker cp nginx/nginx.https.conf zcdp-edge:/etc/nginx/nginx.conf
   docker exec zcdp-edge nginx -s reload
   ```
3. (Optional) enforce mTLS: uncomment the two `ssl_client_*` lines in `nginx.https.conf` and reload.
4. (Optional) force redirect 80→443 later (comment in the file).

## Configure which metrics to export
Edit `bridge/bridge-config.yaml`:
- `allowlist`/`blocklist`: regexes for column names.
- `sum_fields`: regexes treated as monotonic **sums**; everything else is **gauge**.
- `units`: per-column units.
- `row_time_fields`: preferred fields to parse timestamps from each row.
- `row_attributes`: which row fields to attach as labels (keep cardinality sane).
- `limits.max_metrics_per_row`: hard ceiling per row.
- `discovery.enabled`: emits a `zcdp_bridge_seen_columns` gauge showing columns observed.

Reload without rebuild:
```bash
docker kill -s HUP zcdp-otel-bridge
```

## Pointing the Collector to your backend
Set:
```bash
export OTLP_HTTP_ENDPOINT="https://your-otlp-http-backend:4318"
export OTLP_HTTP_HEADERS="Authorization=Bearer <token>"
docker compose up -d
```

## Scaling
Stateless bridge — scale horizontally:
```bash
docker compose up -d --scale bridge=4
```
Nginx load-balances across replicas.

## Notes
- This repo ships metrics ingest only. The `/ingest/logs` endpoint is stubbed; enable later if needed.
- Nginx config includes simple API key/Bearer checks (commented). Enable if you want proxy-side auth.
- For strict corp nets, prefer **mTLS** at Nginx.

Enjoy!
