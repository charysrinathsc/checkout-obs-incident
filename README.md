# checkout-obs-incident

Local observability stack (`Grafana` + `Prometheus` + `Loki`) reproducing a multi-pod checkout API tail-latency incident and noisy alerting setup.

## Quick Start

```bash
docker compose up -d --build
```

Wait ~20–30 seconds for the traffic simulator to emit metrics and logs, then open:

- **Grafana:** `http://localhost:3030` (anonymous Admin enabled for local dev — no sign-in required)
- **Prometheus:** `http://localhost:9090`
- **Simulator metrics endpoint:** `http://localhost:8000/metrics`

## What Is Running

- `prometheus` — scrapes `checkout-sim:8000/metrics` every 5 seconds.
- `loki` — ingests structured JSON logs pushed by `checkout-sim`.
- `grafana` — pre-provisioned with Prometheus & Loki data sources, the legacy `Checkout API Overview (Legacy)` dashboard, and a legacy alert rule.
- `checkout-sim` — simulates 3 checkout API pods (`checkout-a`, `checkout-b`, `checkout-c`) plus a periodic background `batch-reconciler` job that saturates the shared DB connection pool every 90 seconds, along with occasional brief single-pod GC spikes and background catalog-cache log chatter.

## On-Demand Scenario Replay

You can replay specific scenarios on demand (default `auto` runs the periodic 90s/150s cycle):

```bash
curl -s "http://localhost:8000/status"
curl -s "http://localhost:8000/trigger?mode=gc_blip&duration=15"       # transient single-pod GC blip
curl -s "http://localhost:8000/trigger?mode=pool_outage&duration=45"   # sustained DB pool saturation
curl -s "http://localhost:8000/trigger?mode=overlap&duration=45"       # overlapping checkout surge + batch reconciler + GC blip
curl -s "http://localhost:8000/trigger?mode=auto"                      # return to automatic cycle
```

## Repository Structure

- `docs/slo-incident-brief.md` — Incident report, SLO definitions, and alerting constraints.
- `provisioning/dashboards/checkout-overview.json` — Existing dashboard with metric aggregation defects.
- `provisioning/alerting/alerts.yml` — Legacy noisy alert rule.
- `sim/app.py` — Traffic, histogram, pool-saturation, and Loki log generator.

## Resetting

```bash
docker compose down -v && docker compose up -d --build
```
