# Incident Brief: Checkout Tail-Latency Spikes & Alert Fatigue

## Context
Merchants reported intermittent checkout timeouts (`POST /v1/checkout/confirm`) every couple of minutes, yet the existing `Checkout API Overview (Legacy)` dashboard shows healthy CPU (~25%) and healthy p50 latency (~65 ms). Meanwhile, the legacy alert `Legacy: Any Pod p99 > 400ms (Noisy)` pages on-call for brief 10-second single-pod GC pauses.

## Objectives
1. Use Grafana Explore (Prometheus + Loki) to correlate request latency histograms, DB connection pool utilization (`db_pool_in_use`, `db_pool_wait_ms`, `batch_reconciler_active`), and structured logs to prove the real root cause.
2. Fix the broken `Checkout API Overview` dashboard:
   - Replace the statistically invalid `avg(checkout_pod_p99_seconds)` panel with proper histogram aggregation (`histogram_quantile(0.99, sum by (le) (rate(checkout_request_duration_seconds_bucket[1m])))`) plus per-pod breakdown.
   - Add DB pool saturation (`db_pool_in_use / db_pool_max`) and `batch_reconciler_active` correlation panels.
3. Redesign the alert rule in Grafana Alerting so it accurately catches sustained checkout SLO violations without paging on single-pod transient blips.

## Hard Constraints
- **SLO Target:** Aggregate checkout p99 latency must stay `< 400 ms`, and 5xx error rate `< 1%`.
- **Alert Signal-to-Noise:** New alert must trigger on sustained DB-pool saturation episodes while ignoring brief (< 15 s) single-pod GC spikes.
- **No Metric Schema Changes:** Work strictly with the metrics and logs already emitted by `checkout-sim`.

## Deliverables
- Exported updated Grafana dashboard JSON (`checkout-overview-fixed.json`).
- Updated SLO alert rule definition / screenshots verifying preview evaluation.
- Short root-cause & SLO remediation summary.
