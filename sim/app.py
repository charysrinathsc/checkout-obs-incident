import json
import math
import os
import random
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

LOKI_URL = os.environ.get("LOKI_URL", "http://loki:3100/loki/api/v1/push")
PODS = ["checkout-a", "checkout-b", "checkout-c"]
BUCKETS = [0.025, 0.05, 0.1, 0.25, 0.4, 0.75, 1.5, 3.0, 5.0]

lock = threading.Lock()
state = {
    "req_buckets": {p: {b: 0 for b in BUCKETS} for p in PODS},
    "req_inf": {p: 0 for p in PODS},
    "req_sum": {p: 0.0 for p in PODS},
    "req_errors": {p: 0 for p in PODS},
    "pod_fake_p99": {p: 0.12 for p in PODS},
    "pod_cpu": {p: 0.24 for p in PODS},
    "db_pool_in_use": {p: 4 for p in PODS},
    "db_pool_max": 20,
    "db_pool_wait_ms": {p: 2.0 for p in PODS},
    "reconciler_active": 0,
    "reconciler_conns": 0,
}


def push_loki(service: str, pod: str, level: str, payload: dict):
    ts_ns = str(int(time.time() * 1e9))
    body = {
        "streams": [
            {
                "stream": {
                    "service": service,
                    "pod": pod,
                    "level": level,
                    "env": "prod-sim",
                },
                "values": [[ts_ns, json.dumps(payload)]],
            }
        ]
    }
    req = urllib.request.Request(
        LOKI_URL,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=1.5):
            pass
    except Exception:
        pass


def observe_latency(pod: str, val: float):
    for b in BUCKETS:
        if val <= b:
            state["req_buckets"][pod][b] += 1
    state["req_inf"][pod] += 1
    state["req_sum"][pod] += val


def simulator_loop():
    rng = random.Random(42)
    start = time.time()
    tick = 0
    while True:
        tick += 1
        elapsed = time.time() - start
        # Every 90s, batch-reconciler runs for 35s and consumes 16-18 of 20 DB pool slots.
        cycle_pos = elapsed % 90.0
        reconciler_on = 25.0 <= cycle_pos <= 60.0

        # Every 150s, pod checkout-b has a brief 10s GC pause (transient blip that shouldn't page).
        gc_blip = (elapsed % 150.0) >= 135.0 and (elapsed % 150.0) <= 145.0

        with lock:
            state["reconciler_active"] = 1 if reconciler_on else 0
            state["reconciler_conns"] = 17 if reconciler_on else 1

            for pod in PODS:
                # Checkout-a receives 60% of traffic (realistic sticky imbalance)
                n_reqs = 18 if pod == "checkout-a" else 6
                samples = []
                for _ in range(n_reqs):
                    if reconciler_on and rng.random() < 0.28:
                        # Tail spike from waiting on saturated DB pool
                        lat = rng.uniform(0.95, 2.65)
                        if lat > 2.2:
                            state["req_errors"][pod] += 1
                    elif gc_blip and pod == "checkout-b" and rng.random() < 0.35:
                        lat = rng.uniform(0.55, 0.90)
                    else:
                        lat = max(0.015, rng.gauss(0.065, 0.02))
                    observe_latency(pod, lat)
                    samples.append(lat)

                samples.sort()
                p99_idx = max(0, int(math.ceil(0.99 * len(samples))) - 1)
                state["pod_fake_p99"][pod] = round(samples[p99_idx], 4)
                state["pod_cpu"][pod] = round(rng.uniform(0.18, 0.34), 3)
                state["db_pool_in_use"][pod] = (
                    min(20, 17 + rng.randint(1, 3)) if reconciler_on else rng.randint(3, 6)
                )
                state["db_pool_wait_ms"][pod] = (
                    round(rng.uniform(420.0, 1650.0), 1) if reconciler_on else round(rng.uniform(1.0, 4.5), 1)
                )

        if reconciler_on and tick % 2 == 0:
            push_loki(
                "batch-reconciler",
                "reconciler-cron-0",
                "warn",
                {
                    "msg": "holding_long_txn_on_shared_pool",
                    "batch_size": 25000,
                    "pool_checked_out": 17,
                    "pool_max": 20,
                },
            )
            push_loki(
                "checkout-api",
                "checkout-a",
                "error",
                {
                    "msg": "db_pool_acquire_timeout",
                    "route": "POST /v1/checkout/confirm",
                    "wait_ms": int(state["db_pool_wait_ms"]["checkout-a"]),
                    "pool_in_use": 20,
                    "pool_max": 20,
                    "status": 503,
                },
            )
        elif gc_blip and tick % 3 == 0:
            push_loki(
                "checkout-api",
                "checkout-b",
                "warn",
                {
                    "msg": "brief_gc_pause_detected",
                    "pause_ms": 180,
                    "pool_in_use": 4,
                },
            )
        elif tick % 6 == 0:
            push_loki(
                "checkout-api",
                "checkout-a",
                "info",
                {
                    "msg": "checkout_confirmed",
                    "route": "POST /v1/checkout/confirm",
                    "latency_ms": 62,
                    "status": 200,
                },
            )

        time.sleep(2.0)


def render_metrics() -> str:
    lines = [
        "# HELP checkout_request_duration_seconds Checkout HTTP request latency histogram",
        "# TYPE checkout_request_duration_seconds histogram",
    ]
    with lock:
        for pod in PODS:
            for b in BUCKETS:
                lines.append(
                    f'checkout_request_duration_seconds_bucket{{pod="{pod}",route="/v1/checkout/confirm",le="{b}"}} {state["req_buckets"][pod][b]}'
                )
            lines.append(
                f'checkout_request_duration_seconds_bucket{{pod="{pod}",route="/v1/checkout/confirm",le="+Inf"}} {state["req_inf"][pod]}'
            )
            lines.append(
                f'checkout_request_duration_seconds_sum{{pod="{pod}",route="/v1/checkout/confirm"}} {state["req_sum"][pod]:.4f}'
            )
            lines.append(
                f'checkout_request_duration_seconds_count{{pod="{pod}",route="/v1/checkout/confirm"}} {state["req_inf"][pod]}'
            )

        lines.append("# HELP checkout_request_errors_total Total 5xx checkout responses")
        lines.append("# TYPE checkout_request_errors_total counter")
        for pod in PODS:
            lines.append(f'checkout_request_errors_total{{pod="{pod}"}} {state["req_errors"][pod]}')

        lines.append("# HELP checkout_pod_p99_seconds Pre-computed per-pod p99 gauge (unweighted)")
        lines.append("# TYPE checkout_pod_p99_seconds gauge")
        for pod in PODS:
            lines.append(f'checkout_pod_p99_seconds{{pod="{pod}"}} {state["pod_fake_p99"][pod]}')

        lines.append("# HELP checkout_pod_cpu_ratio CPU utilization ratio per pod")
        lines.append("# TYPE checkout_pod_cpu_ratio gauge")
        for pod in PODS:
            lines.append(f'checkout_pod_cpu_ratio{{pod="{pod}"}} {state["pod_cpu"][pod]}')

        lines.append("# HELP db_pool_in_use Active checked-out Postgres pool connections")
        lines.append("# TYPE db_pool_in_use gauge")
        for pod in PODS:
            lines.append(f'db_pool_in_use{{pod="{pod}",pool="checkout_primary"}} {state["db_pool_in_use"][pod]}')

        lines.append("# HELP db_pool_max Configured max connections for checkout_primary pool")
        lines.append("# TYPE db_pool_max gauge")
        lines.append(f'db_pool_max{{pool="checkout_primary"}} {state["db_pool_max"]}')

        lines.append("# HELP db_pool_wait_ms Connection pool acquire wait time in ms")
        lines.append("# TYPE db_pool_wait_ms gauge")
        for pod in PODS:
            lines.append(f'db_pool_wait_ms{{pod="{pod}",pool="checkout_primary"}} {state["db_pool_wait_ms"][pod]}')

        lines.append("# HELP batch_reconciler_active Whether background batch reconciler is running")
        lines.append("# TYPE batch_reconciler_active gauge")
        lines.append(f'batch_reconciler_active{{job="batch-reconciler"}} {state["reconciler_active"]}')

        lines.append("# HELP batch_reconciler_db_connections Connections held by batch reconciler")
        lines.append("# TYPE batch_reconciler_db_connections gauge")
        lines.append(f'batch_reconciler_db_connections{{job="batch-reconciler"}} {state["reconciler_conns"]}')

    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            body = render_metrics().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    t = threading.Thread(target=simulator_loop, daemon=True)
    t.start()
    print("checkout-sim listening on :8000", flush=True)
    HTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
