import json
import math
import os
import random
import threading
import time
import urllib.parse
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
    # On-demand scenario override: ("auto" | "normal" | "gc_blip" | "pool_outage" | "overlap")
    "override_mode": "auto",
    "override_until": 0.0,
}


def push_loki_batch(entries: list[tuple[str, str, str, dict]]):
    if not entries:
        return
    base_ns = int(time.time() * 1e9)
    streams_map: dict[tuple[str, str, str], list[list[str]]] = {}
    for idx, (service, pod, level, payload) in enumerate(entries):
        key = (service, pod, level)
        streams_map.setdefault(key, []).append([str(base_ns + idx * 1000), json.dumps(payload)])
    body = {
        "streams": [
            {
                "stream": {"service": s, "pod": p, "level": lvl, "env": "prod-sim"},
                "values": vals,
            }
            for (s, p, lvl), vals in streams_map.items()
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


def active_scenario(elapsed: float) -> tuple[str, bool, bool, bool]:
    now = time.time()
    with lock:
        mode = state["override_mode"]
        until = state["override_until"]
        if mode != "auto" and until > 0 and now >= until:
            state["override_mode"] = "auto"
            state["override_until"] = 0.0
            mode = "auto"

    if mode == "normal":
        return ("normal", False, False, False)
    if mode == "gc_blip":
        return ("gc_blip", False, True, False)
    if mode == "pool_outage":
        return ("pool_outage", True, False, False)
    if mode == "overlap":
        return ("overlap", True, True, True)

    # Default automatic cycle:
    # - Every 90s, batch-reconciler runs for 35s and saturates DB pool.
    # - Every 150s, checkout-b hits a 10s transient GC blip.
    cycle_pos = elapsed % 90.0
    reconciler_on = 25.0 <= cycle_pos <= 60.0
    gc_blip = 135.0 <= (elapsed % 150.0) <= 145.0
    return ("auto", reconciler_on, gc_blip, False)


def simulator_loop():
    rng = random.Random(42)
    start = time.time()
    tick = 0
    while True:
        tick += 1
        elapsed = time.time() - start
        mode_name, reconciler_on, gc_blip, surge = active_scenario(elapsed)

        log_batch = []
        with lock:
            state["reconciler_active"] = 1 if reconciler_on else 0
            state["reconciler_conns"] = 18 if (reconciler_on and surge) else (17 if reconciler_on else 1)

            for pod in PODS:
                # checkout-a receives 60% of traffic (realistic sticky imbalance)
                base_reqs = 24 if surge else 18
                n_reqs = base_reqs if pod == "checkout-a" else (8 if surge else 6)
                samples = []
                for _ in range(n_reqs):
                    if reconciler_on and rng.random() < (0.38 if surge else 0.28):
                        lat = rng.uniform(0.95, 2.85)
                        if lat > 2.1:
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
                state["pod_cpu"][pod] = round(rng.uniform(0.20, 0.36), 3)
                state["db_pool_in_use"][pod] = (
                    min(20, 18 + rng.randint(1, 2)) if reconciler_on else rng.randint(3, 6)
                )
                state["db_pool_wait_ms"][pod] = (
                    round(rng.uniform(450.0, 1750.0), 1)
                    if reconciler_on
                    else round(rng.uniform(1.0, 4.5), 1)
                )

            wait_a = int(state["db_pool_wait_ms"]["checkout-a"])

        # Background high-volume debug/info chatter makes broad unindexed LogQL scans slower
        for i in range(6):
            log_batch.append(
                (
                    "catalog-cache",
                    f"catalog-{i % 2}",
                    "info",
                    {
                        "msg": "cache_refresh_ok",
                        "sku_count": 4200,
                        "duration_ms": 14 + i,
                        "mode": mode_name,
                    },
                )
            )

        if reconciler_on and tick % 2 == 0:
            log_batch.append(
                (
                    "batch-reconciler",
                    "reconciler-cron-0",
                    "warn",
                    {
                        "msg": "holding_long_txn_on_shared_pool",
                        "batch_size": 25000,
                        "pool_checked_out": 17,
                        "pool_max": 20,
                        "mode": mode_name,
                    },
                )
            )
            log_batch.append(
                (
                    "checkout-api",
                    "checkout-a",
                    "error",
                    {
                        "msg": "db_pool_acquire_timeout",
                        "route": "POST /v1/checkout/confirm",
                        "wait_ms": wait_a,
                        "pool_in_use": 20,
                        "pool_max": 20,
                        "status": 503,
                        "mode": mode_name,
                    },
                )
            )
        if gc_blip and tick % 2 == 0:
            log_batch.append(
                (
                    "checkout-api",
                    "checkout-b",
                    "warn",
                    {
                        "msg": "brief_gc_pause_detected",
                        "pause_ms": 180,
                        "pool_in_use": 4,
                        "mode": mode_name,
                    },
                )
            )
        if not reconciler_on and tick % 4 == 0:
            log_batch.append(
                (
                    "checkout-api",
                    "checkout-a",
                    "info",
                    {
                        "msg": "checkout_confirmed",
                        "route": "POST /v1/checkout/confirm",
                        "latency_ms": 62,
                        "status": 200,
                        "mode": mode_name,
                    },
                )
            )

        push_loki_batch(log_batch)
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
    def _send_json(self, code: int, payload: dict):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/metrics":
            body = render_metrics().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif parsed.path == "/health":
            self._send_json(200, {"status": "ok"})
        elif parsed.path == "/status":
            with lock:
                rem = max(0, int(state["override_until"] - time.time())) if state["override_mode"] != "auto" else 0
                self._send_json(
                    200,
                    {
                        "mode": state["override_mode"],
                        "override_remaining_sec": rem,
                        "reconciler_active": state["reconciler_active"],
                    },
                )
        elif parsed.path == "/trigger":
            qs = urllib.parse.parse_qs(parsed.query)
            mode = qs.get("mode", ["auto"])[0]
            duration = int(qs.get("duration", ["45"])[0])
            if mode not in ("auto", "normal", "gc_blip", "pool_outage", "overlap"):
                self._send_json(
                    400,
                    {"error": "invalid mode", "allowed": ["auto", "normal", "gc_blip", "pool_outage", "overlap"]},
                )
                return
            with lock:
                state["override_mode"] = mode
                state["override_until"] = (time.time() + duration) if mode != "auto" else 0.0
            self._send_json(200, {"mode": mode, "duration_sec": duration if mode != "auto" else 0})
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        self.do_GET()

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    t = threading.Thread(target=simulator_loop, daemon=True)
    t.start()
    print("checkout-sim listening on :8000", flush=True)
    HTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
