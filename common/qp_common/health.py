"""Container healthcheck: healthy only while the consumer holds partitions and its loop turns.

    python -m qp_common.health <metrics port>

The previous check only fetched /metrics, which answers as long as the process lives:
a consumer stuck outside its group stayed "healthy" for a month (issue #9). This one
reads `qp_consumer_assigned_partitions` (set by the watchdog on every poll) and fails
when it is 0 or missing. A normal rebalance shows 0 for a few seconds; the compose
`retries` absorb it.

That gauge keeps its last value when the loop itself is blocked, which hid the stall of
2027-01-01. So the last sign of life of the loop (`qp_consumer_last_loop_timestamp_seconds`)
must also be recent; the longest legitimate silence is about 70 s (qp_common.watchdog).

Standard library only: it runs inside the consumer images.
"""

import sys
import time
import urllib.request

METRIC = "qp_consumer_assigned_partitions"
LOOP_METRIC = "qp_consumer_last_loop_timestamp_seconds"
MAX_LOOP_AGE_S = 90.0


def read_metric(metrics_text: str, name: str) -> float | None:
    for line in metrics_text.splitlines():
        if line.startswith(name + " ") or line.startswith(name + "{"):
            return float(line.rsplit(" ", 1)[1])
    return None


def problem(metrics_text: str, now: float) -> str | None:
    """Why the consumer is unhealthy, or None."""
    assigned = read_metric(metrics_text, METRIC)
    if not assigned:
        return f"{METRIC} = {assigned}"
    last_loop = read_metric(metrics_text, LOOP_METRIC)
    if last_loop is None:
        return f"{LOOP_METRIC} is missing"
    if now - last_loop > MAX_LOOP_AGE_S:
        return f"the consume loop has been silent for {now - last_loop:.0f} s"
    return None


def main(argv: list[str]) -> int:
    port = int(argv[1])
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as r:
            text = r.read().decode()
    except OSError as exc:
        print(f"unhealthy: metrics endpoint unreachable: {exc}")
        return 1
    why = problem(text, time.time())
    if why:
        print(f"unhealthy: {why}")
        return 1
    print(f"healthy: {read_metric(text, METRIC):.0f} partitions assigned")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
