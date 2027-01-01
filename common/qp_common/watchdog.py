"""Two watchdogs that end a stuck consumer, so that Docker starts a fresh one.

`AssignmentWatchdog`: a consumer that holds no partition for too long exits.

Why exit instead of waiting: on 2026-10-20 the broker stalled for a few minutes,
dropped every group member, and both librdkafka consumers (audit-sink, data-quality)
got "Not coordinator", had their partitions revoked, and NEVER rejoined. The process
stayed up and healthy for a month while nothing was consumed (issue #9). The Java
client of the schema registry rejoined at once: the stuck state is client-side.

We do not try to repair librdkafka's state from the outside. A consumer that has been
subscribed but without any assigned partition for `max_unassigned_s` raises
`ConsumerStuck`; the entry point exits non-zero and Docker (`restart: unless-stopped`)
starts a fresh process, which joins the group from scratch. That is safe by
construction: offsets are committed only after processing (ADR-005), so a restart at
any moment re-reads at worst one batch, and the sink's insert is idempotent.

The bound must stay well above a normal rebalance (a few seconds) and the session
timeout (30 s): 120 s by default. It assumes ONE instance per group: a second
instance could legitimately hold zero partitions if there were fewer partitions than
members (not the case: one instance each, 4 to 11 partitions).

`LoopWatchdog`: a loop that no longer turns exits. The first watchdog runs inside the
loop, so it cannot see a loop blocked in a call that never returns. On 2027-01-01 the
broker stalled during a batch: the sink wrote the batch to Postgres, then stopped for
good, most likely inside the synchronous offset commit, which has no timeout. The
process stayed "healthy" while events piled up in Kafka. This watchdog is a thread of
its own. When the loop has not called `beat()` for `max_stalled_s`, it prints the stack
of every thread and ends the process with `os._exit`: an exception raised in another
thread would not interrupt the blocked call. Ending there is as safe as a crash
(ADR-005): at worst one batch is re-read.

Every step that may legitimately last calls `beat()`: each poll, and each retry of a
transient failure, so a long database outage is not a stall. The bound must exceed the
longest single step (a 30 s backoff plus its jitter, then a 30 s producer flush) and a
librdkafka session timeout: 180 s by default.
"""

import faulthandler
import logging
import os
import threading
import time
from collections.abc import Callable

from prometheus_client import Gauge

from .logs import fields

log = logging.getLogger(__name__)

EXIT_STALLED = 4

ASSIGNED = Gauge(
    "qp_consumer_assigned_partitions",
    "Partitions currently assigned to this consumer (0 = not consuming anything)",
)

LAST_LOOP = Gauge(
    "qp_consumer_last_loop_timestamp_seconds",
    "Unix time of the last sign of life of the consume loop",
)


class ConsumerStuck(Exception):
    """Subscribed, but no partition assigned for longer than the allowed bound."""


class AssignmentWatchdog:
    def __init__(
        self, max_unassigned_s: float, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._max = max_unassigned_s
        self._clock = clock
        # Start counting at creation: the very first join is bounded too.
        self._unassigned_since: float | None = clock()

    def check(self, assigned: int) -> None:
        """Call once per poll with the current number of assigned partitions."""
        ASSIGNED.set(assigned)
        now = self._clock()
        if assigned > 0:
            self._unassigned_since = None
            return
        if self._unassigned_since is None:
            self._unassigned_since = now
        elif now - self._unassigned_since > self._max:
            raise ConsumerStuck(
                f"no partition assigned for {now - self._unassigned_since:.0f} s "
                f"(bound {self._max:.0f} s): exiting so the container restarts"
            )


def _end_process() -> None:
    faulthandler.dump_traceback(all_threads=True)  # where the loop is blocked
    os._exit(EXIT_STALLED)


class LoopWatchdog:
    def __init__(
        self,
        max_stalled_s: float,
        clock: Callable[[], float] = time.monotonic,
        on_stall: Callable[[], None] = _end_process,
    ) -> None:
        self._max = max_stalled_s
        self._clock = clock
        self._on_stall = on_stall
        self.beat()

    def beat(self) -> None:
        """Called by the loop: it is alive."""
        self._last = self._clock()
        LAST_LOOP.set_to_current_time()

    def check(self) -> bool:
        """True, after `on_stall`, when the loop has been silent beyond the bound."""
        silent = self._clock() - self._last
        if silent <= self._max:
            return False
        log.error(
            "consume loop stalled: ending the process so the container restarts",
            extra=fields(silent_s=round(silent), bound_s=self._max),
        )
        self._on_stall()
        return True

    def start(self) -> None:
        """Check from a daemon thread, until the process ends."""
        period = min(5.0, self._max / 4)

        def watch() -> None:
            while not self.check():
                time.sleep(period)

        threading.Thread(target=watch, name="loop-watchdog", daemon=True).start()
