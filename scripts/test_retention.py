"""Retention by type (ADR-027), on a real Postgres: past the global window, a month keeps the
rows of a longer policy and nothing else.

Same throwaway Postgres as test_trial_ledger_check.py, whose fixtures it uses.
"""

import uuid

import pytest
from psycopg.types.json import Jsonb

from audit_sink.store import INSERT_SQL
from test_trial_ledger_check import database  # noqa: F401  (a fixture)

VISITOR, TRADING = "qm.http.access.v1", "qm.trading.order.v1"


class Audit:
    def __init__(self, conn) -> None:
        self.conn = conn
        self.offset = 0

    def role(self, name: str) -> None:
        self.conn.execute(f"SET ROLE {name}")

    def month(self, ago: int) -> str:
        """The partition of the month `ago` months back, created."""
        self.role("audit_owner")
        name, first, last = self.conn.execute(
            "SELECT audit.partition_name(m::date), m::date, (m + interval '1 month')::date"
            " FROM (SELECT date_trunc('month', now() AT TIME ZONE 'UTC')"
            "       - make_interval(months => %s) AS m) x",
            (ago,),
        ).fetchone()
        self.conn.execute(
            f"CREATE TABLE IF NOT EXISTS audit.{name} PARTITION OF audit.events"
            f" FOR VALUES FROM ('{first} 00:00:00+00') TO ('{last} 00:00:00+00')"
        )
        return name

    def write(self, type_: str, topic: str, ago: int) -> None:
        self.role("audit_writer")
        self.offset += 1
        at = self.conn.execute(
            "SELECT (date_trunc('month', now() AT TIME ZONE 'UTC')"
            " - make_interval(months => %s) + interval '9 days') AT TIME ZONE 'UTC'",
            (ago,),
        ).fetchone()[0]
        self.conn.execute(
            INSERT_SQL,
            (
                str(uuid.uuid4()),
                type_,
                1,
                at,
                None,
                None,
                "alice",
                Jsonb({"service": "test"}),
                Jsonb({"n": self.offset}),
                topic,
                0,
                self.offset,
            ),
        )

    def maintain(self, dry_run: bool = False) -> tuple[list, list]:
        """What scripts/migrate.sh runs, in its order."""
        self.role("audit_owner")
        trimmed = self.conn.execute(
            "SELECT audit.trim_held_partitions(12, %s)", (dry_run,)
        ).fetchone()[0]
        dropped = self.conn.execute(
            "SELECT audit.drop_expired_partitions(12, %s)", (dry_run,)
        ).fetchone()[0]
        return trimmed, dropped

    def types(self, partition: str) -> list[str]:
        self.role("audit_reader")
        rows = self.conn.execute(
            "SELECT type FROM audit.events WHERE tableoid = %s::regclass ORDER BY src_offset",
            (f"audit.{partition}",),
        )
        return [t for (t,) in rows]

    def broken(self) -> list:
        self.role("audit_reader")
        return self.conn.execute(
            "SELECT * FROM audit.verify_chain() WHERE broken_at IS NOT NULL"
        ).fetchall()

    def exists(self, name: str) -> bool:
        return self.conn.execute(
            "SELECT to_regclass(%s) IS NOT NULL", (f"audit.{name}",)
        ).fetchone()[0]


@pytest.fixture
def audit(database):  # noqa: F811
    a = Audit(database)
    a.role("audit_owner")
    a.conn.execute("TRUNCATE audit.events")
    yield a
    a.role("audit_owner")
    a.conn.execute("TRUNCATE audit.events")
    a.conn.execute("SELECT audit.drop_expired_partitions(12, false)")


def test_visitors_leave_after_12_months_and_trading_stays(audit):
    old = audit.month(24)
    for _ in range(3):
        audit.write("http.access", VISITOR, 24)
        audit.write("trading.order", TRADING, 24)
    trimmed, dropped = audit.maintain()
    assert trimmed == [f"{old} (3 rows out, 3 kept)"] and dropped == []
    assert audit.types(old) == ["trading.order"] * 3
    assert audit.maintain() == ([], [])  # nothing left to do


def test_a_month_inside_the_window_is_left_alone(audit):
    recent = audit.month(6)
    audit.write("http.access", VISITOR, 6)
    audit.write("trading.order", TRADING, 6)
    assert audit.maintain() == ([], [])
    assert audit.types(recent) == ["http.access", "trading.order"]


def test_past_60_months_the_partition_is_dropped_whole(audit):
    ancient = audit.month(72)
    audit.write("trading.order", TRADING, 72)
    assert audit.maintain() == ([], [ancient])
    assert not audit.exists(ancient)


def test_a_dry_run_says_what_it_would_do_and_does_nothing(audit):
    old = audit.month(24)
    audit.write("http.access", VISITOR, 24)
    audit.write("trading.order", TRADING, 24)
    assert audit.maintain(dry_run=True)[0] == [f"{old} (1 rows out, 1 kept)"]
    assert audit.types(old) == ["http.access", "trading.order"]


def test_the_hash_chain_holds_across_a_trim_and_later_inserts(audit):
    audit.month(24)
    for ago in (24, 24, 1):
        audit.write("http.access", VISITOR, ago)
        audit.write("trading.order", TRADING, ago)
    audit.maintain()
    assert audit.broken() == []
    audit.write("trading.order", TRADING, 0)
    audit.write("http.access", VISITOR, 0)
    assert audit.broken() == []


def test_a_trimmed_partition_is_still_append_only_and_private(audit):
    old = audit.month(24)
    audit.write("http.access", VISITOR, 24)
    audit.write("trading.order", TRADING, 24)
    audit.maintain()
    audit.role("audit_owner")
    with pytest.raises(Exception, match="append-only"):
        audit.conn.execute(f"DELETE FROM audit.{old}")
    audit.role("audit_writer")
    with pytest.raises(Exception, match="permission denied"):
        audit.conn.execute(f"SELECT 1 FROM audit.{old}")
    with pytest.raises(Exception, match="permission denied"):
        audit.conn.execute("SELECT audit.trim_held_partitions(12, true)")
