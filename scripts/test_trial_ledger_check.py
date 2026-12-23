"""The trial ledger check (ADR-023, issue #24), on a real Postgres.

The check is SQL (migration 0008) read by a Grafana alert and a dashboard, so it is tested
as such: every migration is applied as `audit_owner`, events go in as `audit_writer` with the
sink's own INSERT, and the views, the alert's query and the dashboard's queries are read as
`audit_reader`, from the files that production loads.

Needs a throwaway Postgres 17 whose superuser it may use; skipped without it. The CI has one.

    docker run -d --rm --name qp-test-pg --memory 512m -p 127.0.0.1:55432:5432 \\
        -e POSTGRES_PASSWORD=throwaway postgres:17.6
    QP_TEST_PG_DSN=postgresql://postgres:throwaway@127.0.0.1:55432/postgres pytest scripts
    docker rm -f -v qp-test-pg        # -v: its anonymous volume with it

It works in a database of its own, created and dropped here. The audit database cannot be
used by mistake: its superuser is refused over TCP, and no other role there may create one.
"""

import copy
import hashlib
import json
import os
import pathlib
import random
import re
import uuid
from datetime import datetime, timedelta, timezone

import psycopg
import pytest
import yaml
from psycopg import sql
from psycopg.types.json import Jsonb

from audit_sink.store import INSERT_SQL
from qp_common.envelope import parse_envelope

ROOT = pathlib.Path(__file__).resolve().parent.parent
DSN = os.environ.get("QP_TEST_PG_DSN", "")

SERVICE = "quant-modeling-api"
GENESIS = "0" * 64
NOW = datetime.now(timezone.utc)
HOUR = timedelta(hours=1)
FAMILY, OTHER_FAMILY = "a" * 32, "b" * 32


# ── The producer, in miniature ───────────────────────────────────────────────


class Ledger:
    """quant-modeling's ledger as far as the platform can tell: ids, families, statuses and
    a hash chain. `content` stands for all that stays there (script, request, returns).
    """

    def __init__(self) -> None:
        self.rows: list[dict] = []
        self.next_id = 1

    def append(self, family=FAMILY, status="completed", content="", at=None) -> dict:
        row = {
            "trial_id": self.next_id,
            "family_id": family,
            "status": status,
            "content": content or f"run {self.next_id}",
            "at": at or NOW - 10 * HOUR + timedelta(minutes=10 * self.next_id),
        }
        self.next_id += 1
        self.rows.append(row)
        self._link()
        return row

    def rewrite(self, trial_id: int, **fields) -> None:
        """An edit by someone who recomputes the whole chain after it: verify() is happy."""
        self.row(trial_id).update(fields)
        self._link()

    def truncate(self, last: int) -> None:
        self.rows = [r for r in self.rows if r["trial_id"] <= last]

    def row(self, trial_id: int) -> dict:
        return next(r for r in self.rows if r["trial_id"] == trial_id)

    def _link(self) -> None:
        previous = GENESIS
        for r in self.rows:
            r["previous_hash"] = previous
            body = [r[k] for k in ("family_id", "status", "content", "previous_hash")]
            previous = hashlib.sha256(json.dumps(body).encode()).hexdigest()
            r["row_hash"] = previous


class Trail:
    """The audit database, written as the sink does and read as Grafana does."""

    def __init__(self, conn: psycopg.Connection) -> None:
        self._conn = conn
        self._offset = 0

    def _as(self, role: str) -> None:
        self._conn.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(role)))

    def write(self, type_: str, payload: dict, at: datetime, service=SERVICE) -> str:
        self._as("audit_writer")
        self._offset += 1
        event_id = str(uuid.uuid4())
        self._conn.execute(
            INSERT_SQL,
            (
                event_id,
                type_,
                1,
                at,
                None,
                None,
                None,
                Jsonb({"service": service}),
                Jsonb(payload),
                "qm.audit.test.v1",
                0,
                self._offset,
            ),
        )
        return event_id

    def state(self, row: dict, reason="recorded", at=None, service=SERVICE, **extra):
        payload = {
            k: row[k]
            for k in ("trial_id", "family_id", "status", "previous_hash", "row_hash")
        }
        payload["reason"] = reason
        if row["status"] == "failed":
            payload["family_id"] = None  # ADR-023 §3
        if reason == "head":
            payload["first_broken_id"] = None
        payload.update(extra)
        return self.write("backtest.trial", payload, at or row["at"], service)

    def head(self, ledger: Ledger, at=NOW, **extra) -> str:
        return self.state(ledger.rows[-1], "head", at, **extra)

    def run(self, trial_ids, family=FAMILY, at=NOW, **extra) -> str:
        return self.write(
            "backtest.run",
            {"kind": "strategy", "family_id": family, "trial_ids": trial_ids, **extra},
            at,
        )

    def read(self, query: str) -> list[tuple]:
        self._as("audit_reader")
        return self._conn.execute(query).fetchall()

    def clear(self) -> None:
        self._as("audit_owner")
        self._conn.execute("TRUNCATE audit.events")

    def analyze(self) -> None:  # production has autovacuum
        self._as("audit_owner")
        self._conn.execute("ANALYZE audit.events")

    def problems(self) -> list[tuple]:
        return self.read(
            "SELECT problem, trial_id FROM audit.v_trial_ledger_problems ORDER BY 1, 2"
        )

    def evidence(self) -> list[tuple]:
        return self.read(
            "SELECT problem, evidence_at FROM audit.v_trial_ledger_problems ORDER BY 1"
        )

    def alert(self) -> dict[str, int]:
        """What the provisioned alert rule would see: {problem: findings}."""
        rows = self.read(alert_rule()["data"][0]["model"]["rawSql"])
        assert {service for service, _, _ in rows} <= {SERVICE}
        return {problem: findings for _, problem, findings in rows}


def alert_rule() -> dict:
    groups = yaml.safe_load((ROOT / "alerts/rules.yml").read_text())["groups"]
    return next(r for g in groups for r in g["rules"] if r["uid"] == "qp-trial-ledger")


def dashboard_queries() -> dict[str, str]:
    dash = json.loads((ROOT / "grafana/dashboards/trial-ledger.json").read_text())
    return {
        p["title"]: t["rawSql"] for p in dash["panels"] for t in p.get("targets", [])
    }


# ── The database ─────────────────────────────────────────────────────────────


@pytest.fixture(scope="module")
def database():
    if not DSN:
        if os.environ.get("CI"):  # a broken job, not a reason to pass
            pytest.fail("QP_TEST_PG_DSN is not set in the CI")
        pytest.skip("QP_TEST_PG_DSN is not set: needs a throwaway Postgres")
    name = f"qp_test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(DSN, autocommit=True) as admin:
        for role in ("audit_owner", "audit_writer", "audit_reader"):
            if not admin.execute(
                "SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)
            ).fetchone():
                admin.execute(
                    sql.SQL("CREATE ROLE {} NOSUPERUSER").format(sql.Identifier(role))
                )
        admin.execute(
            sql.SQL("CREATE DATABASE {} OWNER audit_owner").format(sql.Identifier(name))
        )
        try:
            with psycopg.connect(DSN, dbname=name, autocommit=True) as conn:
                conn.execute("SET ROLE audit_owner")
                conn.execute("CREATE SCHEMA audit")
                for path in sorted((ROOT / "migrations").glob("*.sql")):
                    with conn.transaction():  # one per file, as scripts/migrate.sh does
                        conn.execute(path.read_text())
                conn.execute("SELECT audit.ensure_partitions(3, 3)")
                yield conn
        finally:
            admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture
def trail(database):
    trail = Trail(database)
    trail.clear()
    return trail


@pytest.fixture
def ledger():
    return Ledger()


def stated(trail: Trail, ledger: Ledger, n: int, skip=()) -> None:
    """n more rows in the ledger, each stated but those in `skip`."""
    for _ in range(n):
        row = ledger.append()
        if row["trial_id"] not in skip:
            trail.state(row)


# ── Silent when there is nothing to say ──────────────────────────────────────


def test_silent_until_the_producer_states_its_first_row(trail):
    # Production on the day of the deployment: runs that cite ledger rows, none stated.
    trail.run([1])
    trail.run([2, 3, 4], kind="validation")
    trail.run([], chosen_trial_id=2, ledger_up_to=4)
    assert trail.problems() == []
    assert trail.alert() == {}
    assert trail.read(dashboard_queries()["Findings the alert counts"]) == [(0,)]


def test_silent_on_an_intact_ledger(trail, ledger):
    completed, failed = ledger.append(), ledger.append(status="failed")
    grid = [ledger.append(OTHER_FAMILY) for _ in range(3)]
    for row in (completed, failed, *grid):
        trail.state(row)
    trail.run([1])
    trail.run([3, 4, 5], OTHER_FAMILY)
    trail.run([], chosen_trial_id=1, ledger_up_to=2)  # a report on a row already held
    trail.run(None, None)  # a run in no family
    trail.head(ledger)
    assert trail.problems() == []


def test_events_may_arrive_in_any_order(trail, ledger):
    # Spool, retries, a sink that catches up: occurred_at and the chain decide, not arrival.
    rows = [ledger.append() for _ in range(6)]
    trail.head(ledger)
    trail.run([4])
    for i in (3, 0, 5, 1, 4, 2):
        trail.state(rows[i])
    assert trail.problems() == []


def test_the_first_row_stated_is_where_the_comparison_starts(trail, ledger):
    # Rows 1 to 4 are older than the change: the producer starts by stating its last row.
    for _ in range(5):
        ledger.append()
    trail.run([3, 4])
    trail.head(ledger, ledger.row(5)["at"] + timedelta(minutes=1))
    stated(trail, ledger, 2)
    trail.run([6])
    assert trail.problems() == []


def test_a_gap_in_the_ids_is_no_finding_when_the_chain_links(trail, ledger):
    # SQLite promises increasing ids, not consecutive ones.
    stated(trail, ledger, 2)
    ledger.next_id = 9
    stated(trail, ledger, 1)
    assert trail.problems() == []


def test_a_head_read_just_before_a_concurrent_run_is_no_finding(trail, ledger):
    stated(trail, ledger, 3)
    trail.state(
        ledger.row(2),
        "head",
        ledger.row(3)["at"] + timedelta(seconds=30),
        first_broken_id=None,
    )
    assert trail.problems() == []


def test_old_partitions_may_go(trail, ledger):
    # Row 2's event was lost and row 2 was sent again months later. Then the retention drops
    # the month of rows 1 to 4: what is left is row 2 (sent late) and rows 5 and 6.
    for _ in range(6):
        ledger.append()
    trail.state(ledger.row(2), "resent", NOW - 5 * HOUR)
    trail.state(ledger.row(5))
    trail.state(ledger.row(6))
    assert trail.problems() == []


def test_two_services_have_two_ledgers(trail, ledger):
    # The other ledger is longer, and its rows are stated between this one's.
    other = Ledger()
    for i in range(1, 9):
        row = other.append(OTHER_FAMILY, content=f"elsewhere {i}")
        trail.state(row, service="another-service")
        if i <= 3:
            trail.state(ledger.append())
    trail.run([2])
    trail.head(ledger)
    assert trail.problems() == []


def test_a_failed_trial_may_state_its_family_or_not(trail, ledger):
    # Not stating it is the contract; stating it is the alternative left to the maintainer.
    trail.state(ledger.append())
    trail.state(ledger.append(status="failed"))
    trail.state(ledger.append(status="failed"), family_id=FAMILY)
    # The choice may change: the last failed row, stated again the new way, is no rewrite.
    trail.head(ledger)
    assert trail.problems() == []
    trail.state({**ledger.append(), "family_id": None})  # a completed one must
    assert trail.problems() == [("malformed_event", 4)]


# ── Each failure is found ────────────────────────────────────────────────────


def test_missing_event_between_two_rows(trail, ledger):
    stated(trail, ledger, 5, skip=(3,))
    assert trail.problems() == [("missing_event", 3)]
    assert trail.alert() == {"missing_event": 1}


def test_a_failed_trial_without_its_event_is_found_too(trail, ledger):
    # No backtest.run exists for it: only the chain can tell.
    stated(trail, ledger, 1)
    ledger.append(status="failed")
    stated(trail, ledger, 1)
    assert trail.problems() == [("missing_event", 2)]


def test_missing_event_of_the_last_row_cited_by_its_run(trail, ledger):
    stated(trail, ledger, 3, skip=(3,))
    trail.run([3])
    assert trail.problems() == [("run_cites_unknown_row", 3)]
    trail.head(ledger)  # the next start of the API states the last row: it heals itself
    assert trail.problems() == []


def test_a_lost_event_sent_again_closes_the_finding(trail, ledger):
    stated(trail, ledger, 5, skip=(2, 3))
    assert trail.problems() == [("missing_event", 2)]
    trail.state(ledger.row(3), "resent", NOW)
    assert trail.problems() == [("missing_event", 2)]
    trail.state(ledger.row(2), "resent", NOW)
    assert trail.problems() == []


def test_a_lost_row_cannot_be_sent_again_with_another_content(trail, ledger):
    # Row 4's previous_hash, stated at the time, commits to row 3 as it was.
    stated(trail, ledger, 5, skip=(3,))
    ledger.rewrite(3, content="a better story")
    trail.state(ledger.row(3), "resent", NOW)
    assert trail.problems() == [("broken_chain", 4)]


def test_missing_rows_at_the_end_of_the_ledger(trail, ledger):
    # The last rows are deleted: nothing in the ledger shows it, its own chain still holds.
    stated(trail, ledger, 10)
    ledger.truncate(6)
    trail.head(ledger)
    assert trail.problems() == [("ledger_shrunk", 7)]
    assert trail.alert() == {"ledger_shrunk": 1}


def test_missing_rows_then_a_new_run(trail, ledger):
    # Before any head: the first run after the deletion gives it away. SQLite kept its
    # sequence, so the new row takes id 6 and links to row 3.
    stated(trail, ledger, 5)
    ledger.truncate(3)
    stated(trail, ledger, 1)
    assert trail.problems() == [("broken_chain", 6)]


def test_missing_rows_whose_ids_are_used_again(trail, ledger):
    stated(trail, ledger, 5)
    ledger.truncate(3)
    ledger.next_id = 4  # the file was rebuilt, the sequence with it
    for i in range(3):
        at = NOW + timedelta(minutes=i)
        trail.state(ledger.append(content=f"instead {i}", at=at))
    # Row 6 follows the second row 5: that one is reported, row 6 is not.
    assert trail.problems() == [("rewritten_row", 4), ("rewritten_row", 5)]


def test_a_ledger_emptied_and_started_again(trail, ledger):
    # Its rows 1 to 56 are older than the change; runs cited them before it.
    for i in (3, 20, 55):
        trail.run([i], at=NOW - 20 * HOUR)
    ledger.next_id = 57
    first = ledger.append()
    trail.state(first, "head", first_broken_id=None)
    new = Ledger()
    trail.state(new.append(content="a clean slate", at=NOW - HOUR))
    trail.run([1])
    trail.head(new)
    # And not one finding per older run.
    assert trail.problems() == [("ledger_shrunk", 2), ("missing_event", 2)]


def test_wrong_family(trail, ledger):
    stated(trail, ledger, 3)
    trail.run([2], OTHER_FAMILY)
    trail.run([3], None)
    assert trail.problems() == [("wrong_family", 2), ("wrong_family", 3)]


def test_wrong_family_of_a_report_on_a_row_already_held(trail, ledger):
    stated(trail, ledger, 3)
    trail.run([], OTHER_FAMILY, chosen_trial_id=1)
    assert trail.problems() == [("wrong_family", 1)]


def test_one_rewrite_is_not_also_a_wrong_family(trail, ledger):
    # The run agrees with one of the two contents: the rewrite is the finding.
    stated(trail, ledger, 2)
    trail.state({**ledger.row(2), "family_id": OTHER_FAMILY}, "resent", NOW)
    trail.run([2], OTHER_FAMILY)
    assert trail.problems() == [("rewritten_row", 2)]


def test_a_run_that_completed_cannot_cite_a_failed_row(trail, ledger):
    trail.state(ledger.append(status="failed"))
    trail.run([1])
    assert trail.problems() == [("wrong_family", 1)]


def test_broken_chain_between_two_rows(trail, ledger):
    stated(trail, ledger, 2)
    row = ledger.append()
    trail.state({**row, "previous_hash": "f" * 64})
    assert trail.problems() == [("broken_chain", 3)]


def test_broken_chain_at_the_first_row(trail, ledger):
    trail.state({**ledger.append(), "previous_hash": "f" * 64})
    assert trail.problems() == [("broken_chain", 1)]


def test_wrong_hash_of_a_row_stated_twice(trail, ledger):
    stated(trail, ledger, 3)
    trail.state({**ledger.row(3), "row_hash": "e" * 64}, "resent", NOW)
    assert trail.problems() == [("rewritten_row", 3)]


def test_wrong_previous_hash_of_a_row_stated_twice(trail, ledger):
    stated(trail, ledger, 3)
    trail.state({**ledger.row(3), "previous_hash": "e" * 64}, "resent", NOW)
    assert trail.problems() == [("rewritten_row", 3)]


def test_an_old_row_rewritten_with_its_whole_chain_recomputed(trail, ledger):
    # The ledger's verify() is satisfied. The last row's hash commits to every row before
    # it, those never stated included, so the daily head is enough.
    ledger.append()
    ledger.append()
    trail.head(ledger, NOW - 5 * HOUR)
    ledger.rewrite(1, content="a better Sharpe ratio")
    trail.head(ledger)
    assert trail.problems() == [("rewritten_row", 2)]


def test_a_row_moved_to_another_family_under_the_same_hash(trail, ledger):
    stated(trail, ledger, 2)
    trail.state({**ledger.row(2), "family_id": OTHER_FAMILY}, "resent", NOW)
    assert trail.problems() == [("rewritten_row", 2)]


@pytest.mark.parametrize("broken_at", [2, 0])
def test_a_ledger_that_does_not_verify_itself(trail, ledger, broken_at):
    # A row edited in place, its hashes left alone: no hash we hold changes, only the
    # ledger can see it. 0 is its answer for a damaged series that no row uses.
    stated(trail, ledger, 3)
    trail.head(ledger, first_broken_id=broken_at)
    assert trail.problems() == [("ledger_altered", broken_at)]


def test_any_statement_may_say_that_the_ledger_is_broken(trail, ledger):
    stated(trail, ledger, 2)
    trail.state(ledger.append(), first_broken_id=1)
    assert trail.problems() == [("ledger_altered", 1)]


@pytest.mark.parametrize(
    "hours, last_request, found",
    [
        (47, None, {}),
        (49, None, {"ledger_silent": 1}),
        (29 * 24, None, {"ledger_silent": 1}),
        # A service name used once, or retired: it does not count for ever.
        (31 * 24, None, {}),
        (31 * 24, 30 * 24, {}),  # it lived a month longer, and is gone since
        # The API still answers requests: it owes a head a day.
        (31 * 24, 1, {"ledger_silent": 1}),
    ],
)
def test_a_ledger_that_stops_stating_itself(trail, ledger, hours, last_request, found):
    # Going quiet stops every new finding, so it is one.
    at = NOW - hours * HOUR
    trail.state(ledger.append(at=at))
    if last_request:
        trail.write("http.access", {"route": "/health"}, NOW - last_request * HOUR)
    trail.write("http.access", {"route": "/health"}, NOW - HOUR, "another-service")
    assert trail.alert() == found


def test_the_evidence_is_dated_by_the_later_of_the_two_rows(trail, ledger):
    stated(trail, ledger, 5, skip=(2, 3))
    assert trail.evidence() == [("missing_event", ledger.row(4)["at"])]
    trail.state(ledger.row(2), "resent", NOW)  # now the gap is after row 2, seen today
    assert trail.evidence() == [("missing_event", NOW)]
    ledger.rewrite(3, content="changed")
    trail.state(ledger.row(3), "resent", NOW + HOUR)
    assert trail.evidence() == [("broken_chain", NOW + HOUR)]


def test_the_evidence_of_a_broken_chain_is_the_row_that_shows_it(trail, ledger):
    stated(trail, ledger, 2)
    row = ledger.append()
    trail.state({**row, "previous_hash": "f" * 64})
    assert trail.evidence() == [("broken_chain", row["at"])]


# ── A repaired ledger closes its finding, a wrong one never does ─────────────

DAY = 24 * HOUR


def test_a_ledger_that_verifies_again(trail, ledger):
    # A damaged page, then the backup: 290 days later nobody should have to mute it.
    trail.state(ledger.append(at=NOW - 60 * DAY))
    trail.head(ledger, NOW - 59 * DAY, first_broken_id=1)
    trail.head(ledger, NOW - 58 * DAY, first_broken_id=0)
    assert trail.problems() == [("ledger_altered", 0), ("ledger_altered", 1)]
    trail.head(ledger)
    assert trail.problems() == []
    trail.head(ledger, NOW + HOUR, first_broken_id=1)  # and it opens again
    assert trail.problems() == [("ledger_altered", 1)]


def test_a_wrong_backup_then_the_right_file(trail, ledger):
    stated(trail, ledger, 5)
    trail.head(ledger, NOW - 3 * HOUR)
    old = dict(ledger.row(3))
    trail.state(old, "head", NOW - 2 * HOUR)
    assert trail.problems() == [("ledger_shrunk", 4)]
    trail.head(ledger, NOW - HOUR)
    assert trail.problems() == []


def test_only_a_head_as_high_as_the_missing_row_closes_a_shrunk_ledger(trail, ledger):
    stated(trail, ledger, 5)
    trail.state(ledger.row(2), "head", NOW - 2 * HOUR)
    trail.state(ledger.row(4), "head", NOW - HOUR)  # another backup, still too old
    trail.state(ledger.row(5), "resent", NOW)  # an event sent again is not the ledger
    # One incident, one finding: the last head is the one that counts.
    assert trail.problems() == [("ledger_shrunk", 5)]


@pytest.mark.parametrize("late", ["clock", "offset"])
@pytest.mark.parametrize("last, broken", [(3, 2), (2, None), (2, 1)])
def test_a_healthy_head_from_before_the_evidence_closes_nothing(
    trail, ledger, last, broken, late
):
    # It waited in the spool, or its clock was ahead: it says nothing of what came next.
    stated(trail, ledger, 3)
    if late == "clock":
        trail.head(ledger, NOW)
    trail.state(ledger.row(last), "head", NOW - HOUR, first_broken_id=broken)
    if late == "offset":
        trail.head(ledger, NOW - 2 * HOUR)
    expected = [("ledger_altered", broken)] if broken else []
    expected += [("ledger_shrunk", last + 1)] if last < 3 else []
    assert trail.problems() == expected


def test_a_late_head_from_the_spool_does_not_hide_a_shrunk_ledger(trail, ledger):
    # Sent last, but dated before row 3: it is not low by the clock, and changes nothing.
    stated(trail, ledger, 3)
    trail.state(ledger.row(2), "head", NOW - HOUR)
    trail.state(ledger.row(2), "head", ledger.row(2)["at"] + timedelta(minutes=1))
    assert trail.problems() == [("ledger_shrunk", 3)]


def test_a_missing_row_dated_ahead_must_come_back_too(trail, ledger):
    # Row 5 was sent before the cut by a clock ahead of time. Row 4 alone repairs nothing.
    stated(trail, ledger, 4)
    trail.state(ledger.append(at=NOW + 5 * HOUR))
    trail.state(ledger.row(3), "head", NOW - 2 * HOUR)
    trail.state(ledger.row(4), "head", NOW - HOUR)
    assert trail.problems() == [("ledger_shrunk", 4)]
    trail.head(ledger, NOW)
    assert trail.problems() == []


@pytest.mark.parametrize("broken", [None, 2])
def test_each_ledger_is_repaired_by_its_own_head(trail, ledger, broken):
    # The other ledger is longer, healthy, and stated before and after this one's evidence.
    other = Ledger()
    for i in range(8):
        row = other.append(content=f"elsewhere {i}", at=NOW - 20 * HOUR)
        trail.state(row, service="another-service")
    stated(trail, ledger, 3)
    trail.state(
        ledger.row(3 if broken else 2), "head", NOW - 2 * HOUR, first_broken_id=broken
    )
    trail.state(other.row(8), "head", NOW - HOUR, "another-service")
    found = ("ledger_altered", 2) if broken else ("ledger_shrunk", 3)
    assert trail.problems() == [found]
    trail.head(ledger)
    assert trail.problems() == []


def test_a_ledger_that_verifies_after_its_chain_was_recomputed(trail, ledger):
    # The edit is hidden from verify(), not from us: a head with another content closes nothing.
    stated(trail, ledger, 3)
    trail.head(ledger, NOW - 2 * HOUR, first_broken_id=2)
    ledger.rewrite(2, content="edited")
    trail.head(ledger)
    assert trail.problems() == [("ledger_altered", 2), ("rewritten_row", 3)]


def test_a_legitimate_restore_that_lost_rows_stays_a_finding(trail, ledger):
    # Three rows are gone for good and their ids are used again. `ledger_shrunk` ends when the
    # ledger has outgrown them; the rows it lost do not, and a person mutes them (decision 9).
    stated(trail, ledger, 6)
    ledger.truncate(3)
    ledger.next_id = 4
    trail.head(ledger, NOW)
    assert trail.problems() == [("ledger_shrunk", 4)]
    for i in range(1, 5):
        trail.state(ledger.append(content=f"new {i}", at=NOW + i * HOUR))
        trail.head(ledger, NOW + i * HOUR)
    assert trail.problems() == [("rewritten_row", i) for i in (4, 5, 6)]


@pytest.mark.parametrize("seed", range(40))
def test_a_wrong_ledger_is_never_silent_and_a_right_one_always_is(trail, seed):
    # Any history of runs, cuts, rewrites, edits in place and restores. After each head: is a
    # row that was stated absent from the ledger or changed in it, or does it not verify?
    draw, ledger, first = random.Random(seed), Ledger(), {}
    saved, broken, at, spoiled = copy.deepcopy(ledger.rows), None, NOW - 9 * HOUR, False
    for step in range(14):
        at += timedelta(minutes=10)
        act = draw.choice("run run run cut rewrite edit save restore restore".split())
        last = ledger.rows[-1]["trial_id"] if ledger.rows else 0
        if act == "run" or not last:
            row = ledger.append(content=f"step {step}", at=at)
            if draw.random() < 0.85:  # else its event is lost
                trail.state(row)
                first.setdefault(row["trial_id"], row["row_hash"])
        elif act == "cut" and last > 1:
            ledger.truncate(draw.randrange(1, last))
            if (
                draw.random() < 0.5
            ):  # the sequence survives a DELETE, not a rebuilt file
                ledger.next_id = ledger.rows[-1]["trial_id"] + 1
        elif act == "rewrite":
            ledger.rewrite(draw.choice(ledger.rows)["trial_id"], content=f"step {step}")
            broken = None
        elif act == "edit":
            broken = draw.choice(ledger.rows)["trial_id"]
        elif act == "save" and broken is None:
            saved = copy.deepcopy(ledger.rows)
        elif act == "restore" and saved:
            ledger.rows, broken = copy.deepcopy(saved), None
            ledger.next_id = saved[-1]["trial_id"] + 1
        if draw.random() < 0.3:
            continue  # no head this time: the next one must tell
        trail.head(ledger, at + timedelta(minutes=6), first_broken_id=broken)
        first.setdefault(ledger.rows[-1]["trial_id"], ledger.rows[-1]["row_hash"])
        now = {r["trial_id"]: r["row_hash"] for r in ledger.rows}
        wrong = broken is not None or any(now.get(i) != h for i, h in first.items())
        found = trail.problems()
        assert found or not wrong, (step, act)
        # What is stated twice differently stays; before that, a right ledger has no finding.
        spoiled = spoiled or any(p not in CLOSED_BY_A_HEAD for p, _ in found)
        assert wrong or spoiled or not found, (step, act, found)


CLOSED_BY_A_HEAD = {"ledger_shrunk", "ledger_altered"}


# ── Wrong clocks ─────────────────────────────────────────────────────────────


def test_a_head_dated_an_hour_ahead_is_no_shrunk_ledger(trail, ledger):
    # Kafka's order says the later rows came after it.
    stated(trail, ledger, 3)
    trail.head(ledger, ledger.row(3)["at"] + HOUR)
    stated(trail, ledger, 3)
    assert trail.problems() == []


def test_a_head_that_waited_in_the_spool_is_no_shrunk_ledger(trail, ledger):
    # The clock says the later rows came after it.
    stated(trail, ledger, 3)
    waited = dict(ledger.row(3))
    stated(trail, ledger, 3)
    at = waited["at"] + timedelta(minutes=1)
    trail.state(waited, "head", at, first_broken_id=None)
    assert trail.problems() == []


def test_the_clock_and_kafkas_order_must_agree_on_the_same_row(trail, ledger):
    # Row 2 was sent before the head, by a clock ahead of time. Row 3 is dated before the head
    # and was sent after it. The other ledger's rows are before it by both. None is a cut.
    for _ in range(3):
        ledger.append()
    at = NOW - 2 * HOUR
    other = Ledger()
    for _ in range(3):
        trail.state(other.append(OTHER_FAMILY, at=at - HOUR), service="another-service")
    trail.state(ledger.row(1), at=at - HOUR)
    trail.state(ledger.row(2), at=at + HOUR)
    trail.state(ledger.row(1), "head", at, first_broken_id=None)
    trail.state(ledger.row(3), at=at - HOUR)
    assert trail.problems() == []


def test_an_event_dated_a_year_ahead_does_not_hide_a_silent_ledger(trail, ledger):
    trail.state(ledger.append(at=NOW - 60 * HOUR))
    trail.state(ledger.row(1), at=NOW + 365 * 24 * HOUR)
    assert trail.problems() == [("ledger_silent", 1)]


# ── Garbage is a finding, not an SQL error that would blind the others ───────


@pytest.mark.parametrize(
    "field, value",
    [
        ("trial_id", "seven"),
        ("trial_id", 0),
        ("trial_id", 1.5),
        ("trial_id", 10**30),
        ("trial_id", None),
        ("family_id", ""),
        ("status", "abandoned"),
        ("reason", "because"),
        ("row_hash", "E" * 64),
        ("row_hash", "e" * 63),
        ("previous_hash", {"a": 1}),
        ("first_broken_id", "none"),
    ],
)
def test_malformed_statement(trail, ledger, field, value):
    trail.state(ledger.append())
    trail.state(ledger.append(), **{field: value})
    assert [p for p, _ in trail.problems()] == ["malformed_event"]
    # It counts for nothing else: the same row, well stated, contradicts nothing.
    trail.state(ledger.row(2), "resent", NOW)
    trail.state(ledger.append())
    assert [p for p, _ in trail.problems()] == ["malformed_event"]


def test_a_head_must_say_whether_the_ledger_verified(trail, ledger):
    row = ledger.append()
    payload = {k: row[k] for k in ("trial_id", "family_id", "status")}
    payload |= {k: row[k] for k in ("previous_hash", "row_hash")}
    trail.write("backtest.trial", {**payload, "reason": "head"}, NOW)
    assert trail.problems() == [("malformed_event", 1)]


def test_garbage_in_a_run_does_not_stop_the_check(trail, ledger):
    stated(trail, ledger, 3, skip=(2,))
    for ids in ("3", {"a": 1}, ["x", None, 1.5, 10**30, -1], 7):
        trail.run(ids, chosen_trial_id="x")
    assert trail.problems() == [("missing_event", 2)]


# ── What Grafana loads ───────────────────────────────────────────────────────


def test_the_alert_holds_while_the_ledger_is_still_wrong(trail, ledger):
    # Row 1 is rewritten and the chain recomputed, 20 days ago. Then one new run, and a head
    # every day: the ledger agrees with itself again, no event brings new evidence, and it is
    # as wrong as before.
    day = 24 * HOUR
    for i in range(3):
        trail.state(ledger.append(at=NOW - 21 * day + i * HOUR))
    ledger.rewrite(1, content="another")
    trail.head(ledger, NOW - 20 * day)
    trail.state(ledger.append(at=NOW - 20 * day + HOUR))
    for days in range(19, -1, -1):
        trail.head(ledger, NOW - days * day)
    assert trail.problems() == [("rewritten_row", 3)]
    assert trail.alert() == {"rewritten_row": 1}


def test_the_alert_holds_after_a_cut_followed_by_a_run(trail, ledger):
    day = 24 * HOUR
    for i in range(5):
        trail.state(ledger.append(at=NOW - 21 * day + i * HOUR))
    ledger.truncate(3)
    trail.state(ledger.append(at=NOW - 20 * day))
    for days in range(19, -1, -1):
        trail.head(ledger, NOW - days * day)
    assert trail.alert() == {"broken_chain": 1}


def test_a_malformed_event_stops_alerting_after_a_week(trail, ledger):
    # No later event can close it, and it is a bug, not a sign of tampering.
    trail.state(ledger.append(), status="abandoned", at=NOW - 8 * 24 * HOUR)
    trail.head(ledger)
    assert trail.problems() == [("malformed_event", 1)]
    assert trail.alert() == {}
    trail.state(ledger.append(), status="abandoned", at=NOW - 6 * 24 * HOUR)
    assert trail.alert() == {"malformed_event": 1}


def test_the_work_grows_with_the_events_and_not_with_their_square(trail):
    # An emptied ledger started again: every head is below hundreds of rows. Counted in rows
    # that the plan reads, joins and throws away, so that a busy machine changes nothing.
    def work(rows: int, heads: int) -> int:
        trail.clear()
        old, new = Ledger(), Ledger()
        for i in range(rows):
            trail.state(old.append(at=NOW - 9 * DAY + timedelta(minutes=i)))
            trail.run([i + 1])
        for i in range(heads):
            at = NOW - 2 * DAY + timedelta(minutes=10 * i)
            if i % 2 == 0:  # so half of the heads repeat a row, half do not
                trail.state(new.append(content=f"new {i}", at=at))
            trail.head(new, at, first_broken_id=1 if i % 3 else None)
        trail.analyze()
        ((plan,),) = trail.read(
            "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) "
            + alert_rule()["data"][0]["model"]["rawSql"]
        )

        def total(node: dict) -> float:
            keys = ("Actual Rows", "Rows Removed by Filter")
            keys += ("Rows Removed by Join Filter", "Rows Removed by Index Recheck")
            own = sum(node.get(k, 0) for k in keys) * node["Actual Loops"]
            return own + sum(total(child) for child in node.get("Plans", []))

        return total(plan[0]["Plan"])

    # Three times the events: three times the work when it is linear, nine when it is not.
    assert work(600, 180) < 4 * work(200, 60)


def test_every_dashboard_query_runs_as_the_reader(trail, ledger):
    for query in dashboard_queries().values():
        trail.read(query)
    row = ledger.append()
    trail.state(row)
    trail.state(ledger.append(status="failed"))
    trail.state(ledger.append())
    run = trail.run([1])
    panels = {title: trail.read(q) for title, q in dashboard_queries().items()}
    assert panels["Rows stated"] == [(3,)]
    assert panels["Failed trials among them"] == [(1,)]
    assert panels["With evidence in the last 7 days"] == [(0,)]
    families = {row[0]: row[1:5] for row in panels["Research families"]}
    assert families == {
        FAMILY: (2, 0, 1, 3),
        "(failed trials, family not stated)": (1, 1, 2, 2),
    }
    # Row 3 completed and no run cites it: shown, and not a finding.
    ((_, trial_id, _),) = panels["Completed rows without a backtest.run event"]
    assert trial_id == 3
    assert trail.read(
        "SELECT run_event_id::text FROM audit.v_trial_ledger_rows WHERE trial_id = 1"
    ) == [(run,)]


def test_the_example_of_the_contract_is_a_statement_the_check_accepts(trail):
    text = (ROOT / "docs/contract.md").read_text()
    blocks = re.findall(r"```json\n(.*?)```", text, re.S)
    (raw,) = [b for b in blocks if '"backtest.trial"' in b]
    env = parse_envelope(raw.encode())
    assert env.username is None
    trail.write(env.type, env.payload, NOW, env.producer["service"])
    assert trail.problems() == []
    assert trail.read("SELECT trial_id FROM audit.v_trial_ledger_rows") == [(1,)]


def test_the_alert_rule_is_quiet_by_construction():
    rule = alert_rule()
    # No row is the query's normal answer; a spooled event has 15 minutes to arrive.
    assert rule["noDataState"] == "OK"
    assert rule["for"] == "15m"
    # Read at the next look, wakes nobody (ADR-021's routing).
    assert rule["labels"]["page"] == "no"
    assert rule["data"][0]["datasourceUid"] == "qm-audit"
    # One instance per ledger and kind of problem. Never per row, family or user (principle 8).
    query = rule["data"][0]["model"]["rawSql"]
    assert re.match(r"SELECT service, problem, count\(\*\) AS value FROM ", query)
    assert query.endswith(" GROUP BY service, problem")


def test_the_topic_is_one_ordered_partition():
    topics = yaml.safe_load((ROOT / "topics/topics.yml").read_text())["topics"]
    (topic,) = [t for t in topics if t["name"] == "qm.audit.trial.v1"]
    assert topic["partitions"] == 1
    assert "`qm.audit.trial.v1`" in (ROOT / "docs/contract.md").read_text()


def test_the_runbook_explains_every_kind_of_problem():
    sql_text = (ROOT / "migrations/0008_trial_ledger_check.sql").read_text()
    kinds = set(re.findall(r"^SELECT (?:\w\.)?service, '(\w+)'", sql_text, re.M))
    table = re.findall(r"^\| `(\w+)` \|", (ROOT / "docs/RUNBOOK.md").read_text(), re.M)
    assert len(kinds) == 9
    assert kinds == set(table) - {"problem"}  # the header
