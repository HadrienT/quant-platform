"""The trial ledger check (ADR-023, issue #24), on a real Postgres.

The check is SQL (migration 0008) read by a Grafana alert and a dashboard, so it is tested
as such: every migration is applied as `audit_owner`, events go in as `audit_writer` with the
sink's own INSERT, and the views, the alert's query and the dashboard's queries are read as
`audit_reader`, from the files that production loads.

Needs a throwaway Postgres 17 whose superuser it may use; skipped without it. The CI has one.

    docker run -d --rm --name qp-test-pg --memory 512m -p 127.0.0.1:55432:5432 \\
        -e POSTGRES_PASSWORD=throwaway postgres:17.6
    QP_TEST_PG_DSN=postgresql://postgres:throwaway@127.0.0.1:55432/postgres pytest scripts

It works in a database of its own, created and dropped here. The audit database cannot be
used by mistake: its superuser is refused over TCP, and no other role there may create one.
"""

import hashlib
import json
import os
import pathlib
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

    def problems(self) -> list[tuple]:
        return self.read(
            "SELECT problem, trial_id FROM audit.v_trial_ledger_problems ORDER BY 1, 2"
        )

    def alert(self) -> dict[str, int]:
        """What the provisioned alert rule would see: {problem: findings}."""
        return dict(self.read(alert_rule()["data"][0]["model"]["rawSql"]))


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
    database.execute("SET ROLE audit_owner")
    database.execute("TRUNCATE audit.events")
    return Trail(database)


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
    assert trail.read(dashboard_queries()["Findings, last 7 days"]) == [(0,)]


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
    other = Ledger()
    stated(trail, ledger, 3)
    trail.state(other.append(content="elsewhere"), service="another-service")
    trail.head(ledger)
    assert trail.problems() == []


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
    trail.state(ledger.append(content="instead", at=NOW))
    assert trail.problems() == [("rewritten_row", 4)]


def test_wrong_family(trail, ledger):
    stated(trail, ledger, 3)
    trail.run([2], OTHER_FAMILY)
    trail.run([3], None)
    assert trail.problems() == [("wrong_family", 2), ("wrong_family", 3)]


def test_wrong_family_of_a_report_on_a_row_already_held(trail, ledger):
    stated(trail, ledger, 3)
    trail.run([], OTHER_FAMILY, chosen_trial_id=1)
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


@pytest.mark.parametrize("hours, found", [(47, {}), (49, {"ledger_silent": 1})])
def test_a_ledger_that_stops_stating_itself(trail, ledger, hours, found):
    # Two daily heads missed. Without it, going quiet would end every other finding.
    trail.state(ledger.append(at=NOW - hours * HOUR))
    assert trail.alert() == found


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


def test_the_alert_ends_a_week_after_the_last_evidence(trail, ledger):
    ledger.append(at=NOW - 200 * HOUR)
    ledger.append(at=NOW - 199 * HOUR)
    ledger.append(at=NOW - 198 * HOUR)
    trail.state(ledger.row(1))
    trail.state(ledger.row(3))
    trail.head(ledger)
    # An incident of more than 7 days ago: off the phone, still on the dashboard.
    assert trail.problems() == [("missing_event", 2)]
    assert trail.alert() == {}


def test_the_alert_holds_while_the_ledger_is_still_wrong(trail, ledger):
    for i in range(3):
        trail.state(ledger.append(at=NOW - (200 - i) * HOUR))
    ledger.rewrite(1, content="another")
    trail.head(ledger, NOW - 190 * HOUR)
    assert "rewritten_row" not in trail.alert()  # found 190 hours ago
    trail.head(ledger)  # today's head says the same: the evidence is fresh
    assert trail.alert() == {"rewritten_row": 1}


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
    assert panels["Findings, all time"] == [(0,)]
    ((family, trials, failed, first, last, _),) = panels["Research families"]
    assert (family, trials, failed, first, last) == (FAMILY, 3, 1, 1, 3)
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
    # One instance per kind of problem. Never per row, family or user (principle 8).
    query = rule["data"][0]["model"]["rawSql"]
    assert re.match(r"SELECT problem, count\(\*\) AS value FROM ", query)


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
