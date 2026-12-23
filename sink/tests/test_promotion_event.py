"""`backtest.promotion` in the audit trail (ADR-024, issue #25).

The events are the examples of docs/contract.md, read from the file: what the contract shows is
what the sink is tested with. The worker and the store are the real ones; only Kafka is fake.

The tests on the database need a throwaway Postgres 17 whose superuser they may use, and are
skipped without it. The CI has one.

    docker run -d --rm --name qp-test-pg --memory 512m -p 127.0.0.1:55432:5432 \\
        -e POSTGRES_PASSWORD=throwaway postgres:17.6
    QP_TEST_PG_DSN=postgresql://postgres:throwaway@127.0.0.1:55432/postgres pytest sink
    docker rm -f -v qp-test-pg        # -v: its anonymous volume with it

They work in a database of their own, created and dropped here. The audit database cannot be used
by mistake: its superuser is refused over TCP, and no other role there may create one.
"""

import json
import os
import pathlib
import re
import uuid
from datetime import datetime

import psycopg
import pytest
import yaml
from psycopg import sql

from audit_sink.config import Config
from audit_sink.store import Store
from audit_sink.worker import Worker
from qp_common.lifecycle import GracefulStop

from conftest import FakeConsumer, FakeProducer, Journal, msg

ROOT = pathlib.Path(__file__).resolve().parents[2]
CONTRACT = (ROOT / "docs/contract.md").read_text()
DSN = os.environ.get("QP_TEST_PG_DSN", "")

TOPIC = "qm.audit.promotion.v1"
OUTCOMES = ["granted", "refused", "not_judged"]
DAY_MS = 24 * 3600 * 1000


# ── The contract ─────────────────────────────────────────────────────────────


def section() -> str:
    _, _, rest = CONTRACT.partition("### `backtest.promotion`")
    return re.split(r"^##+ ", rest, maxsplit=1, flags=re.M)[0]


def blocks(language: str) -> list[str]:
    return re.findall(rf"^```{language}\n(.*?)^```$", section(), re.M | re.S)


def event(outcome: str, **envelope) -> dict:
    """A new event with the contract's payload for that outcome."""
    granted, *payloads = [json.loads(b) for b in blocks("json")]
    payload = {p["outcome"]: p for p in [granted["payload"], *payloads]}[outcome]
    event_id = f"0198f2c4-7b1e-7a3d-9f10-{uuid.uuid4().hex[:12]}"
    return {**granted, "event_id": event_id, "payload": payload, **envelope}


def test_every_topic_of_the_contract_is_created_as_it_says():
    # Kafka creates no topic by itself: a topic that only the contract knows keeps its
    # events in the producer's spool.
    rows = re.findall(
        r"^\| `(qm\.[^`]+)` \| [^|]+ \| (\d+) \| (\d+) [jd] \|", CONTRACT, re.M
    )
    contract = {name: (int(n), int(days) * DAY_MS) for name, n, days in rows}
    declared = {
        t["name"]: (t["partitions"], t["retention_ms"])
        for t in yaml.safe_load((ROOT / "topics/topics.yml").read_text())["topics"]
        if t["name"].startswith("qm.")
    }
    assert contract == declared
    assert contract[TOPIC] == (1, 90 * DAY_MS)


@pytest.mark.parametrize("outcome", OUTCOMES)
def test_the_examples_say_what_the_table_says(outcome):
    table = re.findall(r"^\| `(\w+)`[^|]*\|[^|]*\|(.*)\|$", section(), re.M)
    cells = {
        name: dict(zip(OUTCOMES, (c.strip() for c in row.split("|"))))
        for name, row in table
    }
    payload = event(outcome)["payload"]
    assert payload.keys() == cells.keys()
    for name, value in payload.items():
        assert (value is None) == cells[name][outcome].startswith("`null`"), name
    passed = [c["passed"] for c in payload["checks"]]
    assert {
        "granted": bool(passed) and all(passed),
        "refused": not all(passed),
        "not_judged": passed == [],
    }[outcome]


# ── The audit database ───────────────────────────────────────────────────────


@pytest.fixture(scope="module")
def database():
    """(name, superuser connection) of an audit database made by the real migrations."""
    if not DSN:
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
                yield name, conn
        finally:
            admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )


class Trail:
    """The sink's worker on that database, as `audit_writer`; read as `audit_reader`."""

    def __init__(self, name: str, conn: psycopg.Connection) -> None:
        self._conn = conn
        self.dead_letters = FakeProducer(Journal())
        self.store = Store(
            {"conninfo": DSN, "dbname": name, "options": "-c role=audit_writer"}
        )
        self._worker = Worker(
            Config(),
            FakeConsumer(Journal()),
            self.dead_letters,
            self.store,
            GracefulStop(),
        )

    def deliver(self, *events: dict, offset: int = 0) -> None:
        self._worker.process_batch(
            [
                msg(offset + i, json.dumps(e).encode(), topic=TOPIC)
                for i, e in enumerate(events)
            ]
        )

    def read(self, query: str) -> list[tuple]:
        self._conn.execute("SET ROLE audit_reader")
        return self._conn.execute(query).fetchall()

    def ids(self) -> list[str]:
        rows = self.read("SELECT event_id::text FROM audit.events ORDER BY src_offset")
        return [event_id for (event_id,) in rows]


@pytest.fixture
def trail(database):
    name, conn = database
    conn.execute("SET ROLE audit_owner")
    conn.execute("TRUNCATE audit.events")
    trail = Trail(name, conn)
    yield trail
    trail.store.close()


def test_every_outcome_is_stored_as_it_was_sent(trail):
    sent = [event(outcome) for outcome in OUTCOMES]
    trail.deliver(*sent)
    stored = trail.read(
        "SELECT event_id::text, type, version, occurred_at, request_id, trace_id, username, "
        "producer, payload, src_topic FROM audit.events ORDER BY src_offset"
    )
    assert stored == [
        (
            e["event_id"],
            "backtest.promotion",
            1,
            datetime.fromisoformat(e["occurred_at"]),
            e["request_id"],
            e["trace_id"],
            e["username"],
            e["producer"],
            e["payload"],
            TOPIC,
        )
        for e in sent
    ]
    assert trail.dead_letters.sent == []


@pytest.mark.parametrize("outcome", OUTCOMES)
def test_a_redelivery_is_stored_once_and_a_second_request_is_a_second_row(
    trail, outcome
):
    first = event(outcome)
    trail.deliver(first)
    trail.deliver(first)  # read again: the sink died before its Kafka commit
    trail.deliver(first, offset=7)  # sent again: the producer republished its spool
    assert trail.ids() == [first["event_id"]]

    again = event(outcome, occurred_at="2027-01-04T09:15:02.007Z")
    assert again["payload"] == first["payload"]
    trail.deliver(again, offset=8)
    assert trail.ids() == [first["event_id"], again["event_id"]]
    assert trail.dead_letters.sent == []  # a duplicate is not an error


@pytest.mark.parametrize(
    "broken, field",
    [
        ({"event_id": "6f1c1f39-27d4-4f6e-9a62-0e1e6c1f4a10"}, b"event_id"),  # a v4
        ({"type": "promotion"}, b"type"),
        ({"outcome": "granted"}, b"outcome"),  # beside the payload, not in it
        ({"payload": None}, b"payload"),
    ],
)
def test_an_event_outside_the_envelope_goes_to_the_dlq_and_not_to_the_trail(
    trail, broken, field
):
    good = event("refused")
    trail.deliver(event("granted") | broken, good)
    assert trail.ids() == [good["event_id"]]
    [(topic, key, _, headers)] = trail.dead_letters.sent
    assert (topic, key) == ("qm.dlq.v1", TOPIC.encode())
    assert field in headers["dlq.error"]


def test_the_payload_is_the_producers_and_is_not_checked_here(trail):
    # A grant without its digest breaks the producer's rule, not the envelope. The trail
    # keeps what was said; quant-modeling's own tests must forbid it (contract §5).
    odd = event("granted")
    odd["payload"] = {**odd["payload"], "report_sha256": None}
    trail.deliver(odd)
    assert trail.ids() == [odd["event_id"]]


def test_the_contracts_query_finds_the_promotion_behind_each_registration(trail):
    def promoted(at: str, who: str, outcome="granted", **payload) -> dict:
        e = event(outcome, occurred_at=at, username=who)
        return {**e, "payload": {**e["payload"], **payload}}

    def registered(at: str, name: str, report: str, fingerprint: str) -> dict:
        body = {"name": name, "fingerprint": fingerprint, "report_sha256": report}
        payload = {"book_event_type": "strategy.registered", "event": body}
        return event("granted", type="trading.strategy", occurred_at=at) | {
            "payload": payload
        }

    script, other_script = "a" * 64, "b" * 64
    report, other_report = "1" * 64, "2" * 64
    grant = {"strategy_fingerprint": script, "report_sha256": report}
    status = registered("2027-01-06T10:00:00Z", "status", report, script)
    status["payload"]["book_event_type"] = "strategy.status_changed"
    trail.deliver(
        promoted("2027-01-04T09:00:00Z", "first", **grant),
        promoted("2027-01-04T10:00:00Z", "last", **grant),
        # Nearer in time, but another report, a refusal (whatever it carries), and a later one.
        promoted("2027-01-04T11:00:00Z", "x", **{**grant, "report_sha256": "3" * 64}),
        promoted("2027-01-04T11:00:00Z", "y", outcome="refused", **grant),
        promoted("2027-01-06T09:00:00Z", "too late", **grant),
        registered("2027-01-05T08:00:00Z", "no promotion", other_report, script),
        registered("2027-01-05T09:00:00Z", "other script", report, other_script),
        registered("2027-01-05T10:00:00Z", "promoted", report, script),
        status,
    )
    [query] = blocks("sql")
    assert [(name, by) for _, name, _, _, by in trail.read(query)] == [
        ("promoted", "last"),
        ("other script", None),
        ("no promotion", None),
    ]
