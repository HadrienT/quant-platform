"""`backtest.promotion` in the audit trail (ADR-024, issue #25).

The events are the examples of docs/contract.md, read from the file: what the contract shows is
what the sink is tested with. The worker and the store are the real ones; only Kafka is fake.

The tests on the database need a throwaway Postgres 17 whose superuser they may use. Without it
they are skipped, except in the CI, which has one: there they fail.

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
import subprocess
import uuid
from datetime import datetime

import psycopg
import pytest
from jsonschema import Draft202012Validator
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
DAY_MS = 24 * 3600 * 1000

# The rules of the contract, written a second time on purpose: its table and its examples are
# compared with these, so that they cannot drift together.
NULL_FIELDS = {  # a case is the `reason` when there is one, else the `outcome`
    "granted": {"reason"},
    "refused": {"reason", "report_sha256"},
    "run_failed": {"report_sha256"},
    "not_promotable": {"trial_id", "up_to", "strategy_fingerprint", "report_sha256"},
}
CASES = list(NULL_FIELDS)

ROW = {"type": ["integer", "null"], "minimum": 1}
DIGEST = {"type": ["string", "null"], "pattern": "^[0-9a-f]{64}$"}
NUMBER = {"type": ["number", "null"]}


def closed(**properties) -> dict:
    return {
        "type": "object",
        "properties": properties,
        "required": list(properties),
        "additionalProperties": False,
    }


PAYLOAD = Draft202012Validator(
    closed(
        outcome={"enum": ["granted", "refused", "not_judged"]},
        reason={"enum": ["run_failed", "not_promotable", None]},
        family_id={"type": "string", "pattern": "^[0-9a-f]{32}$"},
        trial_id=ROW,
        up_to=ROW,
        strategy_fingerprint=DIGEST,
        report_sha256=DIGEST,
        checks={
            "type": "array",
            "items": closed(
                key={"type": "string"},
                kind={"enum": ["criterion", "integrity"]},
                passed={"type": "boolean"},
                value=NUMBER,
                threshold=NUMBER,
            ),
        },
    )
)


# ── The contract ─────────────────────────────────────────────────────────────


def section() -> str:
    _, _, rest = CONTRACT.partition("### `backtest.promotion`")
    return re.split(r"^##+ ", rest, maxsplit=1, flags=re.M)[0]


def blocks(language: str) -> list[str]:
    return re.findall(rf"^```{language}\n(.*?)^```$", section(), re.M | re.S)


def event(case: str, **envelope) -> dict:
    """A new event with the contract's payload for that case."""
    granted, *payloads = [json.loads(b) for b in blocks("json")]
    payload = {p["reason"] or p["outcome"]: p for p in [granted["payload"], *payloads]}[
        case
    ]
    event_id = f"0198f2c4-7b1e-7a3d-9f10-{uuid.uuid4().hex[:12]}"
    return {**granted, "event_id": event_id, "payload": payload, **envelope}


def created_topics(tmp_path: pathlib.Path) -> dict[str, tuple[int, int, str]]:
    """What scripts/topics.sh asks an empty broker to create, with Kafka's two tools replaced
    by scripts that do nothing: it reads topics.yml with its own awk, not as YAML."""
    for tool in ("kafka-topics.sh", "kafka-configs.sh"):
        (tmp_path / tool).write_text("#!/bin/sh\n")
        (tmp_path / tool).chmod(0o755)
    out = subprocess.run(
        ["bash", ROOT / "scripts/topics.sh"],
        env={
            "PATH": os.environ["PATH"],
            "KAFKA_BIN": str(tmp_path),
            "TOPICS_FILE": str(ROOT / "topics/topics.yml"),
        },
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    found = re.findall(
        r"created +(\S+) \(partitions=(\d+) retention.ms=(-?\d+) cleanup.policy=(\w+)\)",
        out,
    )
    return {name: (int(n), int(ms), policy) for name, n, ms, policy in found}


def test_every_topic_of_the_contract_is_created_as_it_says(tmp_path):
    # Kafka creates no topic by itself: a topic that only the contract knows keeps its
    # events in the producer's spool.
    rows = re.findall(
        r"^\| `(qm\.[^`]+)` \| [^|]+ \| (\d+) \| (\d+) [jd] \|", CONTRACT, re.M
    )
    contract = {name: (int(n), int(d) * DAY_MS, "delete") for name, n, d in rows}
    created = created_topics(tmp_path)
    assert contract == {k: v for k, v in created.items() if k.startswith("qm.")}
    assert contract[TOPIC] == (1, 90 * DAY_MS, "delete")


def test_the_table_says_what_is_null_in_each_case():
    [header] = re.findall(r"^\| Field \| Type \| (.*) \|$", section(), re.M)
    assert header.split(" | ") == [f"`{case}`" for case in CASES]
    rows = re.findall(r"^\| `(\w+)`[^|]*\| [^|]+ \| (.*) \|$", section(), re.M)
    table = {name: cells.split(" | ") for name, cells in rows if cells.count("|") == 3}
    assert table.keys() == PAYLOAD.schema["properties"].keys()
    for i, case in enumerate(CASES):
        null = {name for name, cells in table.items() if cells[i].startswith("`null`")}
        assert null == NULL_FIELDS[case], case


@pytest.mark.parametrize("case", CASES)
def test_the_examples_follow_the_rules(case):
    example = event(case)
    payload = example["payload"]
    assert example["username"]
    assert [e.message for e in PAYLOAD.iter_errors(payload)] == []
    assert {name for name, v in payload.items() if v is None} == NULL_FIELDS[case]
    assert (payload["outcome"] == "not_judged") == (payload["reason"] is not None)
    if payload["trial_id"] is not None:
        assert payload["trial_id"] <= payload["up_to"]
    passed = [c["passed"] for c in payload["checks"]]
    verdict = {"granted": [True], "refused": [False, True]}
    assert sorted(set(passed)) == verdict.get(case, [])


# ── The audit database ───────────────────────────────────────────────────────


@pytest.fixture(scope="module")
def database():
    """(name, superuser connection) of an audit database made by the real migrations."""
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


def test_every_case_is_stored_as_it_was_sent(trail):
    sent = [event(case) for case in CASES]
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


@pytest.mark.parametrize("case", CASES)
def test_a_redelivery_is_stored_once_and_a_second_request_is_a_second_row(trail, case):
    first = event(case)
    trail.deliver(first)
    trail.deliver(first)  # read again: the sink died before its Kafka commit
    trail.deliver(first, offset=7)  # sent again: the producer republished its spool
    assert trail.ids() == [first["event_id"]]

    again = event(case, occurred_at="2027-01-04T09:15:02.007Z")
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
    script, other_script = "a" * 64, "b" * 64
    report, other_report = "1" * 64, "2" * 64

    def promoted(at: str, who: str, outcome="granted", digest=report, **envelope):
        e = event("granted", occurred_at=at, username=who, **envelope)
        fields = {"strategy_fingerprint": script, "report_sha256": digest}
        return {**e, "payload": {**e["payload"], **fields, "outcome": outcome}}

    def registered(
        at: str,
        name: str,
        digest=report,
        fingerprint=script,
        type="trading.strategy",
        **payload,
    ):
        body = {"name": name, "fingerprint": fingerprint, "report_sha256": digest}
        payload = {"book_event_type": "strategy.registered", "event": body, **payload}
        e = event("granted", type=type, occurred_at=at)
        return {**e, "username": "operator", "payload": payload}

    trail.deliver(
        promoted("2027-01-04T09:00:00Z", "first"),
        promoted("2027-01-04T10:00:00Z", "last"),
        # Nearer in time, but another report, a refusal (whatever it carries), an event of
        # another type, and a promotion that came after.
        promoted("2027-01-04T11:00:00Z", "other report", digest="3" * 64),
        promoted("2027-01-04T11:00:00Z", "refused", outcome="refused"),
        promoted("2027-01-04T11:00:00Z", "other type", type="backtest.run"),
        promoted("2027-01-06T09:00:00Z", "later"),
        registered("2027-01-05T08:00:00Z", "no promotion", digest=other_report),
        registered("2027-01-05T09:00:00Z", "other script", fingerprint=other_script),
        registered("2027-01-05T10:00:00Z", "promoted"),
        registered("2027-01-06T09:00:00Z", "same instant"),
        # Not registrations.
        registered(
            "2027-01-07T10:00:00Z", "status", book_event_type="strategy.status_changed"
        ),
        registered("2027-01-07T10:00:00Z", "other type", type="trading.book"),
    )
    [query] = blocks("sql")
    at = datetime.fromisoformat
    assert trail.read(query) == [
        (
            at("2027-01-06T09:00:00Z"),
            "same instant",
            script,
            at("2027-01-06T09:00:00Z"),
            "later",
        ),
        (
            at("2027-01-05T10:00:00Z"),
            "promoted",
            script,
            at("2027-01-04T10:00:00Z"),
            "last",
        ),
        (at("2027-01-05T09:00:00Z"), "other script", other_script, None, None),
        (at("2027-01-05T08:00:00Z"), "no promotion", script, None, None),
    ]
