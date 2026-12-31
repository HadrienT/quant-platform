# Contrat producteur ↔ plateforme

Ce document est **canonique dans `quant-platform`**. Toute modification passe par
un ADR ([`../blueprint/decisions.md`](../blueprint/decisions.md)) et par une issue
dans chacun des dépôts concernés. Le producteur actuel est `quant-modeling`
(`api/app/audit/`) ; la conception côté producteur est dans son
`blueprint/wp/18-observability.md`. Second producer: `quant-trading`
(`src/quant_trading/audit/`, transactional outbox; ADR-020).

Le contrat tient en trois choses : **l'enveloppe**, les **topics**, et les
**rôles de base de données**. Les **payloads** appartiennent au producteur ; l'enveloppe a un JSON Schema
exécutable : [`common/qp_common/envelope.schema.json`](../common/qp_common/envelope.schema.json).

## 1. Enveloppe (commune à tous les événements)

```json
{
  "event_id":    "0198f2c4-7b1e-7a3d-9f10-2a6c5e8d4b71",
  "type":        "pricing.valuation",
  "version":     1,
  "occurred_at": "2026-09-19T17:03:11.482Z",
  "request_id":  "req_01J8ZK3V9Q",
  "trace_id":    "4bf92f3577b34da6a3ce929d0e0e4736",
  "username":    "hadrien",
  "producer":    { "service": "quant-modeling-api", "git_sha": "6e251ca", "lib_build": "a13f09c" },
  "payload":     { }
}
```

| Champ | Règle |
|---|---|
| `event_id` | **UUID v7**, unique. Clé d'idempotence du puits : c'est ce qui transforme *at-least-once* en effet unique |
| `type` | `<domaine>.<sujet>`, ex. `pricing.valuation`, `auth.login_failed`, `data.fallback` |
| `version` | version du **schéma du payload** (pas de l'enveloppe) |
| `occurred_at` | horodatage UTC de l'événement, **posé par le producteur** (pas par le sink) ; sert à la partition mensuelle |
| `request_id` / `trace_id` | relient l'événement à la requête HTTP et à la trace OpenTelemetry |
| `username` | `null` pour l'anonyme. `quant-trading`: the operator when a person acts (manual order, kill switch, drill), `null` when the service acts alone; its `request_id` and `trace_id` are `null` (ADR-020) |
| `producer` | qui a émis, avec quel build : indispensable au *replay*. **Declared, not verified**: Kafka authenticates nobody (ADR-025) |
| `payload` | modèle typé du producteur ; **jamais** de mot de passe, jeton, en-tête `Authorization` |

**Aucune adresse IP en clair.** Le producteur émet `HMAC-SHA256(secret, ip)`.
La même IP donne le même hachage (détection de rafales), l'adresse n'est pas
récupérable depuis l'audit.

## 2. Topics

Convention : `qm.<domaine>.<sujet>.v<N>`. `qm` is the platform's namespace, shared by every
producer; a domain belongs to one producer, and `producer.service` says who emitted (ADR-020). Un topic par sujet (un sujet = un
schéma + une rétention). Définis **en code** dans `topics/topics.yml`, créés de
façon idempotente par `scripts/`.

| Topic | Clé | Partitions | Rétention Kafka | Contenu |
|---|---|---|---|---|
| `qm.audit.valuation.v1` | `username` (ou `anon:<hash ip>`) | 3 | 90 j | une valorisation complète |
| `qm.audit.auth.v1` | `username` (ou `anon:<hash ip>`) | 3 | 90 j | `login_ok`, `login_failed`, `register`, `rate_limited`, `token_invalid` |
| `qm.audit.xva.v1` | `username` (or `anon:<ip hash>`) | 3 | 90 d | `xva.valuation`: one xVA run, enough to replay it (ADR-019) |
| `qm.audit.backtest.v1` | `username` (or `anon:<ip hash>`) | 3 | 90 d | `backtest.run`: one backtest run (ADR-019) |
| `qm.audit.frtb.v1` | `username` (or `anon:<ip hash>`) | 3 | 90 d | `frtb.capital`: one market risk capital of a trial portfolio under five rule sets, enough to replay it (ADR-026) |
| `qm.audit.trial.v1` | `producer.service` | 1 | 90 d | `backtest.trial`: one row of the trial ledger, failed trials included, and its last row again every day (§7, ADR-023, emitted since 2026-12-24) |
| `qm.audit.admin.v1` | `username` | 1 | 90 d | `admin.site_pages`: an admin action on the site pages (ADR-019) |
| `qm.audit.promotion.v1` | `username` | 1 | 90 d | `backtest.promotion`: a strategy's promotion to quant-trading, granted or refused (below, ADR-024, emitted since 2026-12-24) |
| `qm.trading.decision.v1` | account | 3 | 90 d | `trading.decision`: a strategy decision, its inputs and wheel builds (ADR-020) |
| `qm.trading.order.v1` | account | 3 | 90 d | `trading.order`: each order state change, with the client order id |
| `qm.trading.execution.v1` | account | 3 | 90 d | `trading.execution`: each execution, correction (bust) and commission |
| `qm.trading.reconciliation.v1` | account | 3 | 90 d | `trading.reconciliation`: each reconciliation, clean or with its breaks |
| `qm.trading.risk.v1` | account | 3 | 90 d | `trading.risk`: a refused pre-trade verdict, a limit change |
| `qm.trading.kill_switch.v1` | account | 3 | 90 d | `trading.kill_switch`: trigger and re-arm, with the reason |
| `qm.trading.book.v1` | account | 3 | 90 d | `trading.book`: cash flow, variation margin, expiry, exercise, assignment, adjustment |
| `qm.trading.alert.v1` | account | 3 | 90 d | `trading.alert`: an operating alert, real or drill (`payload.event.drill`) |
| `qm.trading.strategy.v1` | account | 3 | 90 d | `trading.strategy`: the strategy registry, `strategy.registered` or `strategy.status_changed` (`paper` \| `suspended`), keyed by the quant-backtest fingerprint (ADR-022) |
| `qm.dataquality.fallback.v1` | `kind` | 1 | 90 j | un repli ou une donnée périmée / proxifiée |
| `qm.http.access.v1` | `route` | 3 | 14 j | une requête HTTP (volumineux, faible valeur d'audit) |
| `qm.assistant.chat.v1` | `username` | 1 | 30 j | latence, script valide ou non ; **pas le contenu** par défaut |
| `qm.dlq.v1` | `source_topic` | 1 | 30 j | messages rejetés par un consommateur |

**Pourquoi la clé est `username` et pas `request_id`.** L'ordre qui compte pour
l'audit est celui des actions d'un même utilisateur (échecs en rafale, puis
succès). Kafka ne garantit l'ordre que **dans une partition** ; même clé → même
partition.

**Pourquoi 3 partitions sur certains topics et 1 sur d'autres.** Le volume ne le
justifie pas : c'est pour apprendre (ordre par clé, répartition entre
consommateurs d'un groupe, rééquilibrage vs ordre total).

**Messages rejetés (`qm.dlq.v1`).** Le consommateur qui rejette un message le
republie tel quel, avec en-têtes : `dlq.source.topic`, `dlq.source.partition`,
`dlq.source.offset`, `dlq.error`, `dlq.consumer.group`.

**Kafka n'est pas l'archive.** Rétention de 90 j : assez pour rejouer et
reconstruire. La source de vérité durable est la base d'audit.

### `backtest.promotion` (ADR-024, emitted since 2026-12-24)

`quant-modeling` checks a strategy, then hands out the package that `quant-trading` registers
(quant-modeling ADR-012). A request leaves one event, whatever its outcome, once the family is
known to be the account's and to hold the trial.

The payload belongs to `quant-modeling` (`api/app/audit/payloads.py`). The platform stores it
and checks none of its fields. This section fixes only what a reader who joins the events of the
two producers relies on.

```json
{
  "event_id":    "0198f2c4-7b1e-7a3d-9f10-2a6c5e8d4b71",
  "type":        "backtest.promotion",
  "version":     1,
  "occurred_at": "2027-01-04T09:12:45.120Z",
  "request_id":  "req_01J8ZK3V9Q",
  "trace_id":    "4bf92f3577b34da6a3ce929d0e0e4736",
  "username":    "hadrien",
  "producer":    { "service": "quant-modeling-api", "git_sha": "6e251ca", "lib_build": "a13f09c" },
  "payload": {
    "outcome":              "granted",
    "reason":               null,
    "family_id":            "5f0c1d6e8a4b4c0f9d2e7b3a1c6d8e90",
    "trial_id":             41,
    "up_to":                53,
    "strategy_fingerprint": "2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae",
    "report_sha256":        "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    "checks": [
      { "key": "deflated_sharpe_ratio", "kind": "criterion", "passed": true, "value": 0.9731, "threshold": 0.95 },
      { "key": "probability_of_backtest_overfitting", "kind": "criterion", "passed": true, "value": 0.0312, "threshold": 0.05 },
      { "key": "minimum_track_record_length", "kind": "criterion", "passed": true, "value": 2.41, "threshold": 9.98 },
      { "key": "every_trial_counted", "kind": "integrity", "passed": true, "value": 0.0, "threshold": 0.0 },
      { "key": "reproduced", "kind": "integrity", "passed": true, "value": null, "threshold": null },
      { "key": "engine_build", "kind": "integrity", "passed": true, "value": null, "threshold": null },
      { "key": "script", "kind": "integrity", "passed": true, "value": null, "threshold": null }
    ]
  }
}
```

The payload of a refusal (two of its seven checks shown), then the two cases without a verdict:

```json
{
  "outcome":              "refused",
  "reason":               null,
  "family_id":            "5f0c1d6e8a4b4c0f9d2e7b3a1c6d8e90",
  "trial_id":             41,
  "up_to":                53,
  "strategy_fingerprint": "2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae",
  "report_sha256":        null,
  "checks": [
    { "key": "deflated_sharpe_ratio", "kind": "criterion", "passed": true, "value": 0.9731, "threshold": 0.95 },
    { "key": "probability_of_backtest_overfitting", "kind": "criterion", "passed": false, "value": 0.58, "threshold": 0.05 }
  ]
}
```

```json
{
  "outcome":              "not_judged",
  "reason":               "run_failed",
  "family_id":            "5f0c1d6e8a4b4c0f9d2e7b3a1c6d8e90",
  "trial_id":             41,
  "up_to":                53,
  "strategy_fingerprint": "2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae",
  "report_sha256":        null,
  "checks":               []
}
```

```json
{
  "outcome":              "not_judged",
  "reason":               "not_promotable",
  "family_id":            "5f0c1d6e8a4b4c0f9d2e7b3a1c6d8e90",
  "trial_id":             null,
  "up_to":                null,
  "strategy_fingerprint": null,
  "report_sha256":        null,
  "checks":               []
}
```

| `outcome` | Meaning |
|---|---|
| `granted` | every check passed and a package was built. Not that anyone received it. Downloading it again from the page is not a request, and leaves no event |
| `refused` | the checks ran, and one at least failed |
| `not_judged` | no verdict was reached. `run_failed`: the report could not be run again (market data missing, an engine's error). `not_promotable`: the row is not one that can be promoted (a run of another kind, such as a grid's column; a failed run; an `up_to` that is not a row of the family, or comes before the trial; a recorded request that today's code no longer accepts) |

| Field | Type | `granted` | `refused` | `run_failed` | `not_promotable` |
|---|---|---|---|---|---|
| `outcome` | string | set | set | set | set |
| `reason` | string | `null` | `null`: see `checks` | set | set |
| `family_id` | string | set | set | set | set |
| `trial_id`: the ledger row promoted | integer | set | set | set | `null` |
| `up_to`: the last ledger row the report counted | integer | set | set | set | `null` |
| `strategy_fingerprint` | string, 64 hex digits | set | set | set | `null` |
| `report_sha256`: the package's field of that name | string, 64 hex digits | set | `null`: no package | `null` | `null` |
| `checks`: `key`, `kind`, `passed`, `value`, `threshold` | list | every check | every check | empty | empty |

- **`value` and `threshold` are `null`** when a check compares no number, `value` also when the
  engine could not compute it. A new check is a new element of the list, not a new version.
- **One event per request.** The same event sent again (spool, Kafka) keeps its `event_id` and its
  `occurred_at`, and is stored once. The same report promoted twice is two requests: two events,
  with the same `report_sha256`.
- **No event** for a request that stops before the family is known to be the account's and to hold the
  trial: no account, invalid parameters, a family or a trial this account does not hold, an engine
  without reports. The HTTP status does not tell: 422 answers both an invalid parameter, before
  anyone checks whose family it is, and a request that is `not_judged`.
- **`username` is the account that asked**, never `null`.
- **`up_to` can be a failed run**, in a refusal as in a grant. A grant even requires the family's last
  row, whatever became of it, since the report must have counted every row. `backtest.run` already
  carries that number for a report on an earlier trial, as `ledger_up_to`, beside the same username and
  family (ADR-024 §6, a choice left to the maintainer).
  The name here is the one of the package, of the route and of the report.
- **Left out on purpose**: the script, the family's name and question, the tickers, the sentence
  that explains each check, the hashed IP, and the ledger's `owner` key.
- **`quant-trading`'s side** is `trading.strategy`, `strategy.registered` (ADR-022). `report_sha256`
  is the same field in both events, and `strategy_fingerprint` is its `event.fingerprint`. The
  fingerprint alone is not enough: one script can have several reports. Do not join on
  `package_sha256` (ADR-024 §5).

Each registered strategy with the promotion it comes from. `promoted_at` is `null` when the audit
trail holds none; ADR-024 §7 lists the reasons, and most are harmless:

```sql
SELECT r.occurred_at                       AS registered_at,
       r.payload #>> '{event,name}'        AS strategy,
       r.payload #>> '{event,fingerprint}' AS strategy_fingerprint,
       p.occurred_at                       AS promoted_at,
       p.username                          AS promoted_by
FROM audit.events r
LEFT JOIN LATERAL (
    SELECT occurred_at, username
    FROM audit.events
    WHERE type = 'backtest.promotion'
      AND payload ->> 'outcome' = 'granted'
      AND payload ->> 'report_sha256' = r.payload #>> '{event,report_sha256}'
      AND payload ->> 'strategy_fingerprint' = r.payload #>> '{event,fingerprint}'
      AND occurred_at <= r.occurred_at
    ORDER BY occurred_at DESC
    LIMIT 1
) p ON true
WHERE r.type = 'trading.strategy'
  AND r.payload ->> 'book_event_type' = 'strategy.registered'
ORDER BY r.occurred_at DESC;
```

## 3. Rôles et schéma de la base d'audit

Base `qm_audit`, schéma `audit`. Trois rôles, **personne n'a `UPDATE` ni `DELETE`** :

| Rôle | Droits | Utilisé par |
|---|---|---|
| `audit_owner` | DDL | migrations uniquement |
| `audit_writer` | `INSERT` sur `audit.events` | `audit-sink` uniquement |
| `audit_reader` | `SELECT` sur `audit.*` et les vues | Grafana, endpoint de *replay* de l'API |

```sql
CREATE TABLE audit.events (
    event_id     uuid        NOT NULL,
    type         text        NOT NULL,
    version      int         NOT NULL,
    occurred_at  timestamptz NOT NULL,
    request_id   text,
    trace_id     text,
    username     text,
    producer     jsonb       NOT NULL,
    payload      jsonb       NOT NULL,
    src_topic    text        NOT NULL,
    src_part     int         NOT NULL,
    src_offset   bigint      NOT NULL,
    PRIMARY KEY (event_id, occurred_at)
) PARTITION BY RANGE (occurred_at);
```

Deux colonnes s'y ajoutent depuis la migration `0005` — `chain_prev bytea` et `chain_hash bytea`,
remplies par un déclencheur, `NULL` pour les lignes antérieures (ADR-015). Le sink ne les écrit pas
ni ne les lit : le contrat producteur ↔ plateforme n'en est pas modifié.

Partitions **mensuelles**. La rétention légale consiste à détacher puis
supprimer une partition entière — jamais un `DELETE` ligne à ligne.

**Retention by type (migration `0007`, ADR-020).** The global window is
`AUDIT_RETENTION_MONTHS` (12). `audit.retention_policy` lists the types kept longer:
`trading.%` 60 months (MiFID II order and transaction records). A partition past the
global window that still holds such a row inside its policy's window is replaced by one with
**those rows only** (migration `0009`, ADR-027): every other type, visitors' events included,
leaves after the global window. `audit.retention_holds()` names the partitions kept this way.
A policy can only lengthen retention.

## 4. Sémantique de livraison

- **Producteur** : `acks=all`, `enable.idempotence=true`, `linger.ms=20`,
  compression `zstd`, `produce()` non bloquant avec callback de livraison. Si le
  broker est indisponible ou l'acquittement échoue, l'événement retombe dans un
  **spool JSONL local** puis est republié. `emit()` ne lève jamais et ne bloque
  jamais la requête.
- **Consommateur** : *at-least-once*, `enable.auto.commit=false`, commit des
  offsets **après** le commit de la base ; insertion idempotente
  (`ON CONFLICT DO NOTHING`, sans cible : la clé primaire `(event_id, occurred_at)`
  est la seule contrainte d'unicité, et la forme avec cible exigerait `SELECT` en
  plus de `INSERT` — ADR-011).
- **Perte bornée assumée côté producteur** : un plantage de l'API entre la fin
  d'une requête et l'acquittement (au plus `linger.ms`) peut perdre des
  événements (ADR-006).

## 5. Compatibilité et évolution

- **Avant le lot 05** : les payloads sont décrits par des **JSON Schema** dans le dépôt
  producteur, validés par ses tests ; le sink **n'interprète pas** le payload (il le
  stocke en `jsonb`).
- **À partir du lot 05** : Avro + Apicurio Registry, mode **`BACKWARD`** posé globalement ;
  un schéma incompatible est refusé (HTTP 409, avec le champ fautif dans le message) et
  fait donc échouer la CI du producteur.
- **Les deux formats coexistent sur un même topic**, ce qui permet la migration sans
  « jour J » : le sink reconnaît le format au premier octet.
- Un changement **incompatible** = nouveau topic `…v2`, jamais une mutation de `…v1`.

### Format Avro sur le fil

La **valeur** du message est l'événement **entier** (champs de l'enveloppe du §1 + `payload`)
encodé en Avro, dans le cadrage standard de Confluent :

| Octets | Contenu |
|---|---|
| 0 | octet magique `0x00` (un message JSON commence par `{`, jamais par `0x00`) |
| 1–4 | identifiant du schéma dans le registre, entier big-endian |
| 5… | corps Avro, écrit avec ce schéma |

- **Sujet** = `<topic>-value` (un topic = un schéma, §2) : `qm.audit.valuation.v1-value`.
- Le schéma est un `record` dont les champs sont ceux de l'enveloppe (`event_id`, `type`,
  `version`, `occurred_at` en **chaîne** ISO 8601, `request_id`/`trace_id`/`username` en
  `["null","string"]` avec défaut `null`, `producer`, `payload`) ; **`payload` est un `record`
  défini par le producteur**. Exemple : [`../schemas/examples/valuation.v1.avsc`](../schemas/examples/valuation.v1.avsc).
- Les **règles d'évolution `BACKWARD`** : ajouter un champ **avec valeur par défaut** ; retirer
  un champ ; ne jamais ajouter un champ obligatoire sans défaut, ni changer le type d'un champ.
- Le sink décode avec le schéma **de l'écrivain** (identifiant du message), applique la même
  validation d'enveloppe qu'aux messages JSON, et stocke le `payload` en `jsonb` : la base
  d'audit ne change pas avec le format.
- Une panne du registre est **transitoire** (le sink réessaie, ne dead-lettre rien) ; un
  identifiant de schéma inconnu est **permanent** (DLQ).
- URL du registre depuis un conteneur du réseau `dataplatform` :
  `http://schema-registry:8080/apis/ccompat/v7` (API compatible Confluent).

## 6. quant-trading's service metrics (ADR-021)

Besides its events, `quant-trading` provides a Prometheus text file, rewritten atomically
every minute by `qt metrics`: `${QT_TEXTFILE_DIR}/quant_trading.prom` (default
`/var/lib/node_exporter/textfile_collector`). The series are gauges named `qt_*`, with bounded
labels: `account`, `kind`, `alert`, `severity`, `step`, `currency`. The platform reads the
file through its `node-exporter` (read-only) and alerts on `qt_orders_unknown`,
`qt_outbox_oldest_pending_seconds`, `qt_last_reconciliation_age_seconds` and the file's age.
Renaming one of these series is a change of this contract.

`trading.alert` events page according to quant-trading's catalog (`page` flag): the platform
mirrors its list of paging alert names in `qt-paging-alert` (`alerts/rules.yml`). A drill
(`payload.event.drill = true`) pages like a real alert and is marked `DRILL:`.

## 7. The trial ledger's events (ADR-023, emitted since 2026-12-24)

`quant-modeling` keeps an append-only ledger of every backtest trial, each row holding the
SHA-256 of the row before it (`api/app/backtest/ledger.py`). The ledger stays there. What
crosses the boundary is a **statement** of each row, in an event of type `backtest.trial`:

```json
{
  "event_id":    "0198f2c4-7b1e-7a3d-9f10-2a6c5e8d4b71",
  "type":        "backtest.trial",
  "version":     1,
  "occurred_at": "2027-01-04T09:12:45.120Z",
  "request_id":  null,
  "trace_id":    null,
  "username":    null,
  "producer":    { "service": "quant-modeling-api", "git_sha": "6e251ca", "lib_build": "a13f09c" },
  "payload": {
    "reason":          "head",
    "trial_id":        1,
    "family_id":       "5f0c1d6e8a4b4c0f9d2e7b3a1c6d8e90",
    "kind":            "strategy",
    "status":          "completed",
    "recorded_at":     "2027-01-04T09:12:45.098113+00:00",
    "previous_hash":   "0000000000000000000000000000000000000000000000000000000000000000",
    "row_hash":        "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
    "first_broken_id": null
  }
}
```

| Field | Rule |
|---|---|
| `reason` | `recorded`: the row was just written, one event per row, in the order of the rows, after the ledger's commit. `head`: the ledger's **last** row, read again; at every start of the API and at least once every 24 hours. `resent`: a row whose event was lost, or never acknowledged, sent again |
| `trial_id`, `status` | the row's own; `status` is `completed` or `failed` |
| `family_id` | the row's own when `status` is `completed`; **`null` when it is `failed`** (below) |
| `previous_hash`, `row_hash` | the row's own, 64 lowercase hexadecimal digits, **read from the ledger**, never recomputed for the event |
| `first_broken_id` | required on a `head`, allowed on the others: what the ledger's `verify()` answers just before. `null` only when the whole chain holds **and no row's stored series is missing** (`verify()` checks both since quant-modeling#867): a `head` with `null` closes findings |
| `kind`, `recorded_at` | for the reader; the check does not use them |

- **What the event leaves out, on purpose**: the script, the request, the error text and the
  ledger's `owner` key. `username`, `request_id` and `trace_id` are `null`, although a user made
  the run: the ledger names nobody, so that deleting an account leaves its rows anonymous. A
  `request_id` would undo that as surely as a name, since the `http.access` event has both.
- **`family_id` can lead to a name**, because each `backtest.run` carries it beside a `username`. For
  a completed run that is known already. A failed run has no `backtest.run` of its own, so its row
  does not state its family: that would tie the failure to an account, and nothing here can be
  corrected afterwards.
- **That is a partial protection.** The `backtest.run` of a report made with `record=false` carries
  `ledger_up_to`, the family's last row, which can be a failed one; `status` here says that it
  failed. To keep failed runs away from accounts, `ledger_up_to` must also stop naming failed rows.
  One change without the other does not do it (ADR-023 §3, a choice left to the maintainer).
- **One ledger per `producer.service`.** A second ledger under the same name (a volume lost and
  recreated, a development API pointed at production) contradicts the first one and is reported.
- **No backfill is asked for.** The first row stated commits to all the rows before it.
- **`backtest.run` does not change.** Its `family_id`, `trial_ids` and `chosen_trial_id` are
  compared with the rows stated, from the first one on.

The platform compares these events in `audit.v_trial_ledger_problems` (migration `0008`),
shows them on the Trial ledger dashboard and alerts with `qp-trial-ledger`. Nothing is read,
shown as a problem or alerted on before the first `backtest.trial` event.
