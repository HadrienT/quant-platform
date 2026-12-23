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
| `producer` | qui a émis, avec quel build : indispensable au *replay* |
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
| `qm.audit.admin.v1` | `username` | 1 | 90 d | `admin.site_pages`: an admin action on the site pages (ADR-019) |
| `qm.audit.promotion.v1` | `username` | 1 | 90 d | `backtest.promotion`: a strategy's promotion to quant-trading, granted or refused (below, ADR-024, **proposed**) |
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

### `backtest.promotion` (ADR-024, **proposed**: not emitted yet)

`quant-modeling` checks a strategy, then hands out the package that `quant-trading` registers
(quant-modeling ADR-012). Each request it answers leaves one event, granted or refused.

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

The payload of a refusal (two of its seven checks shown), then of a request that could not be judged:

```json
{
  "outcome":              "refused",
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
  "family_id":            "5f0c1d6e8a4b4c0f9d2e7b3a1c6d8e90",
  "trial_id":             null,
  "up_to":                null,
  "strategy_fingerprint": null,
  "report_sha256":        null,
  "checks":               []
}
```

| Field | Type | `granted` | `refused` | `not_judged` |
|---|---|---|---|---|
| `outcome` | string | every check passed, a package was built | the checks ran, one at least failed | refused before the checks ran (HTTP 422) |
| `family_id` | string | set | set | set |
| `trial_id`: the ledger row promoted | integer | set | set | `null` |
| `up_to`: the last ledger row the report counted | integer | set | set | `null` |
| `strategy_fingerprint` | string, 64 hex digits | set | set | `null` |
| `report_sha256`: the package's field of that name | string, 64 hex digits | set | `null`: no package | `null` |
| `checks`: `key`, `kind`, `passed`, `value`, `threshold` | list | every check | every check | empty |

- **`value` and `threshold` are `null`** when a check compares no number, `value` also when the
  engine could not compute it. A new check is a new element of the list, not a new version.
- **One event per request.** The same event sent again (spool, Kafka) keeps its `event_id` and its
  `occurred_at`, and is stored once. The same report promoted twice is two requests: two events,
  with the same `report_sha256`.
- **`username` is the account that asked**, never `null`. A request without an account, or for a
  family or a trial that this account does not hold (401, 404), leaves no event; nor does one that
  the server failed to answer (5xx).
- **Left out on purpose**: the script, the family's name and question, the tickers, the sentence
  that explains each check, the hashed IP, and the ledger's `owner` key.
- **`quant-trading`'s side** is `trading.strategy`, `strategy.registered` (ADR-022). `report_sha256`
  is the same field in both events, and `strategy_fingerprint` is its `event.fingerprint`. The
  fingerprint alone is not enough: one script can have several reports. Do not join on
  `package_sha256` (ADR-024 §5).

Each registered strategy with the promotion it comes from. `promoted_at` is `null` when the audit
trail holds none:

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
global window that still holds such a row inside its policy's window is **kept whole**,
other types with it (`audit.retention_holds()` names them). A policy can only lengthen
retention.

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

