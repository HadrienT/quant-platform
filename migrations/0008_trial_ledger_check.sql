-- The trial ledger check (ADR-023, issue #24; contract §7).
--
-- quant-modeling keeps an append-only, hash-chained ledger of every backtest trial, in a
-- file on its own volume. It states each row here as a `backtest.trial` event, and states
-- its last row again at least once a day. These views compare what was stated, over
-- time, with itself and with the `backtest.run` events. They never read the ledger.
--
-- Three properties the rest relies on:
--   - INERT until the producer emits: every finding needs at least one `backtest.trial`
--     event, and the `backtest.run` events are compared only from the first row stated;
--   - a row hash commits to its whole past (it covers the previous row's hash), so the
--     first row stated covers the older rows too, although nobody stated them one by one;
--   - the chain decides, not the ids: SQLite does not promise consecutive ids, so a gap in
--     them is a finding only when the hashes do not link across it.
-- The payload belongs to the producer: a field that is absent or malformed gives NULL and
-- a `malformed_event` finding, never an SQL error (an error would blind every finding).

-- One row per backtest.trial event, typed.
CREATE VIEW audit.v_trial_ledger_events AS
WITH typed AS (
    SELECT event_id,
           occurred_at,
           src_offset,
           -- One ledger per producing service: a second ledger under the same name is a
           -- finding (its rows contradict the first one's), not a new series.
           coalesce(producer ->> 'service', '')  AS service,
           payload ->> 'reason'                  AS reason,
           CASE WHEN payload ->> 'trial_id' ~ '^[1-9][0-9]{0,17}$'
                THEN (payload ->> 'trial_id')::bigint END        AS trial_id,
           payload ->> 'family_id'               AS family_id,
           payload ->> 'status'                  AS status,
           CASE WHEN payload ->> 'previous_hash' ~ '^[0-9a-f]{64}$'
                THEN payload ->> 'previous_hash' END             AS previous_hash,
           CASE WHEN payload ->> 'row_hash' ~ '^[0-9a-f]{64}$'
                THEN payload ->> 'row_hash' END                  AS row_hash,
           -- 0 is a legal answer of the ledger's verify(): a stored series no row uses.
           CASE WHEN payload ->> 'first_broken_id' ~ '^[0-9]{1,18}$'
                THEN (payload ->> 'first_broken_id')::bigint END AS first_broken_id,
           payload ? 'first_broken_id'           AS says_broken,
           payload ->> 'first_broken_id'         AS raw_broken
    FROM audit.events
    WHERE type = 'backtest.trial'
)
SELECT event_id, occurred_at, src_offset, service, reason, trial_id, family_id, status,
       previous_hash, row_hash, first_broken_id,
       coalesce(
           reason IN ('recorded', 'head', 'resent')
           AND trial_id IS NOT NULL
           AND status IN ('completed', 'failed')
           -- A failed trial need not name its family: ADR-023 §3 says why.
           AND (family_id <> '' OR (status = 'failed' AND family_id IS NULL))
           AND previous_hash IS NOT NULL
           AND row_hash IS NOT NULL
           AND (raw_broken IS NULL OR first_broken_id IS NOT NULL)
           -- A head that does not say whether the ledger verified must not pass for one that did.
           AND (reason <> 'head' OR says_broken),
           false) AS well_formed
FROM typed;

COMMENT ON VIEW audit.v_trial_ledger_events IS
    'backtest.trial events, typed (ADR-023). A malformed field is NULL and well_formed is false.';

-- One row per ledger row that a backtest.run cites: the rows it added (`trial_ids`), or the
-- one it was the report of (`chosen_trial_id`, a report on a trial the family already held).
CREATE VIEW audit.v_trial_ledger_citations AS
WITH run AS (
    SELECT event_id, occurred_at,
           coalesce(producer ->> 'service', '') AS service,
           payload ->> 'family_id'              AS family_id,
           payload ->> 'chosen_trial_id'        AS chosen,
           CASE WHEN jsonb_typeof(payload -> 'trial_ids') = 'array'
                THEN payload -> 'trial_ids' ELSE '[]'::jsonb END AS added
    FROM audit.events
    WHERE type = 'backtest.run'
), cited AS (
    SELECT run.event_id, run.occurred_at, run.service, run.family_id, c.added,
           CASE WHEN c.id ~ '^[1-9][0-9]{0,17}$' THEN c.id::bigint END AS trial_id
    FROM run
    CROSS JOIN LATERAL (
        SELECT jsonb_array_elements_text(run.added) AS id, true AS added
        UNION ALL
        SELECT run.chosen, false
    ) c
)
SELECT event_id, occurred_at, service, family_id, trial_id, added
FROM cited
WHERE trial_id IS NOT NULL;

COMMENT ON VIEW audit.v_trial_ledger_citations IS
    'Trial ledger rows cited by backtest.run events; added = the run wrote the row (ADR-023).';

-- What is known of each ledger row: its content as first stated, and the backtest.run that
-- added it. A completed row without a run is NOT a finding: a report or a validation that
-- fails after its rows were written leaves such rows (quant-modeling backtest/family.py).
CREATE VIEW audit.v_trial_ledger_rows AS
WITH first_stated AS (
    SELECT DISTINCT ON (service, trial_id)
           service, trial_id, family_id, status, row_hash, reason, occurred_at AS stated_at
    FROM audit.v_trial_ledger_events
    WHERE well_formed
    ORDER BY service, trial_id, occurred_at, row_hash
), run AS (
    SELECT DISTINCT ON (service, trial_id) service, trial_id, event_id
    FROM audit.v_trial_ledger_citations
    WHERE added
    ORDER BY service, trial_id, occurred_at
)
SELECT f.service, f.trial_id, f.family_id, f.status, f.row_hash, f.reason, f.stated_at,
       run.event_id AS run_event_id
FROM first_stated f
LEFT JOIN run ON run.service = f.service AND run.trial_id = f.trial_id;

COMMENT ON VIEW audit.v_trial_ledger_rows IS
    'One row per trial ledger row stated to the audit trail, as first stated, with the backtest.run that added it (ADR-023).';

-- One row per finding. `problem` is a closed set (it becomes an alert label); evidence_at is
-- the time of the latest event that shows the problem. A finding ends when a new event closes
-- it (a lost row sent again; for `ledger_shrunk` and `ledger_altered`, see `healthy`) or when
-- its events leave the audit trail, never with time alone, except `ledger_silent` (see there).
CREATE VIEW audit.v_trial_ledger_problems AS
WITH stated AS (
    SELECT * FROM audit.v_trial_ledger_events WHERE well_formed
), version AS (
    -- Every distinct content stated for a row; n = 1 is the first one. The family of a failed
    -- row is not compared: its hash covers it, and whether to state it may change (ADR-023 §3).
    SELECT service, trial_id, CASE WHEN status = 'completed' THEN family_id END AS family_id,
           status, previous_hash, row_hash,
           min(occurred_at) AS first_at,
           max(occurred_at) AS last_at,
           row_number() OVER (PARTITION BY service, trial_id ORDER BY min(occurred_at), row_hash) AS n
    FROM stated
    GROUP BY 1, 2, 3, 4, 5, 6
), base AS (
    -- The first row the producer is accountable for, and since when. A row sent again on
    -- purpose does not count: a late resend that outlives the months around it makes no gap.
    -- Both are minima, so that no event, whatever its id or its date, can narrow the check.
    SELECT service, min(trial_id) AS trial_id, min(occurred_at) AS since
    FROM stated
    WHERE reason <> 'resent'
    GROUP BY service
), known AS (
    -- One line per row: its first content, and every hash and family stated for it.
    SELECT service, trial_id,
           min(first_at)                                AS first_at,
           min(previous_hash) FILTER (WHERE n = 1)      AS previous_hash,
           min(family_id) FILTER (WHERE n = 1)          AS family_id,
           array_agg(row_hash)                          AS row_hashes,
           array_agg(family_id)                         AS families
    FROM version
    GROUP BY service, trial_id
), linked AS (
    -- Each row with the last row known before it: does its previous_hash name that row?
    SELECT service, trial_id, family_id, previous_hash, first_at,
           lag(trial_id) OVER w                         AS before_id,
           lag(first_at) OVER w                         AS before_at,
           previous_hash = ANY (lag(row_hashes) OVER w) AS links
    FROM known
    WINDOW w AS (PARTITION BY service ORDER BY trial_id)
), before AS (
    -- Each event with the highest row stated before it: by the clock, with a margin of 5
    -- minutes (a head can be read just before a concurrent run is recorded and sent just
    -- after it), and by Kafka's order (one partition). One alone lies: the clock when it is
    -- wrong for an hour, the offset when a head waited in the spool while later rows went on.
    -- `first_hash` is the hash of version n = 1 of the row, without a join.
    SELECT service, reason, trial_id, occurred_at, src_offset, row_hash, first_broken_id,
           first_value(row_hash) OVER (
               PARTITION BY service, trial_id ORDER BY occurred_at, row_hash)        AS first_hash,
           max(trial_id) OVER (
               PARTITION BY service ORDER BY occurred_at
               RANGE BETWEEN UNBOUNDED PRECEDING AND interval '5 minutes' PRECEDING) AS dated,
           max(trial_id) OVER (
               PARTITION BY service ORDER BY src_offset
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)                     AS sent
    FROM stated
), low_head AS (
    -- The last head of each ledger below a row stated before it. One per ledger: a cut shows in
    -- every head that follows, it is one finding, and the work must not grow with each head.
    SELECT DISTINCT ON (service) service, trial_id, occurred_at, src_offset,
           greatest(dated, sent) AS highest
    FROM before
    WHERE reason = 'head' AND trial_id < least(dated, sent)
    ORDER BY service, src_offset DESC
), healthy AS (
    -- The last head of each ledger that says all is well: the ledger verifies, and the row has
    -- the content stated for it first, which commits to every row before it. It closes
    -- `ledger_altered`, and `ledger_shrunk` when it is not below the row that was missing. It
    -- must come after the evidence by the clock and by Kafka's order, like the evidence itself.
    -- A ledger that is still wrong, stated honestly, cannot close them unseen: cut or rewritten
    -- and then used, it has a row that contradicts the first statement or does not link, and
    -- that finding stays.
    SELECT DISTINCT ON (service) service, trial_id, occurred_at, src_offset
    FROM before
    WHERE reason = 'head' AND first_broken_id IS NULL AND row_hash = first_hash
    ORDER BY service, src_offset DESC
), last_statement AS (
    -- An event dated in the future (a wrong clock) must not make a silent ledger look alive.
    SELECT service, max(occurred_at) AS at, max(trial_id) AS trial_id
    FROM stated
    WHERE occurred_at < now() + interval '1 hour'
    GROUP BY service
), cited AS (
    SELECT c.*
    FROM audit.v_trial_ledger_citations c
    -- `since`: a ledger started again at row 1 must not make every older run a finding.
    JOIN base b ON b.service = c.service AND c.trial_id >= b.trial_id AND c.occurred_at >= b.since
)
SELECT service, 'malformed_event' AS problem, trial_id, family_id, occurred_at AS evidence_at,
       'event ' || event_id || ' misses a field of contract §7, or holds an invalid one' AS detail
FROM audit.v_trial_ledger_events
WHERE NOT well_formed

UNION ALL
SELECT l.service, 'missing_event', l.before_id + 1, NULL, greatest(l.first_at, l.before_at),
       'no event states rows ' || (l.before_id + 1) || ' to ' || (l.trial_id - 1)
       || ', and row ' || l.trial_id || ' does not follow row ' || l.before_id
FROM linked l
JOIN base b ON b.service = l.service AND l.before_id >= b.trial_id
WHERE NOT l.links AND l.trial_id > l.before_id + 1

UNION ALL
SELECT service, 'broken_chain', trial_id, family_id, greatest(first_at, before_at),
       'its previous_hash is not the hash stated for row ' || before_id
FROM linked
WHERE NOT links AND trial_id = before_id + 1

UNION ALL
SELECT service, 'broken_chain', trial_id, family_id, first_at,
       'the first row of a ledger has a previous_hash of zeros, this one does not'
FROM known
WHERE trial_id = 1 AND previous_hash <> repeat('0', 64)

UNION ALL
SELECT service, 'rewritten_row', trial_id, family_id, last_at,
       'stated with another content than the first time (version ' || n || ')'
FROM version
WHERE n > 1

UNION ALL
SELECT l.service, 'ledger_shrunk', l.trial_id + 1, NULL, l.occurred_at,
       'the ledger says its last row is ' || l.trial_id || ', but row ' || l.highest
       || ' had been stated before'
FROM low_head l
LEFT JOIN healthy h ON h.service = l.service AND h.trial_id >= l.highest
                   AND h.occurred_at > l.occurred_at AND h.src_offset > l.src_offset
WHERE h.service IS NULL
  -- One same row is before the head by both orders, not one by each.
  AND EXISTS (SELECT 1 FROM stated s
              WHERE s.service = l.service AND s.trial_id > l.trial_id
                AND s.occurred_at < l.occurred_at - interval '5 minutes'
                AND s.src_offset < l.src_offset)

UNION ALL
SELECT s.service, 'ledger_altered', s.first_broken_id, NULL, max(s.occurred_at),
       'the ledger does not verify: its own check stops at row ' || s.first_broken_id
FROM stated s
LEFT JOIN healthy h ON h.service = s.service
WHERE s.first_broken_id IS NOT NULL
GROUP BY s.service, s.first_broken_id, h.occurred_at, h.src_offset
HAVING (h.occurred_at > max(s.occurred_at) AND h.src_offset > max(s.src_offset)) IS NOT TRUE

UNION ALL
SELECT c.service, 'run_cites_unknown_row', c.trial_id, c.family_id, c.occurred_at,
       'backtest.run ' || c.event_id || ' cites a row that no event states'
FROM cited c
LEFT JOIN known k ON k.service = c.service AND k.trial_id = c.trial_id
WHERE k.trial_id IS NULL

UNION ALL
SELECT c.service, 'wrong_family', c.trial_id, c.family_id, c.occurred_at,
       'backtest.run ' || c.event_id || ' names a family that no event states for this row'
FROM cited c
JOIN known k ON k.service = c.service AND k.trial_id = c.trial_id
WHERE (c.family_id = ANY (k.families)) IS NOT TRUE

UNION ALL
-- Two missed daily heads: from then on nothing new can be found. It ends 30 days after the last
-- statement, so that a service name used once does not count for ever; but it holds as long as
-- the service is alive, and so owes a head a day. The sign of life is `http.access`: the API sends
-- one for each request, its health checks included.
SELECT l.service, 'ledger_silent', l.trial_id, NULL, now(),
       'last stated at ' || to_char(l.at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI') || ' UTC, more than 48 hours ago'
FROM last_statement l
WHERE l.at < now() - interval '48 hours'
  AND (l.at > now() - interval '30 days'
       OR EXISTS (SELECT 1 FROM audit.events r
                  WHERE r.type = 'http.access' AND r.producer ->> 'service' = l.service
                    AND r.occurred_at BETWEEN now() - interval '48 hours' AND now()));

COMMENT ON VIEW audit.v_trial_ledger_problems IS
    'Trial ledger check (ADR-023): one row per disagreement between backtest.trial events, and with backtest.run events. Empty = the statements agree.';
