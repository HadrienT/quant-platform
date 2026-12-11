-- Retention by event type (ADR-020, issue #16).
--
-- Retention stays a whole-partition operation: a monthly partition mixes every
-- type, and a row-by-row DELETE is forbidden. So a type that must be kept longer
-- than the global window does not get its rows kept: it HOLDS the whole partition
-- that contains it. A partition past the global window is dropped only when no
-- policy below still holds it.
--
-- A policy can only lengthen retention, never shorten it (a partition cannot lose
-- one type without a DELETE). Changing a policy is a new migration, like any code.

CREATE TABLE audit.retention_policy (
    type_pattern text PRIMARY KEY,   -- a LIKE pattern on audit.events.type
    months       int  NOT NULL CHECK (months > 0),
    reason       text NOT NULL
);

COMMENT ON TABLE audit.retention_policy IS
    'Types kept longer than the global retention. A matching row holds its whole monthly partition (ADR-020).';

-- MiFID II Directive 2014/65/EU Art. 16(6) and MiFIR Regulation 600/2014 Art. 25:
-- records of orders and transactions are kept at least 5 years. quant-trading is a
-- paper account, so this is the desk practice, not an obligation (ADR-020).
INSERT INTO audit.retention_policy (type_pattern, months, reason) VALUES
    ('trading.%', 60, 'Order and transaction records, 5 years (MiFID II Art. 16(6), MiFIR Art. 25); desk practice for a paper account');

-- Monthly partitions past the global window that a policy still holds, and until when.
-- A partition is held while ANY of its days is younger than the policy's window, and
-- only if it holds at least one row of that type (an EXISTS: it stops at the first).
CREATE FUNCTION audit.retention_holds(retention_months int DEFAULT 12)
RETURNS TABLE (partition_name text, type_pattern text, held_until date)
LANGUAGE plpgsql AS $$
DECLARE
    cutoff  timestamptz := now() - make_interval(months => retention_months);
    rec     record;
    pol     record;
    m       date;
    month_end timestamptz;
    found   boolean;
BEGIN
    FOR rec IN
        SELECT c.relname
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        WHERE i.inhparent = 'audit.events'::regclass
          AND c.relname ~ '^events_y[0-9]{4}m[0-9]{2}$'
        ORDER BY c.relname
    LOOP
        m := to_date(substring(rec.relname FROM 9 FOR 4) || '-' || substring(rec.relname FROM 14 FOR 2) || '-01', 'YYYY-MM-DD');
        month_end := ((m + interval '1 month')::date::text || ' 00:00:00+00')::timestamptz;
        CONTINUE WHEN month_end > cutoff;   -- still inside the global window: not a hold
        FOR pol IN SELECT p.type_pattern, p.months FROM audit.retention_policy p ORDER BY p.months DESC, p.type_pattern LOOP
            CONTINUE WHEN month_end <= now() - make_interval(months => pol.months);
            EXECUTE format('SELECT EXISTS (SELECT 1 FROM audit.%I WHERE type LIKE $1)', rec.relname)
                INTO found USING pol.type_pattern;
            IF found THEN
                partition_name := rec.relname;
                type_pattern := pol.type_pattern;
                held_until := (month_end + make_interval(months => pol.months))::date;
                RETURN NEXT;
                EXIT;   -- the longest policy that holds it is enough
            END IF;
        END LOOP;
    END LOOP;
END;
$$;

-- Same signature as 0002, so CREATE OR REPLACE keeps the callers unchanged. The only
-- difference: a partition that audit.retention_holds names is kept.
CREATE OR REPLACE FUNCTION audit.drop_expired_partitions(retention_months int DEFAULT 12, dry_run boolean DEFAULT false)
RETURNS text[]
LANGUAGE plpgsql AS $$
DECLARE
    cutoff  timestamptz := now() - make_interval(months => retention_months);
    rec     record;
    m       date;
    held    text[];
    dropped text[] := '{}';
BEGIN
    SELECT coalesce(array_agg(h.partition_name), '{}') INTO held FROM audit.retention_holds(retention_months) h;
    FOR rec IN
        SELECT c.relname
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        WHERE i.inhparent = 'audit.events'::regclass
          AND c.relname ~ '^events_y[0-9]{4}m[0-9]{2}$'
        ORDER BY c.relname
    LOOP
        m := to_date(substring(rec.relname FROM 9 FOR 4) || '-' || substring(rec.relname FROM 14 FOR 2) || '-01', 'YYYY-MM-DD');
        IF ((m + interval '1 month')::date::text || ' 00:00:00+00')::timestamptz <= cutoff
           AND NOT rec.relname::text = ANY (held) THEN
            IF NOT dry_run THEN
                EXECUTE format('ALTER TABLE audit.events DETACH PARTITION audit.%I', rec.relname);
                EXECUTE format('DROP TABLE audit.%I', rec.relname);
            END IF;
            dropped := dropped || rec.relname::text;
        END IF;
    END LOOP;
    RETURN dropped;
END;
$$;

REVOKE EXECUTE ON FUNCTION audit.retention_holds(int) FROM PUBLIC;
