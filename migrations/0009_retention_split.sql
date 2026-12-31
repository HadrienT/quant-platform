-- A policy keeps its own rows, not the whole month (ADR-027).
--
-- 0007 kept a monthly partition whole while one row of a policy's type was inside its
-- window. quant-trading writes on every trading day, so in practice every month was held for
-- 60 months, with the usernames, hashed IPs and requests of the site's visitors in it.
--
-- Past the global window, the partition is now REPLACED by one that holds only the rows of
-- the policies still running: copy them to a new table, detach and drop the old partition
-- whole, attach the new one on the same range. Retention stays a whole-table operation:
-- there is still no DELETE and no UPDATE, and the append-only trigger is never disabled.
--
-- The hash chain survives: rows are copied with their chain columns (a table that is not yet
-- a partition has no trigger), and a chain follows one Kafka partition of one topic, which
-- carries one domain. A visitor's chain loses its oldest rows, as with any expiry (0005).

COMMENT ON TABLE audit.retention_policy IS
    'Types kept longer than the global retention. Past it, only the matching rows of a month are kept (ADR-027).';

-- Replaces each partition that audit.retention_holds names and that also holds rows no
-- running policy covers. Returns one line per partition (what it did, or would do, dry_run).
-- Run again, it finds nothing left to do.
CREATE FUNCTION audit.trim_held_partitions(retention_months int DEFAULT 12, dry_run boolean DEFAULT false)
RETURNS text[]
LANGUAGE plpgsql AS $$
DECLARE
    part      text;
    m         date;
    month_end timestamptz;
    from_ts   text;
    to_ts     text;
    patterns  text[];
    kept      bigint;
    removed   bigint;
    copied    bigint;
    trimmed   text[] := '{}';
BEGIN
    FOR part IN SELECT h.partition_name FROM audit.retention_holds(retention_months) h ORDER BY 1 LOOP
        m := to_date(substring(part FROM 9 FOR 4) || '-' || substring(part FROM 14 FOR 2) || '-01', 'YYYY-MM-DD');
        from_ts := m::text || ' 00:00:00+00';
        to_ts := (m + interval '1 month')::date::text || ' 00:00:00+00';
        month_end := to_ts::timestamptz;
        SELECT array_agg(p.type_pattern) INTO patterns
        FROM audit.retention_policy p
        WHERE month_end > now() - make_interval(months => p.months);

        -- Nothing may be written between the copy and the drop. The parent first: the order
        -- DETACH takes them in.
        IF NOT dry_run THEN
            LOCK TABLE ONLY audit.events IN ACCESS EXCLUSIVE MODE;
        END IF;
        EXECUTE format(
            'SELECT count(*) FILTER (WHERE type LIKE ANY ($1)), count(*) FILTER (WHERE NOT type LIKE ANY ($1)) FROM audit.%I',
            part) INTO kept, removed USING patterns;
        CONTINUE WHEN removed = 0;

        IF NOT dry_run THEN
            EXECUTE format('CREATE TABLE audit.%I (LIKE audit.events INCLUDING DEFAULTS INCLUDING CONSTRAINTS)', part || '_kept');
            EXECUTE format('INSERT INTO audit.%I SELECT * FROM audit.%I WHERE type LIKE ANY ($1)', part || '_kept', part)
                USING patterns;
            GET DIAGNOSTICS copied = ROW_COUNT;
            IF copied <> kept THEN
                RAISE EXCEPTION 'partition %: % rows to keep, % copied; nothing was dropped', part, kept, copied;
            END IF;
            EXECUTE format('ALTER TABLE audit.events DETACH PARTITION audit.%I', part);
            EXECUTE format('DROP TABLE audit.%I', part);
            EXECUTE format('ALTER TABLE audit.%I RENAME TO %I', part || '_kept', part);
            EXECUTE format('ALTER TABLE audit.events ATTACH PARTITION audit.%I FOR VALUES FROM (%L) TO (%L)', part, from_ts, to_ts);
        END IF;
        trimmed := trimmed || format('%s (%s rows out, %s kept)', part, removed, kept);
    END LOOP;
    RETURN trimmed;
END;
$$;

REVOKE EXECUTE ON FUNCTION audit.trim_held_partitions(int, boolean) FROM PUBLIC;
