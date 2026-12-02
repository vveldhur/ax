-- Resources are stored as protojson documents. Only the columns needed to
-- address and order them are broken out, so adding fields to the API does not
-- require a schema change. saved_at changes on every Save of a workspace,
-- gateway, or model, but only when a task is first saved, and never on status
-- updates; lists are ordered by it, newest first.

CREATE TABLE IF NOT EXISTS tasks (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS tasks_saved_at_idx ON tasks (saved_at DESC, atespace, name);
CREATE INDEX IF NOT EXISTS tasks_atespace_saved_at_idx ON tasks (atespace, saved_at DESC, name);

CREATE TABLE IF NOT EXISTS workspaces (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS workspaces_atespace_saved_at_idx ON workspaces (atespace, saved_at DESC, name);

CREATE TABLE IF NOT EXISTS gateways (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS gateways_atespace_saved_at_idx ON gateways (atespace, saved_at DESC, name);

CREATE TABLE IF NOT EXISTS models (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS models_atespace_saved_at_idx ON models (atespace, saved_at DESC, name);

-- Leases backing the distributed Locker. Multiple shared ('S') leases may
-- coexist for the same key, whereas an exclusive ('X') lease requires no other
-- active leases for that key. Rows whose expires_at has passed are treated as
-- free and cleaned up on subsequent acquisitions.
CREATE TABLE IF NOT EXISTS locks (
    key        text        NOT NULL,
    token      text        NOT NULL,
    mode       text        NOT NULL DEFAULT 'X' CHECK (mode IN ('S', 'X')),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (key, token)
);
ALTER TABLE locks ADD COLUMN IF NOT EXISTS mode text NOT NULL DEFAULT 'X' CHECK (mode IN ('S', 'X'));
-- Pre-release in-place upgrade from single-column PRIMARY KEY (key). Stop old
-- pre-RLock ax-server replicas before upgrading so they do not run legacy
-- `INSERT ... ON CONFLICT (key)` after locks_pkey moves to (key, token).
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indrelid
        WHERE c.relname = 'locks' AND i.indisprimary AND i.indnatts = 1
    ) THEN
        ALTER TABLE locks DROP CONSTRAINT locks_pkey;
        ALTER TABLE locks ADD PRIMARY KEY (key, token);
    END IF;
END $$;

-- Atomically purges expired leases for p_key and inserts a new lease row if no
-- conflicting active lease exists, all in one round trip. Because PL/pgSQL
-- functions are VOLATILE by default, PostgreSQL takes a fresh READ COMMITTED
-- snapshot for each statement strictly after pg_advisory_xact_lock is acquired.
CREATE OR REPLACE FUNCTION try_acquire_lock(
    p_key    text,
    p_token  text,
    p_mode   text,
    p_ttl_ms bigint
) RETURNS boolean
LANGUAGE plpgsql
AS $$
DECLARE
    v_now     timestamptz;
    v_blocked boolean;
BEGIN
    IF p_mode IS DISTINCT FROM 'S' AND p_mode IS DISTINCT FROM 'X' THEN
        RAISE EXCEPTION 'invalid lock mode: %', p_mode;
    END IF;

    -- Serialize concurrent RLock/Lock attempts on the same key (2-arg int4
    -- advisory lock space, released automatically when the statement commits).
    PERFORM pg_advisory_xact_lock(hashtext('ax:lock'), hashtext(p_key));

    v_now := clock_timestamp();
    DELETE FROM locks WHERE key = p_key AND expires_at <= v_now;

    IF p_mode = 'S' THEN
        SELECT EXISTS (SELECT 1 FROM locks WHERE key = p_key AND mode = 'X') INTO v_blocked;
    ELSE
        SELECT EXISTS (SELECT 1 FROM locks WHERE key = p_key) INTO v_blocked;
    END IF;

    IF v_blocked THEN
        RETURN false;
    END IF;

    INSERT INTO locks (key, token, mode, expires_at)
    VALUES (p_key, p_token, p_mode, v_now + p_ttl_ms * interval '1 millisecond');
    RETURN true;
END;
$$;
