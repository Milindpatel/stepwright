CREATE TABLE IF NOT EXISTS runs (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow        text NOT NULL,
    idempotency_key text UNIQUE,
    input           jsonb NOT NULL,
    status          text NOT NULL DEFAULT 'running'
                    CHECK (status IN ('running', 'completed', 'failed', 'cancelled')),
    result          jsonb,
    error           text,
    -- last_seq: newest event. wake_seq: newest event that can unblock the workflow.
    -- decided_seq: newest event the last decision saw. wake_seq > decided_seq means
    -- the workflow has news to react to.
    last_seq        integer NOT NULL DEFAULT 0,
    wake_seq        integer NOT NULL DEFAULT 0,
    decided_seq     integer NOT NULL DEFAULT 0,
    lease_token     uuid,
    claimable_at    timestamptz NOT NULL DEFAULT now(),
    task_error      text,
    task_failures   integer NOT NULL DEFAULT 0,
    created_at      timestamptz NOT NULL DEFAULT now(),
    closed_at       timestamptz
);
CREATE INDEX IF NOT EXISTS runs_claimable ON runs (claimable_at)
    WHERE status = 'running' AND wake_seq > decided_seq;
CREATE INDEX IF NOT EXISTS runs_recent ON runs (created_at DESC, id DESC);

-- Append-only: the source of truth. Everything below it is a work queue.
CREATE TABLE IF NOT EXISTS events (
    run_id  uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    seq     integer NOT NULL,
    type    text NOT NULL,
    payload jsonb NOT NULL,
    at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, seq)
);

CREATE TABLE IF NOT EXISTS activities (
    run_id       uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    command_id   integer NOT NULL,
    name         text NOT NULL,
    input        jsonb NOT NULL,
    options      jsonb NOT NULL,
    max_attempts integer NOT NULL,
    attempt      integer NOT NULL DEFAULT 0,
    -- Doubles as retry schedule and lease expiry (a visibility timeout).
    claimable_at timestamptz NOT NULL DEFAULT now(),
    lease_token  uuid,
    last_error   text,
    PRIMARY KEY (run_id, command_id)
);
CREATE INDEX IF NOT EXISTS activities_claimable ON activities (claimable_at);

CREATE TABLE IF NOT EXISTS timers (
    run_id     uuid NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    command_id integer NOT NULL,
    fire_at    timestamptz NOT NULL,
    PRIMARY KEY (run_id, command_id)
);
CREATE INDEX IF NOT EXISTS timers_due ON timers (fire_at);
