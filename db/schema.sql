-- Operational schema captured by Debezium (pgoutput). Requires wal_level=logical on the server.

CREATE TABLE IF NOT EXISTS vehicles (
    id          uuid        PRIMARY KEY,           -- never reused after delete (ADR assumption)
    plate       text        NOT NULL,              -- not projected: shows the worker ignores unrelated columns
    state       text        NOT NULL
                CHECK (state IN ('REGISTERED', 'ACTIVE', 'IDLE', 'MAINTENANCE', 'DECOMMISSIONED')),
    updated_at  timestamptz NOT NULL               -- business time; NOT the ordering key (commit/LSN order is)
);

-- Append-only, high frequency.
-- Deliberately no FK to vehicles:
--   * a position may legitimately be written before its vehicle row (and must be cached anyway);
--   * deleting a vehicle must not cascade deletes into positions (that would emit CDC deletes
--     on a table the read model treats as append-only).
CREATE TABLE IF NOT EXISTS positions (
    id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    vehicle_id  uuid        NOT NULL,
    lat         double precision NOT NULL,
    lng         double precision NOT NULL,
    recorded_at timestamptz NOT NULL               -- device time; defines "latest position"
);
