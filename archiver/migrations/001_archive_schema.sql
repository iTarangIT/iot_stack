-- IoT archival, step 0: bookkeeping only. Safe to run any time, and re-runnable.
-- Touches no telemetry table.
CREATE SCHEMA IF NOT EXISTS iot_archive;   -- job state
CREATE SCHEMA IF NOT EXISTS iot_raw;       -- every incoming row, repeats included
CREATE SCHEMA IF NOT EXISTS iot_restore;   -- archived months loaded back on request

CREATE TABLE IF NOT EXISTS public.iot_archive_log (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- raw_legacy : a month of the original tables, duplicates included -> Drive
    -- raw_capture: a month of incoming rows (by arrival), duplicates included -> Drive
    -- clean      : a month without duplicates -> S3
    kind          TEXT NOT NULL CHECK (kind IN ('raw_legacy','raw_capture','clean')),
    table_name    TEXT NOT NULL,
    month         DATE NOT NULL CHECK (date_trunc('month', month) = month),
    part          INT  NOT NULL DEFAULT 1,       -- >1 = rows that arrived after part 1 was archived
    status        TEXT NOT NULL CHECK (status IN ('uploaded','verified','dropped')),
    row_count     BIGINT NOT NULL,
    unique_rows   BIGINT,                        -- raw kinds: distinct (vehicleno, time)
    csv_sha256    TEXT NOT NULL,                 -- of the uncompressed CSV
    file_sha256   TEXT NOT NULL,                 -- of the .zip / .csv.gz
    file_md5      TEXT NOT NULL,
    file_bytes    BIGINT NOT NULL,
    location      TEXT NOT NULL,                 -- s3://bucket/key or the Drive link
    drive_file_id TEXT,
    keep_live     BOOLEAN NOT NULL DEFAULT FALSE,-- restored for good: do not archive again
    uploaded_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    verified_at   TIMESTAMPTZ,
    dropped_at    TIMESTAMPTZ,
    UNIQUE (kind, table_name, month, part)
);

CREATE TABLE IF NOT EXISTS iot_archive.settings (
    key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS iot_archive.copy_progress (
    table_name TEXT NOT NULL,
    month      DATE NOT NULL,
    src_rows   BIGINT NOT NULL,
    uniq_rows  BIGINT NOT NULL,
    conflicts  BIGINT NOT NULL,   -- readings whose copies were not the same size/values
    started_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (table_name, month)
);

-- Copies each incoming row to iot_raw. A BEFORE INSERT trigger also fires for rows the
-- unique rule then skips, which is what keeps the duplicates. TG_ARGV[0] is the parent
-- name; inside a partition TG_TABLE_NAME would be the partition's.
CREATE OR REPLACE FUNCTION iot_archive.capture_raw() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('iot_archive.skip_raw', true) = 'on' THEN
        RETURN NEW;   -- the archiver's own bulk copies and restores
    END IF;
    EXECUTE format('INSERT INTO iot_raw.%I SELECT now(), ($1).*', TG_ARGV[0]) USING NEW;
    RETURN NEW;
END $$;
