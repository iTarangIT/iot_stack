# IoT archiver

Moves old telemetry out of RDS. Every step that removes data first proves the copy.

    incoming rows, duplicates included ──► Google Drive  IOT_DB/<month>/*.zip
    live tables, one row per reading   ──► S3 Glacier Instant, .csv.gz ──► dropped from RDS

Tables: `telemetry_can`, `telemetry_battery`, `telemetry_gps`, `telemetry_fuel`. Months are UTC.
Nothing is removed from RDS unless `ARCHIVE_ALLOW_DROP=1`. Leave it `0` until the first restore test passes.

## Set up (once)

1. **Google.** In Google Cloud, create an OAuth client of type *Desktop app*, enable the Drive API and
   publish the consent screen (in *Testing*, tokens expire after 7 days). Then run
   `python -m iot_archiver.drive_auth client_secret.json`, sign in as the owner of `IOT_DB`, store the
   three values of `drive-secret.json` as SecureString parameters `/itarang/iot-archiver/<NAME>` in Parameter
   Store (standard tier, free) and delete the file. The execution role needs `ssm:GetParameters` on them. Keep `IOT_DB` private: the job refuses a
   link-shared folder because the files hold vehicle locations.
2. **S3.** Bucket in ap-south-1, public access blocked, versioning on.
3. **RDS restore access.** `CREATE EXTENSION aws_s3 CASCADE;`, attach a role with
   `infra/rds-import-role-policy.json` to the instance (feature `s3Import`), and make sure the VPC has an
   S3 gateway endpoint on the database's route table. Without this, use `restore --via stream`.
4. **ECS.** The CodeBuild project `itarang-iot-archiver` builds this folder from branch `Aditya` and pushes
   `itarang-iot/archiver` to ECR; start a build after a change. Fill in and register `infra/task-definition.json` with the task
   role from `infra/task-role-policy.json`. Use the poller's subnets and security group: it already reaches
   both RDS and the internet.

## Cutover (once)

Run each as a one-off ECS task by overriding the command. All of them can be re-run.

The 85 GB disk is not enlarged (it could never be made smaller again), and all four clean copies do not fit
beside the originals. So each table goes through every step before the next one starts, in this order, which
frees space as it goes: `telemetry_fuel`, `telemetry_gps`, `telemetry_can`, `telemetry_battery`.
Measured 24 Dec 2026: 16.3 GB free; clean copies about 1 GB (GPS), 6.5 to 8.2 GB (CAN, all months) and
9.6 GB (battery); originals 3, 51 and 16 GB.

Set `DB_DISK_GB=88` (used plus free) and `DB_MIN_FREE_GB=10`: copying stops above the 10% mark where RDS
autoscaling would enlarge the disk.

Once: take an RDS snapshot, then `check` (Drive, S3, RDS import), then `migrate` (bookkeeping tables only).
Then for each table, adding `--table NAME` to every command:

| Step | Command | Notes |
| --- | --- | --- |
| 1 | `raw-legacy` | closed months, as they are, to Drive |
| 2 | `build --live-only`, then `copy` | only the months that stay live, into `telemetry_*_clean` |
| 3 | `verify` | closed months must report 0 missing. The current month may miss the readings of the last minutes: the swap copies them |
| 4 | pause the ECS poller and `itarang_battery_sidecar`, then `swap --yes`, then restart both | one transaction; an error changes nothing |
| 5 | `verify --fix`, then `verify` | picks up readings that arrived late |
| 6 | `raw-legacy` | now also covers the month of the swap |
| 7 | drops on, `backlog` | older months, one at a time: clean copy, S3, checked, removed |
| 8 | `restore` one month, compare, `unload` | |
| 9 | `drop-legacy --yes` | frees the original; refuses if anything is not on Drive or in S3 |

Between steps 4 and 7 months older than `KEEP_MONTHS` are not in the live table. They are in
`telemetry_*_legacy` until step 9.

The one-time steps read each table from start to end, once or more per month of data. Do not change them to go
vehicle by vehicle through the index: on this RDS that is about 3.6 ms per row, or 20 hours for one pass of
`telemetry_can` (measured 22 Dec 2026). `copy` resumes at the first unfinished month, or for CAN the
first unfinished 256 MB: sorting a whole month of payloads would need several GB of temporary disk.

**Undo a swap** before step 9: the originals are still there as `telemetry_*_legacy`. Pause the writers,
drop the `capture_raw` triggers, rename the tables back, and copy rows received since the swap from `iot_raw`.

## Every month

EventBridge Scheduler runs the task with `monthly`: `cron(30 2 1 * ? *)`, timezone UTC. For each table it
1. creates the coming months' partitions and gives rows in the catch-all their own month;
2. zips last month's incoming rows, duplicates included, to Drive, compares Google's MD5, clears them;
3. detaches each month older than `KEEP_MONTHS`, uploads it, downloads it again, compares row count and
   SHA-256 with the database, then drops it. On any mismatch the month is attached again.

It exits 1 and posts to `SLACK_WEBHOOK_URL` if any table fails; the other tables still run. Re-running is
safe and continues where it stopped. Partitions are made 3 months ahead, and later rows fall into
`telemetry_*_unsorted`, so a missed month loses nothing.

`iot_archive_log` lists every file. `status` prints it.

## Get old data back

    restore --table telemetry_can --month 2026-07     # into iot_restore.telemetry_can_2026_07
    unload  --table telemetry_can --month 2026-07     # remove that copy; S3 keeps the file
    attach  --table telemetry_can --month 2026-07     # or put it back in the live table for good

## Tests

    pip install -r requirements-dev.txt
    PG_BIN=/usr/lib/postgresql/16/bin pytest tests
