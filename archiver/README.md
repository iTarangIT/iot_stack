# IoT archiver

Moves old telemetry out of RDS. Every step that removes data first proves the copy.

    incoming rows, duplicates included ──► Google Drive  IOT_DB/<month>/*.zip
    live tables, one row per reading   ──► S3 Glacier Instant, .csv.gz ──► dropped from RDS

Tables: `telemetry_can`, `telemetry_battery`, `telemetry_gps`, `telemetry_fuel`. Months are UTC.
Nothing is removed from RDS unless `ARCHIVE_ALLOW_DROP=1`. Leave it `0` until the first restore test passes.

## Set up (once)

1. **Google.** In Google Cloud, create an OAuth client of type *Desktop app*, enable the Drive API and
   publish the consent screen (in *Testing*, tokens expire after 7 days). Then run
   `python -m iot_archiver.drive_auth client_secret.json`, sign in as the owner of `IOT_DB`, store
   `drive-secret.json` in Secrets Manager and delete the file. Keep `IOT_DB` private: the job refuses a
   link-shared folder because the files hold vehicle locations.
2. **S3.** Bucket in ap-south-1, public access blocked, versioning on.
3. **RDS restore access.** `CREATE EXTENSION aws_s3 CASCADE;`, attach a role with
   `infra/rds-import-role-policy.json` to the instance (feature `s3Import`), and make sure the VPC has an
   S3 gateway endpoint on the database's route table. Without this, use `restore --via stream`.
4. **ECS.** Build this folder, push it to ECR, fill in and register `infra/task-definition.json` with the task
   role from `infra/task-role-policy.json`. Use the poller's subnets and security group: it already reaches
   both RDS and the internet.

## Cutover (once)

Run each as a one-off ECS task by overriding the command. All of them can be re-run.

| Step | Command | Notes |
| --- | --- | --- |
| 1 | take an RDS snapshot; check free storage | the clean copy needs roughly 20 GB until `drop-legacy` |
| 2 | `check` | Drive account and folder, S3, RDS import |
| 3 | `migrate` | bookkeeping tables only |
| 4 | `raw-legacy` | closed months, as they are, to Drive |
| 5 | `build`, then `copy` | fills `telemetry_*_clean` beside the live tables |
| 6 | `verify` | must report 0 missing |
| 7 | pause the ECS poller and `itarang_battery_sidecar`, then `swap --yes`, then restart both | one transaction; an error changes nothing |
| 8 | `verify --fix`, then `verify` | picks up readings that arrived late |
| 9 | `raw-legacy` | now also covers the month of the swap |
| 10 | `monthly` with drops off, then set drops on and run `monthly --table telemetry_fuel` | first real archive |
| 11 | `restore` one month, compare, `unload` | |
| 12 | `monthly` | rest of the backlog |
| 13 | `drop-legacy --yes` | frees the old tables; refuses if anything is not on Drive |

The one-time steps read each table from start to end, once or more per month of data. Do not change them to go
vehicle by vehicle through the index: on this RDS that is about 3.6 ms per row, or 20 hours for one pass of
`telemetry_can` (measured 22 Dec 2026). `copy` resumes at the first unfinished month.

**Undo a swap** before step 13: the originals are still there as `telemetry_*_legacy`. Pause the writers,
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
