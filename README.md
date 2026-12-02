# Capital Bikeshare — End-to-End

<a href="https://github.com/darshilmistry">< Go to profile</a>

<img src="./DashboardScreenShot.png" >

An ELT pipeline that ingests publicly available Capital Bikeshare trip data into a medallion-architecture warehouse, validates and remediates it, and serves the result through a REST API and dashboard. It handles both the older and the current monthly file formats in one pipeline.

The entire stack runs in Docker. `docker compose up` brings up everything.

Stack: Python · PostgreSQL 16 · dbt-core · Apache Airflow 3.3 · Docker Compose · FastAPI

## TL;DR

**The question.** Capital Bikeshare is Washington, DC's station-based bikeshare system: riders pick a bike up at a station and normally return it to one. The system has since added a paid option to lock e-bikes away from a station. Every trip is published as open data, so the numbers can show how often trips end away from a station, and how often a bike never comes back at all.

**What this project does.** An automated pipeline downloads the monthly trip files, works out which of two file formats each one uses (the layout changed over the years), and tidies them into one consistent shape. Trips that look wrong or incomplete are flagged and, where possible, repaired, never silently thrown away. The cleaned result feeds a dashboard and a web API.

**What it produces.** A reliable table of every trip processed, where each trip carries a label saying how trustworthy it is: measured as-is, repaired, or flagged as suspicious. Anyone can filter on that label, so the numbers stay honest about what was measured and what was inferred.

**How it is organised.** The pipeline works in three layers, a pattern called a *medallion architecture*:

1. **Bronze:** raw data lands here. The original files are kept untouched on disk, so if anything goes wrong, a pristine copy of the source still exists.
2. **Silver:** the data is cleaned: duplicates and malformed rows are handled, and gaps are filled where the data supports it.
3. **Gold:** the data is modelled for reporting, ready for the dashboard.

**What's next.** A before-and-after comparison of how the paid out-of-station option changed the numbers is planned for the next update (see [Known gaps](#known-gaps)).

The rest of this document covers the technical detail.

## Schematic

![Architecture](schematics.png)
Two sources feed the platform: raw trip files from Capital Bikeshare, and a Python holidays library used to build the date dimension.

## Design decisions

The choices worth explaining, and why.

### Files are the source of truth; gold is the treated record

The durable raw layer is the immutable CSV archive on disk. Each pipeline run loads one
monthly file into `bronze.trips`, replacing the previous contents. Bronze, quarantine and
silver are therefore working layers that hold a single month at a time.

Gold is where history accumulates. It is built incrementally, so each month's treated rides
are added to everything loaded before. The archive is the raw truth; gold is the cleaned,
conformed record of every month processed.

The tradeoff is deliberate: the working layers stay small and resettable, and a bad month is
fixed by re-running that month rather than restoring a backup. The cost is that backfills
depend on the archive being intact. At production scale the raw layer would move to object
storage with partitioned Parquet.

### Two source formats, one pipeline

Capital Bikeshare changed its monthly file layout over time, so the pipeline has to read both:

| | legacy format (`v1`) | current format (`v2`) |
|---|---|---|
| columns | 9 | 13 |
| trip ID | none | `ride_id` |
| bike type | none | `rideable_type` |
| coordinates | none | start and end lat/lng |
| extras | duration, bike number | none |

The first task of the DAG downloads and extracts the month, then compares the file's **full
header** against the known column lists. An exact match tags the run `v1` or `v2` and passes
that label (and the file path) to the load step. Anything else raises, so a source that
changes shape fails loudly instead of loading wrong. Detection is deliberately strict: an
exact list comparison, not a substring check.

The load step then normalises legacy files to the current layout, so everything downstream
sees one schema:

- **Renamed and reordered** to match the current column order.
- **Missing columns filled honestly.** `rideable_type` becomes `unknown` (the old files don't
  say whether a trip was a classic bike or an e-bike), and coordinates are null.
- **Duration is dropped.** It is derivable from the start and end timestamps, and the current
  files don't carry it. Bike number is dropped after it has been used to build the trip ID.

**Generated trip IDs for legacy rows.** Legacy trips have no ID, so one is built:
`X` plus 15 hex characters of a SHA-1 hash over all the remaining legacy columns, joined
with a delimiter so adjacent fields can't blur together. The same trip always produces the
same ID, so re-running a month never creates new keys. It is 16 characters like a real
`ride_id`, and because `X` is outside the hex alphabet it can never collide with one.
The tradeoff: text columns are part of the hash, so if a month were ever republished with a
corrected station name, its generated IDs would change.

**Station models are skipped on legacy months.** The DAG's dbt command is templated: when
the detected format is `v1` it adds `--exclude DIM_STATIONS`, so legacy runs don't update
the station dimension (the old files carry no coordinates, which the station imputation
relies on). Current-format runs execute the full project unchanged.

### Validation happens in bronze, before silver exists

Data quality checks run against `bronze.trips` and route failures out before anything
reaches silver. Silver is therefore curated by construction — no downstream model ever has
to defend against malformed input.

The alternative (validate in silver, keep bronze a faithful source mirror) is equally
defensible. This project chose bronze-side validation so that the boundary between "raw"
and "trustworthy" is a single explicit step rather than a property scattered across models.

### Quarantine instead of discard

Failing rows are routed to a quarantine model rather than dropped. Checks include:

- **Station name drift** — the same station ID under multiple names across months, caught
  with a `GROUP BY … HAVING COUNT(DISTINCT …) > 1` CTE
- **Null required fields** — `NULLIF(TRIM(col), '') IS NULL`, text columns only
- **Implausible durations** — rides starting after 20:00 and lasting over 5 hours

Clean rows reach silver through a `NOT EXISTS` anti-join against quarantine.

### Remediation closes the loop

Quarantine alone only defers the problem. A resolution model repairs what it can and unions
those rows back into silver. Every row in silver and gold carries a `dq_status` column, so
consumers can always separate measured values from inferred or flagged ones:

| `dq_status` | meaning |
|---|---|
| `clean` | passed every check |
| `resolved_undocked` | ride ended (or started) away from a dock; assigned the sentinel station `-1` / "Undocked" |
| `unreturned` | classic bike with no end coordinates |
| `logical_discrepancy` | started after 20:00 and ran over 5 hours |

**Unreturned, not stolen.** Classic bikes have no GPS — their coordinates come from the dock.
A classic bike that never docked has no end location, which is why every ride in this group
is a classic bike. The data can't distinguish theft from a dock fault or an improper return,
so the label describes what was observed rather than guessing at a cause.

**Flagged, not dropped.** Unreturned and discrepant rides are kept with their flag rather than
deleted. They are excluded from duration metrics downstream, but remain countable and
auditable.

For February 2025: of **368,813** rides, **143,963 (39%)** were quarantined — mostly
undocked e-bike trips. **143,815 (99.9%)** of those were resolved; the remaining **148**
(126 unreturned, 22 logical discrepancies) are retained with a flag. Nothing is discarded.

Where a ride is both unreturned and a long night ride, it is labelled `unreturned`: the
`CASE` that assigns `dq_status` checks that condition first.

### Incremental gold with change detection

`fct_trips` is an incremental model keyed on `ride_id`. Each row stores an `md5` hash of its
data columns (`ROW(...)::text`, so NULL positions are preserved) and a `modified_at`
timestamp.

- **Normal runs** insert only rides not already in gold.
- **Update runs** (`--vars '{update_existing: true}'`) also pass through rides whose hash
  differs from the stored one. Unchanged rides never enter the merge, so `modified_at`
  moves only when a ride's data actually changes.

### History via snapshots

A dbt snapshot (SCD Type 2) on `fct_trips` keeps every past version of every ride, using the
`timestamp` strategy on `modified_at`. Because `modified_at` only moves on a real change,
the snapshot doesn't version unchanged rows. Rides that disappear from gold are closed out
(`hard_deletes: invalidate`) rather than erased, so the history records that they existed.

### Timezone correctness

Source timestamps are naive local time. Reading them as UTC silently shifts every evening
trip to the next day — producing plausible-looking but wrong daily counts. Handled
explicitly with `AT TIME ZONE 'America/New_York'`.

### `NOT EXISTS`, not `NOT IN`

Anti-joins use `NOT EXISTS`. `NOT IN` returns zero rows if the subquery contains a single
NULL — a silent wrong-answer bug rather than a loud failure.

### Separate warehouse from orchestrator metadata

Airflow's metadata database and the analytical warehouse are two different Postgres
instances. Analytical rebuilds shouldn't contend with the scheduler writing task state.
The warehouse is exposed on host port `5433`.

### dbt isolated inside the Airflow image

dbt lives in its own virtualenv at `/opt/airflow/dbt_venv` rather than the Airflow
environment, because their dependency trees conflict. This avoids mounting the Docker
socket into Airflow while keeping dbt failures visible directly in Airflow task logs.

---

## Pipeline flow

One DAG run processes one month:

```
initiate_schemas  →  seek_data  →  extract_data  →  dbt_run
   create schemas     download,      load to          build silver
   and tables         extract,       bronze           and gold
                      detect v1/v2   (normalised)     (stations skipped on v1)
```

---

## Data quality testing

**15** dbt tests run as part of `dbt build`, covering uniqueness, not-null, accepted
values, and referential integrity.

One worth calling out: a `relationships` test on `end_stn_id` surfaced **8 stations that
only ever appeared as trip destinations**, never origins. The station dimension had been
built from start stations alone. The fix was to UNION both sides — a gap that would have
silently under-counted destination-side analytics.

That test failing is the system working.

---

## Running it

```bash
git clone https://github.com/darshilmistry/CapBikeEndToEnd.git
cd CapBikeEndToEnd

cp .env.example .env          # set FERNET_KEY and WAREHOUSE_PASSWORD
docker compose up -d
```

| service | URL |
|---|---|
| Airflow | http://localhost:8080 |
| Dashboard / API | http://localhost:8501 |
| Warehouse (Postgres) | `localhost:5433` |

Trigger the pipeline DAG from the Airflow UI, or run the transforms directly:

```bash
docker compose exec airflow-worker bash
cd /opt/airflow/dbt/cp_bikeshare
dbt build --target container

# re-process existing rides and pick up changes
dbt build --target container --vars '{update_existing: true}'
```

Inspect data quality outcomes:

```bash
docker compose exec warehouse psql -U bikeshare -d bikeshare -c \
  "select dq_status, count(*) from silver.trips group by 1 order by 2 desc"
```

---

## Data model

Star schema in the gold layer:

| table | grain |
|---|---|
| `fct_trips` | one row per trip (incremental, accumulates across months) |
| `dim_station` | one row per station, unioned from trip origins and destinations, plus the `-1` "Undocked" sentinel |
| `dim_date` | one row per calendar date, with holiday flags |
| `fct_trips_snapshot` | one row per version of each trip (SCD Type 2) |

## Layout

```
├── airflow/            # custom image; dbt installed to isolated venv
├── dags/               # pipeline DAG and helpers (download + detect, bronze load)
├── dbt/cp_bikeshare/
│   ├── models/
│   │   ├── bronze/     # raw trips, data quality, quarantine, resolution
│   │   ├── silver/     # trips (clean + resolved, tagged with dq_status)
│   │   └── gold/       # fct_trips, dim_station, dim_date
│   ├── snapshots/      # fct_trips history
│   ├── macros/         # generate_schema_name override
│   └── tests/
├── dbt/Data/Raw/       # monthly CSVs, extracted per year and month
├── dashboard/          # FastAPI service + static frontend
└── docker-compose.yaml
```

Each monthly CSV is loaded client-side with pandas `to_sql` (`if_exists="replace"`), so
Postgres stays a stock image with no bind mounts of its own, and re-running a load can never
duplicate rows.

---

## Known gaps

Being explicit about what isn't finished:

- **Before/after comparison is the next update.** The point of the project is to compare
  how often trips end away from a station, and how many bikes go unaccounted for, before and
  after the paid out-of-station option was introduced. The pipeline now ingests both file
  formats, so the data is in place; the analysis layer isn't built yet. Two caveats are
  already known: legacy files can't separate classic bikes from e-bikes, and coordinates
  exist only in the current format.
- Legacy-format trips carry `rideable_type = 'unknown'` and null coordinates, and their trip
  IDs are generated rather than issued by Capital Bikeshare, so they can't be matched back to
  the source system's IDs.
- Weather enrichment (open-meteo) is designed but not yet wired in
- No CI — running `dbt build` on push is the next addition
- No drift monitoring: tests validate each load, but nothing yet alerts on changes in
  volume, distribution, or source schema between months. (Schema changes are caught at
  load time by the strict header check, but only after the fact.)
- Bronze is loaded as text (`dtype=str`), so a type change in one month's file can't alter
  the table; typing is applied downstream
- Unreturned and logical-discrepancy rides are flagged, not repaired — the source data
  can't support a fix
- Gold never deletes: a ride removed by future changes to silver logic stays in gold until
  a full refresh

---

## Notes

Originally built on DuckDB and migrated to PostgreSQL 16 after a compatibility gap with
dbt-duckdb. The migration is in the commit history; most of the work was dialect
differences — `DATETIME` → `TIMESTAMP`, numeric casting for `ROUND`, and lowercasing every
identifier after a case-sensitivity collision between `BRONZE` and `Bronze` cost a
debugging session.

- **Station imputation is limited by a change in source coordinate precision.**
  From 2025 onward the feed rounds coordinates to two decimal places — roughly a
  1.1 km × 0.85 km box at DC's latitude, wide enough to contain dozens of docks downtown.
  Snapping those rows to the nearest dock would return a confidently wrong station with no
  error raised, which is worse than no station at all. They are assigned the `-1`
  "Undocked" sentinel instead, with `dq_status = 'resolved_undocked'`.