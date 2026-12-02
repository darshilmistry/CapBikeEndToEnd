# Project Directory Guide

Capital Bikeshare ELT project: Airflow extracts monthly trip data, dbt validates and transforms it in PostgreSQL, and a FastAPI service exposes the gold-layer data to a static dashboard.

## Project Map

```text
Cap_BikeShare/
├── .env                         # Local container/runtime settings and credentials
├── .git/                        # Git repository metadata and history
├── AIRFLOW/                     # Custom Airflow image, DAG, and helper code
│   ├── dags/
│   │   ├── MAIN.py              # Pipeline DAG
│   │   └── PythonHelpers/        # Extraction, initialization, and notebooks
│   └── include/extract/         # Airflow include/extract placeholder directory
├── config/                      # Airflow configuration
├── CPBENV/                      # Local Python virtual environment and packages
├── dashboard/                   # FastAPI API and dashboard frontend
│   └── static/index.html        # Single-page dashboard
├── data/                        # Shared local data mount (currently empty)
├── dbt/                         # dbt profile, project, raw files, and artifacts
│   ├── Data/Raw/2025/            # January and February 2025 trip CSV archives
│   └── cp_bikeshare/             # dbt project and warehouse models
├── logs/                        # Airflow task logs and SQL/dbt logs
├── plugins/                     # Airflow plugin directory (currently empty)
├── DashboardScreenShot.png      # Dashboard screenshot used in project material
├── docker-compose.yaml          # Local multi-service stack definition
├── env.ps1                      # PowerShell environment-variable helper
├── README.md                    # Project overview, architecture, and run notes
└── schematics.png               # Pipeline architecture diagram
```

## Directory and File Descriptions

### Repository root

- `.env` contains local Docker Compose settings and credentials. Keep its values private; it is not reproduced here.
- `.git/` stores Git history, refs, hooks, and repository metadata; it is not application code.
- `.gitignore` lists files and folders Git should leave untracked.
- `docker-compose.yaml` defines the dashboard, analytical warehouse, Airflow services, Redis broker, and Airflow metadata database.
- `env.ps1` sets environment variables in PowerShell for local use.
- `README.md` explains the architecture, design choices, data model, setup, and known gaps.
- `PROJECT_GUIDE.md` is this directory and file reference.
- `DashboardScreenShot.png` is a screenshot of the dashboard; `schematics.png` illustrates the pipeline architecture.

### `AIRFLOW/`

- `Dockerfile` builds the Airflow image and installs dbt into a separate virtual environment to isolate dependencies.
- `requirements.txt` lists additional Airflow providers and extraction dependencies.
- `.dockerignore` excludes selected files from the Docker build context.
- `dags/MAIN.py` declares the `capital_bikeshare_pipeline` DAG: initialize warehouse schemas, extract a monthly source file, then run dbt.
- `dags/PythonHelpers/Init.py` creates the bronze, silver, and gold warehouse schemas.
- `dags/PythonHelpers/Intake.py` downloads a monthly Capital Bikeshare ZIP, extracts and reads the CSV, then loads it into the bronze trips table.
- `dags/PythonHelpers/SQLRunner.py` is a legacy DuckDB SQL-file runner; the current DAG does not use it.
- `dags/PythonHelpers/DateInfo.ipynb` is a notebook for date-dimension exploration/prototyping.
- `dags/PythonHelpers/Weather.ipynb` is a notebook for weather-enrichment exploration; weather enrichment is not currently wired into the pipeline.
- `dags/__pycache__/` and `dags/PythonHelpers/__pycache__/` contain generated Python bytecode caches.
- `include/extract/` is an Airflow include directory and is currently empty.

### `config/`

- `airflow.cfg` contains the Airflow configuration mounted into the Airflow containers.

### `dashboard/`

- `app.py` implements the FastAPI service, database queries, health check, and static-file mounting. Its API provides date range, KPI, hourly, daily, station, bike mix, and holiday-effect data.
- `Dockerfile` builds the dashboard service image.
- `requirements.txt` lists the Python packages needed by the API.
- `static/index.html` contains the dashboard UI, styling, charts, date filters, and browser-side API requests.

### `data/`

- The shared data mount is currently empty in this checkout. The CSV files present in the project are under `dbt/Data/Raw/`.

### `dbt/`

- `profiles.yml` configures the dbt connection profiles.
- `.user.yml` contains local dbt user configuration.
- `Data/Raw/2025/01/202501-capitalbikeshare-tripdata.csv` and `Data/Raw/2025/02/202502-capitalbikeshare-tripdata.csv` are the January and February 2025 source trip files.
- The matching `__MACOSX/._*.csv` files are macOS archive metadata sidecars, not trip datasets.
- `logs/` holds generated dbt execution logs; `query_log.sql` records SQL statements.

#### `dbt/cp_bikeshare/`

- `dbt_project.yml` configures the `cp_bikeshare` dbt project and its model, test, macro, seed, analysis, and snapshot paths.
- `README.md` is the dbt project's starter documentation.
- `.gitignore` excludes dbt-generated or local files from version control.
- `failures.csv` is a stored data-quality failure export.
- `macros/generate_schema_name.sql` customizes how dbt determines target schema names.
- `models/Bronze/sources.yml` declares the raw bronze source tables.
- `models/Bronze/QUARANTINE.sql` selects source rows with missing/invalid fields, implausible trip durations, or station-name drift.
- `models/Bronze/QTN_RESOLUTION.sql` classifies quarantined rows by whether they can be repaired or require external/internal data.
- `models/Silver/trips.sql` builds the curated trip data from the raw and quality-control layers.
- `models/Silver/temp.sql` is a temporary/intermediate SQL model.
- `models/FCT_TRIPS.sql` builds the gold trip fact table.
- `models/DIM_STATIONS.sql` builds the station dimension from trip station data.
- `models/schema.yml` documents models and declares dbt data-quality tests.
- `tests/bronze/test_count_quaratined.sql` contains a custom bronze quarantine-count test.
- `analyses/`, `seeds/`, and `snapshots/` are dbt extension directories; their `.gitkeep` files preserve currently empty directories.
- `target/` and `logs/` are generated dbt artifacts and execution logs, not hand-authored models.

### Runtime and generated files

- `CPBENV/` is a local Python 3.12 virtual environment. Its `Scripts/` and `Lib/site-packages/` contain the interpreter launchers and installed dependencies; package internals are intentionally grouped rather than listed individually.
- Root `logs/` contains Airflow DAG processor output, per-task/per-attempt logs for pipeline runs, and SQL/dbt logs. These are diagnostic run artifacts and can grow over time.
- `plugins/` is the mounted Airflow plugin directory and is currently empty.