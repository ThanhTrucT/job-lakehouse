# Job Analytics Lakehouse

An end-to-end data pipeline that collects IT job postings from CareerViet, cleans and models them
in a lakehouse (Bronze → Silver → Gold), and serves them to a dashboard.

Personal project built to learn data engineering. Everything runs locally with Docker Compose.

**Stack:** Python · PySpark 4.1 · Apache Iceberg · Airflow 3 · PostgreSQL 17 · RustFS (S3-compatible) · Superset 6 · Docker

## Architecture

```mermaid
flowchart LR
    A[CareerViet] --> B[Crawler]
    B -->|valid| C[Landing<br/>JSONL]
    B -->|invalid| Q[Quarantine]
    C --> D[(RustFS<br/>S3 storage)]
    Q --> D
    D --> E[Bronze<br/>raw]
    E --> F[Silver<br/>cleaned]
    F --> G[Gold<br/>star schema]
    G --> H[(PostgreSQL)]
    H --> I[Superset]
```

Bronze, Silver and Gold are Iceberg tables written by Spark. An Airflow DAG (`careerviet_daily`)
is scheduled every day at 08:00 Vietnam time and runs six tasks in order:

`crawl → upload → bronze → silver → gold → export_postgres`

| Step | What it does | Code |
|---|---|---|
| Crawl | Checks `robots.txt`, fetches listing pages with a 3-second delay, validates each record | [`src/extract/crawler.py`](src/extract/crawler.py) |
| Upload | Copies landing and quarantine files to object storage | [`src/load/upload_landing.py`](src/load/upload_landing.py) |
| Bronze | Loads raw JSONL as strings, adding source file and load time | [`src/transform/bronze_jobs.py`](src/transform/bronze_jobs.py) |
| Silver | Cleans text, parses salaries and locations, removes duplicates, runs quality checks | [`src/transform/silver_jobs.py`](src/transform/silver_jobs.py) |
| Gold | Builds the star schema and a daily aggregate | [`src/transform/gold_jobs.py`](src/transform/gold_jobs.py) |
| Export | Copies Gold tables to PostgreSQL for the dashboard | [`src/serve/export_gold_to_postgres.py`](src/serve/export_gold_to_postgres.py) |

## Data model (Gold)

| Table | One row per | Main columns |
|---|---|---|
| `fact_job_posting` | job posting | title, salary min / max / mid, currency, first and last seen dates, days seen |
| `dim_company` | company | company name, number of jobs |
| `bridge_job_location` | job and location | links a posting to each of its locations |
| `agg_location_daily` | day and location | number of jobs, average salary (VND only) |

The bridge table exists because one posting can list several locations. Keeping locations out of the
fact table avoids counting the same job more than once.

## Data quality

- **At extraction:** each record is checked against a [JSON Schema](schemas/raw_job.schema.json).
  Invalid records go to quarantine together with the reason.
- **In Silver, the run stops** if the table is empty, a `job_id` is duplicated within a day, or a timestamp is invalid.
- **In Silver, a warning is logged** for unrecognized salary formats and missing locations.

## Design decisions

- **Safe re-runs:** Bronze and Silver overwrite only the partition of the day being processed, so running a day
  again does not create duplicates.
- **Full refresh for Gold:** the data is small, so rebuilding is simpler than incremental updates.
- **Raw values are kept:** Bronze stores every crawled field as text and Silver keeps `salary_raw`, so parsing can be
  checked or redone without crawling again.
- **Built-in Spark functions instead of Python UDFs:** Spark can optimize them.
- **PostgreSQL as the serving layer:** the dashboard does not need Spark running to answer queries.

## Getting started

**Requirements:** Docker Desktop. The commands below use PowerShell.

1. Clone the repository and create the settings file:

   ```powershell
   git clone https://github.com/ThanhTrucT/job-lakehouse.git
   cd job-lakehouse
   Copy-Item .env.example .env
   ```

2. Fill in every empty value in `.env`. Use long random strings for `AIRFLOW_JWT_SECRET` and `SUPERSET_SECRET_KEY`.

3. Start the services (the first run downloads and builds several images):

   ```powershell
   docker compose up -d --build
   ```

4. Open Airflow, enable the `careerviet_daily` DAG and trigger it.

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | none (local access only) |
| Superset | http://localhost:8088 | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| Jupyter | http://localhost:8888 | `JUPYTER_TOKEN` |
| RustFS console | http://localhost:9001 | `S3_ACCESS_KEY` / `S3_SECRET_KEY` |

To connect Superset to the data, add a PostgreSQL database with host `postgres`, port `5432`, database `analytics`,
and the `POSTGRES_USER` and `POSTGRES_PASSWORD` from `.env`. The tables are in the `gold` schema.

### Run a single Spark step

```powershell
.\scripts\spark-job.ps1 src.transform.silver_jobs 2026-12-21
```

The date must already have been crawled and loaded into the previous layer.

## Project structure

```
dags/                Airflow DAG
src/extract/         crawler
src/load/            upload to object storage
src/transform/       Bronze, Silver and Gold jobs, cleaning functions
src/serve/           export to PostgreSQL
src/orchestration/   runs Spark jobs from Airflow
src/utils/           Spark session, JSON Schema validation
schemas/             JSON Schema for raw records
notebooks/           exploration
airflow/, superset/  Dockerfiles and configuration
docker-compose.yml   all services
```

## Limitations

- One source, limited to the first two listing pages per run, so the results do not represent the whole job market.
- Local setup only: Airflow has no login and can access the Docker socket. Do not expose it to a network.
- The Superset dashboard is not stored in this repository and has to be created manually.

## Next steps

- Automated tests with `pytest`, run by GitHub Actions
- More job sources
- A cloud version of the serving layer, for example BigQuery
