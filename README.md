# Job Analytics Lakehouse

End-to-end data engineering project (learning): crawl IT job postings from Vietnamese job boards,
store them in a lakehouse (Bronze → Silver → Gold) and serve analytics.

## Architecture (target)

```
Crawler (requests + BeautifulSoup)
   → JSON Schema validation → landing zone (MinIO / S3)
   → Spark + Iceberg: Bronze → Silver → Gold (star schema)
   → PostgreSQL → Superset dashboard
Orchestration: Airflow · Infrastructure: Docker Compose
```

## Stage 1 – Extract (done)

- **Source:** CareerViet, IT/Software category (static HTML → `requests` + `BeautifulSoup`)
- **Compliance:** checks `robots.txt` before crawling (supports `*` and `$` wildcards, RFC 9309); 3-second delay between requests; no personal data collected
- **Validation:** each record is checked against a JSON Schema (`schemas/raw_job.schema.json`)
  - valid → `data/landing/<source>/ingest_date=YYYY-MM-DD/jobs.jsonl`
  - invalid → `data/quarantine/...` with the error reasons
- **Idempotent:** re-running on the same day overwrites that day's partition (no duplicates)

### Record format (landing)

| Field | Description |
|---|---|
| `source` | source site, e.g. `careerviet` |
| `job_id` | SHA-1 hash of the job URL (16 chars), used for deduplication |
| `url` | job detail URL |
| `title`, `company` | job title, company name |
| `salary_raw`, `location_raw` | raw text as shown on the site (normalized later in Silver) |
| `crawled_at` | crawl timestamp (UTC, ISO 8601) |

## How to run

```bash
uv sync                            # install dependencies
python -m src.extract.crawler      # crawl → data/landing/...
```

## Project structure

```
schemas/raw_job.schema.json    # JSON Schema for raw records
src/extract/crawler.py         # crawler (robots.txt check, fetch, parse, validate, write)
src/utils/validation.py        # JSON Schema validation helpers
tools/probe_page.py            # check if a page is static or dynamic
```

## Roadmap

- [x] Stage 1: crawler + schema validation
- [x] Stage 2: MinIO (object storage) as landing zone
- [x] Stage 3–5: Spark + Iceberg (Bronze / Silver / Gold)
- [x] Stage 6: Airflow orchestration
- [x] Stage 7: PostgreSQL + Superset dashboard
