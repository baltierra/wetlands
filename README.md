# Wetlands DW: a dimensional data warehouse for wetland hydrology monitoring

**Live demo: <https://wetlands.baltierra.dev>**

A working prototype of a dimensional data warehouse for long-term wetland hydrology monitoring
(groundwater wells, surface-water gauges, rain gauges, water-quality sondes and soil sensors).
It loads every exported monitoring workbook into DuckDB, reconciles the overlapping exports into one value
per observation (keeping every other version in an audit trail), and serves a small web app to explore the
warehouse and a dashboard that reproduces graphs and tables of an annual monitoring report.

![Dashboard](docs/screenshots/dashboard.png)

## What it shows

- **Dashboard**: for a site and monitoring year (Sep 1 to Aug 31): a well hydrograph with logger and manual
  readings, the growing season and the 30 cm saturation threshold; the table of well locations meeting wetland
  hydrology criteria (1987 Manual 5% / 12.5%, 2010 Midwest Supplement 14 days); surface-water gauge elevations
  meeting each criterion; monthly on-site precipitation; and a logger data-completeness heatmap.
- **Explore**: every table and view of the `raw`, `dw`, `mart` and `audit` layers, with filters, sorting and CSV export.
- **Data quality**: version conflicts between exports, QA flags from logger notes, elevations recomputed from the
  raw logger level against the published values, and a check of the computed criteria against a published report.
- **Model**: the entity-relationship diagrams of the dimensional model.

## The model

A fact constellation (Kimball bus architecture): 13 fact tables, one per business process, sharing conformed
dimensions (date, site, station, instrument type, release, source file, ...). Highlights:

- **Medallion layers**: `raw` (bronze, every source row and version, with lineage) → `stg` (silver, normalised)
  → `dw` (gold, dimensions and facts) → `mart` (report views) + `audit` (load batches, rules, conflicts, anomalies).
- **Releases**: every observation fact carries a `release_key`. Release 1.0 stores the published values exactly;
  later corrections or recomputations add rows only for the observations they change, and the `dw.v_*` views
  return the latest release.
- **Type 2 elevation histories** (land surface, logger sensor zero) joined by date range, so water-level elevation
  and depth to water can be recomputed from the raw logger level without overwriting the published values.
- **Junk dimension** for QA flags parsed from free-text notes, **bridge tables** for many-to-many site–program and
  visit–person relationships, a **factless fact** for site visits.

The DDL is [`loader/sql/schema.sql`](loader/sql/schema.sql).

## Tech stack

- **DuckDB 1.5** for the warehouse (one file, opened read-only by the app); optional Parquet export of every table
- **Python** loader: `python-calamine` to read the workbooks, DuckDB SQL for staging, reconciliation and marts
- **FastAPI** + Jinja templates, **Apache ECharts** (bundled) for the charts; no build step, no JavaScript framework
- **Docker Compose** behind Traefik on a small VM

## Run it locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r loader/requirements.txt -r requirements.txt

# 1. build the warehouse from a folder of YYYYMMDD_YYYYMMDD/Graph_Project_NNN.xlsx exports
scripts/build_db.sh /path/to/exports /path/to/reference      # -> data/wetlands.duckdb (about 1 minute)

# 2. start the app
uvicorn app.main:app --reload                                 # http://127.0.0.1:8000
```

The reference folder holds small CSVs taken from an annual report (site details, growing-season dates, areas and
published criteria tables), made with `scripts/reference_from_idot_report.py`. Without it the warehouse still
builds; site names and the criteria panels stay empty. Run `python -m loader.build --help` for the options
(`--parquet DIR` writes every table as Parquet too).

The monitoring data itself is not part of this repository.

## Architecture

```
exported workbooks ──► loader.extract ──► Parquet landing files ──► loader.build ──► wetlands.duckdb
                        (calamine)                                   (DuckDB SQL:        │ read-only
                                                                      raw → stg → dw →    ▼
                                                                      mart, audit)    FastAPI app ──► browser
```

The loader runs where the workbooks are; the resulting single DuckDB file is copied to the server and mounted
read-only into the container. The app keeps one DuckDB connection and opens a cursor per request.

## Deploy

```bash
git clone https://github.com/baltierra/wetlands.git && cd wetlands
cp .env.example .env && nano .env              # APP_DATA_DIR = folder that holds wetlands.duckdb
# copy data/wetlands.duckdb into that folder, then:
docker compose up -d --build
```

The compose file joins an external `proxy` network and publishes no ports; Traefik routes the host name to it.

## License

MIT for the code. Apache ECharts is bundled under the Apache License 2.0.
