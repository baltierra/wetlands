"""Wetlands DW demo: explore the DuckDB warehouse and a report-style dashboard.

Read-only. Every page and API reads the warehouse file built by loader.build.
"""
from __future__ import annotations

import csv
import io
import os
import re
from datetime import date, datetime, timedelta
from functools import lru_cache
from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.exceptions import HTTPException as StarletteHTTPException

HERE = Path(__file__).parent
DB_PATH = os.environ.get("WETLANDS_DB", str(HERE.parent / "data" / "wetlands.duckdb"))
SCHEMAS = ("dw", "mart", "audit", "raw")
CRITERIA = [("1987_5PCT", ">5% of growing season"), ("1987_12_5PCT", ">12.5% of growing season"),
            ("2010_14DAYS", "14+ consecutive days")]

app = FastAPI(title="Wetlands DW demo", docs_url=None, redoc_url=None)
app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")
templates = Jinja2Templates(directory=HERE / "templates")

_con: duckdb.DuckDBPyConnection | None = None


def con() -> duckdb.DuckDBPyConnection:
    global _con
    if _con is None:
        if not Path(DB_PATH).exists():
            raise HTTPException(503, "The warehouse file is not loaded yet.")
        _con = duckdb.connect(DB_PATH, read_only=True, config={
            "memory_limit": os.environ.get("DUCKDB_MEMORY_LIMIT", "512MB"),
            "threads": os.environ.get("DUCKDB_THREADS", "2"),
            "enable_external_access": False,
        })
    return _con


def rows(sql: str, params=None) -> list[dict]:
    cur = con().cursor()
    res = cur.execute(sql, params or [])
    cols = [d[0] for d in res.description]
    return [dict(zip(cols, r)) for r in res.fetchall()]


def one(sql: str, params=None):
    return con().cursor().execute(sql, params or []).fetchone()


def jsonable(v):
    if isinstance(v, (datetime, date)):
        return v.isoformat(sep=" ") if isinstance(v, datetime) else v.isoformat()
    if isinstance(v, float) and v != v:
        return None
    return v


def jrows(rs: list[dict]) -> list[dict]:
    return [{k: jsonable(v) for k, v in r.items()} for r in rs]


def csv_response(rs: list[dict], name: str) -> StreamingResponse:
    buf = io.StringIO()
    if rs:
        w = csv.DictWriter(buf, fieldnames=list(rs[0].keys()))
        w.writeheader()
        w.writerows(rs)
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv",
                             headers={"Content-Disposition": f'attachment; filename="{name}.csv"'})


def out(rs: list[dict], fmt: str | None, name: str):
    return csv_response(rs, name) if fmt == "csv" else JSONResponse(jrows(rs))


# ---------------------------------------------------------------- cached summaries
@lru_cache(maxsize=1)
def overview() -> dict:
    k = one("""SELECT (SELECT count(*) FROM dw.dim_site), (SELECT count(*) FROM dw.dim_station),
                      (SELECT count(*) FROM dw.fact_logger_water_level), (SELECT count(*) FROM dw.fact_manual_water_reading),
                      (SELECT count(*) FROM dw.fact_sensor_reading), (SELECT count(*) FROM dw.fact_precip_daily),
                      (SELECT count(*) FROM dw.dim_source_file), (SELECT min(first_obs_date) FROM dw.dim_site),
                      (SELECT max(last_obs_date) FROM dw.dim_site), (SELECT count(*) FROM dw.dim_visit),
                      (SELECT finished_at FROM audit.load_batch ORDER BY load_batch_id DESC LIMIT 1),
                      (SELECT release_code || ' - ' || title FROM dw.dim_release WHERE is_current)""")
    keys = ["sites", "stations", "logger", "manual", "sensor", "precip_days", "workbooks", "first", "last", "visits", "loaded", "release"]
    return dict(zip(keys, k))


@lru_cache(maxsize=1)
def site_list() -> list[dict]:
    return rows("""
        SELECT s.site_key, s.isgs_site_num, coalesce(s.site_name, 'Site ' || s.isgs_site_num) AS site_name, s.site_type, s.county,
               s.monitoring_status, s.first_obs_date, s.last_obs_date,
               coalesce((SELECT string_agg(p.program_code, ', ') FROM dw.bridge_site_program b JOIN dw.dim_program p USING (program_key)
                         WHERE b.site_key = s.site_key), '') AS programs,
               (SELECT count(*) FROM dw.dim_station st WHERE st.site_key = s.site_key) AS n_stations,
               (SELECT sum(n_logger) FROM mart.t_station_summary t WHERE t.site_key = s.site_key) AS n_logger,
               (SELECT sum(n_manual) FROM mart.t_station_summary t WHERE t.site_key = s.site_key) AS n_manual,
               EXISTS (SELECT 1 FROM dw.growing_season g WHERE g.site_key = s.site_key) AS has_growing_season
        FROM dw.dim_site s ORDER BY s.monitoring_status <> 'active', s.isgs_site_num""")


def site_by_num(num: int) -> dict:
    for s in site_list():
        if s["isgs_site_num"] == num:
            return s
    raise HTTPException(404, f"Site {num} not found")


def years_for_site(site_key: int) -> list[int]:
    return [r["y"] for r in rows("""SELECT DISTINCT d.monitoring_year y FROM mart.t_completeness c
                                     JOIN dw.dim_date d ON d.full_date = c.month WHERE c.site_key = ? ORDER BY 1 DESC""", [site_key])]


def ctx(request: Request, **kw) -> dict:
    return {"request": request, "ov": overview(), **kw}


# ---------------------------------------------------------------- pages
@app.get("/health")
def health():
    ok = Path(DB_PATH).exists()
    return {"status": "ok", "database": "loaded" if ok else "missing"}


@app.exception_handler(StarletteHTTPException)
async def http_error(request: Request, exc: HTTPException):
    if request.url.path.startswith("/api/"):
        return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
    try:
        ov = overview()
    except Exception:
        ov = {"release": "", "loaded": None}
    return templates.TemplateResponse(request, "error.html", {"request": request, "ov": ov, "status": exc.status_code,
                                                              "detail": exc.detail}, status_code=exc.status_code)


@app.get("/", response_class=HTMLResponse)
def home(request: Request):
    return templates.TemplateResponse(request, "index.html", ctx(request, sites=site_list(), page="home"))


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard(request: Request, site: int = 52, year: int | None = None):
    s = site_by_num(site)
    years = years_for_site(s["site_key"])
    if year is None or year not in years:
        year = 2026 if 2026 in years else (years[0] if years else 2026)
    choices = [x for x in site_list() if x["n_logger"]]
    return templates.TemplateResponse(request, "dashboard.html", ctx(request, site=s, year=year, years=years, sites=choices,
                                                                     criteria=CRITERIA, page="dashboard"))


@app.get("/sites/{num}", response_class=HTMLResponse)
def site_page(request: Request, num: int):
    s = site_by_num(num)
    sk = s["site_key"]
    stations = rows("""SELECT st.station_key, st.station_code, st.station_kind, st.depth_class, st.depth_class_desc,
                              st.wetland_hydrology_use, st.location_group, a.area_code, st.first_obs_date, st.last_obs_date,
                              t.n_logger, t.n_manual, t.n_sensor, t.n_precip_days, t.n_soil_temp,
                              (SELECT string_agg(DISTINCT it.instrument_type_code, ', ') FROM dw.dim_deployment d
                                 JOIN dw.dim_instrument_type it USING (instrument_type_key) WHERE d.station_key = st.station_key) AS loggers
                       FROM dw.dim_station st JOIN dw.dim_site_area a USING (site_area_key)
                       JOIN mart.t_station_summary t USING (station_key)
                       WHERE st.site_key = ? ORDER BY st.station_kind, st.code_prefix NULLS FIRST,
                             try_cast(st.nest_number AS INTEGER) NULLS LAST, st.station_code""", [sk])
    gs = rows("""SELECT calendar_year, method, start_date, end_date, length_days, note FROM dw.growing_season
                 WHERE site_key = ? AND (calendar_year = (SELECT max(calendar_year) FROM dw.growing_season WHERE site_key = ?))
                 ORDER BY method""", [sk, sk])
    areas = rows("""SELECT c.criterion_code, f.area_ha, f.area_ac, f.calendar_year FROM dw.fact_wetland_hydrology_area f
                    JOIN dw.dim_hydrology_criterion c USING (criterion_key) WHERE f.site_key = ? ORDER BY c.criterion_key""", [sk])
    visits = rows("""SELECT d.monitoring_year_label AS my, count(*) n FROM dw.dim_visit v JOIN dw.dim_date d ON d.full_date = v.visit_start_date
                     WHERE v.site_key = ? GROUP BY ALL ORDER BY my""", [sk])
    meta = one("SELECT road_project, fa_number, sequence_number, target_compensation_area_ha FROM dw.dim_site WHERE site_key = ?", [sk])
    return templates.TemplateResponse(request, "site.html", ctx(request, site=s, stations=stations, gs=gs, areas=areas, visits=visits,
                                                                meta=meta, page="sites"))


@app.get("/stations/{key}", response_class=HTMLResponse)
def station_page(request: Request, key: int):
    st = rows("""SELECT st.*, s.isgs_site_num, coalesce(s.site_name, 'Site ' || s.isgs_site_num) site_name, a.area_code, t.*
                 FROM dw.dim_station st JOIN dw.dim_site s USING (site_key) JOIN dw.dim_site_area a USING (site_area_key)
                 JOIN mart.t_station_summary t USING (station_key) WHERE st.station_key = ?""", [key])
    if not st:
        raise HTTPException(404, "Station not found")
    st = st[0]
    lse = rows("""SELECT valid_from_date, valid_to_date, lse_m, n_supporting_readings, origin FROM dw.station_elevation_history
                  WHERE station_key = ? ORDER BY valid_from_date""", [key])
    zero = rows("""SELECT it.instrument_type_code, valid_from_ts, valid_to_ts, sensor_zero_elev_m, n_supporting_obs
                   FROM dw.sensor_offset_history JOIN dw.dim_instrument_type it USING (instrument_type_key)
                   WHERE station_key = ? ORDER BY valid_from_ts""", [key])
    downloads = rows("""SELECT instrument_type_code, download_date, first_obs_ts, last_obs_ts, n_observations, expected_obs,
                               round(100 * completeness, 1) AS completeness_pct
                        FROM mart.t_download_qa WHERE station_key = ? ORDER BY first_obs_ts DESC LIMIT 400""", [key])
    wq = rows("""SELECT w.monitoring_year, w.parameter_code, w.unit, w.n, w.mean, w.minimum, w.median, w.maximum
                 FROM mart.t_wq_summary w WHERE station_key = ? ORDER BY parameter_code, monitoring_year""", [key])
    flags = rows("""SELECT q.category, count(*) n FROM dw.fact_logger_water_level f JOIN dw.dim_qa_flag q USING (qa_flag_key)
                    WHERE f.station_key = ? AND q.qa_flag_key <> 0 GROUP BY 1 ORDER BY 2 DESC""", [key])
    return templates.TemplateResponse(request, "station.html", ctx(request, st=st, lse=lse, zero=zero, downloads=downloads,
                                                                   wq=wq, flags=flags, page="sites"))


@app.get("/quality", response_class=HTMLResponse)
def quality(request: Request):
    d = dict(
        batch=rows("SELECT * FROM audit.load_batch ORDER BY load_batch_id DESC LIMIT 1"),
        releases=rows("SELECT release_code, title, method, created_at, created_by, description, is_current FROM dw.dim_release"),
        recompute=rows("""SELECT station_kind, instrument_type_code, n, 100.0 * n_wle_2mm / n AS wle_2mm,
                                 100.0 * n_dtw_2mm / n AS dtw_2mm, 100.0 * n_dtw_1cm / n AS dtw_1cm FROM mart.t_recompute_check ORDER BY n DESC"""),
        recompute_all=one("""SELECT sum(n), 100.0 * sum(n_wle_2mm) / sum(n), 100.0 * sum(n_dtw_1cm) / sum(n) FROM mart.t_recompute_check"""),
        wells=rows("""SELECT criterion_code, count(*) FILTER (WHERE result = 'agrees') agrees, count(*) FILTER (WHERE result = 'differs') differs,
                             count(*) FILTER (WHERE result LIKE 'no %') no_data FROM mart.t_report_check_wells GROUP BY 1 ORDER BY 1"""),
        wells_diff=rows("""SELECT isgs_site_num, location_id, criterion_code, published, computed, longest_run_days
                           FROM mart.t_report_check_wells WHERE result = 'differs' ORDER BY 1, 2, 3"""),
        gauges=rows("""SELECT isgs_site_num, gauge_id, criterion_code, published_m, computed_m, diff_m FROM mart.t_report_check_gauges
                       WHERE published_m IS NOT NULL ORDER BY 1, 2, 3"""),
        conflicts=rows("""SELECT fact_table, count(DISTINCT natural_key) AS n_keys, count(*) AS n_versions
                          FROM audit.value_conflict GROUP BY 1 ORDER BY 1"""),
        conflict_sites=rows("""SELECT split_part(natural_key, '|', 1)::INTEGER site, count(DISTINCT natural_key) AS n_keys
                               FROM audit.value_conflict WHERE fact_table = 'fact_logger_water_level' GROUP BY 1 ORDER BY 2 DESC LIMIT 12"""),
        flags=rows("""SELECT q.category, q.value_excluded, q.hydro_interpretation, count(DISTINCT q.qa_flag_key) notes,
                             (SELECT count(*) FROM dw.fact_logger_water_level f WHERE f.qa_flag_key IN
                               (SELECT qa_flag_key FROM dw.dim_qa_flag q2 WHERE q2.category = q.category)) AS readings
                      FROM dw.dim_qa_flag q WHERE q.qa_flag_key <> 0 GROUP BY ALL ORDER BY readings DESC"""),
        anomalies=rows("SELECT check_code, action, count(*) n, any_value(detail) detail FROM audit.anomaly GROUP BY ALL ORDER BY n DESC"),
        sheets=rows("""SELECT family, loaded, count(*) AS n_sheets, sum(nrows) AS n_rows FROM audit.sheet_inventory GROUP BY ALL ORDER BY loaded DESC, n_rows DESC"""),
        rules=rows("SELECT rule_id, title, description FROM audit.reconciliation_rule ORDER BY rule_id"),
    )
    return templates.TemplateResponse(request, "quality.html", ctx(request, page="quality", **d))


@app.get("/model", response_class=HTMLResponse)
def model(request: Request):
    return templates.TemplateResponse(request, "model.html", ctx(request, page="model"))


# ---------------------------------------------------------------- explore (table browser)
@lru_cache(maxsize=1)
def table_catalog() -> list[dict]:
    rs = rows("""
        WITH t AS (SELECT schema_name, table_name, estimated_size AS n, 'table' AS kind FROM duckdb_tables()
                   WHERE schema_name IN ('dw', 'mart', 'audit', 'raw')
                   UNION ALL SELECT schema_name, view_name, NULL, 'view' FROM duckdb_views()
                   WHERE schema_name IN ('dw', 'mart', 'audit', 'raw') AND NOT internal)
        SELECT t.*, d.description, coalesce(d.phase2, FALSE) phase2 FROM t
        LEFT JOIN audit.table_doc d USING (schema_name, table_name)""")
    order = {s: i for i, s in enumerate(SCHEMAS)}
    rs.sort(key=lambda r: (order[r["schema_name"]], r["kind"] != "table", r["table_name"]))
    return rs


def check_table(schema: str, table: str) -> dict:
    for t in table_catalog():
        if t["schema_name"] == schema and t["table_name"] == table:
            return t
    raise HTTPException(404, f"No table {schema}.{table}")


def table_columns(schema: str, table: str) -> list[dict]:
    return rows("""SELECT column_name, data_type FROM information_schema.columns
                   WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position""", [schema, table])


def filtered_query(schema: str, table: str, params: dict):
    cols = {c["column_name"]: c["data_type"] for c in table_columns(schema, table)}
    where, args = [], []
    for i in range(1, 4):
        col, val = params.get(f"f{i}"), params.get(f"v{i}")
        if not col or val is None or val == "" or col not in cols:
            continue
        typ = cols[col].upper()
        if any(t in typ for t in ("INT", "DOUBLE", "DECIMAL", "FLOAT", "REAL")) and re.fullmatch(r"-?\d+(\.\d+)?", val.strip()):
            where.append(f'"{col}" = ?'); args.append(float(val))
        elif typ == "BOOLEAN" and val.lower() in ("true", "false"):
            where.append(f'"{col}" = ?'); args.append(val.lower() == "true")
        else:
            where.append(f'CAST("{col}" AS VARCHAR) ILIKE ?'); args.append(f"%{val.strip()}%")
    sort = params.get("sort") if params.get("sort") in cols else None
    direction = "DESC" if params.get("dir") == "desc" else "ASC"
    sql = f'FROM "{schema}"."{table}"' + (" WHERE " + " AND ".join(where) if where else "")
    order = f' ORDER BY "{sort}" {direction} NULLS LAST' if sort else ""
    return sql, order, args, list(cols.items())


@app.get("/explore", response_class=HTMLResponse)
def explore(request: Request):
    return templates.TemplateResponse(request, "explore.html", ctx(request, tables=table_catalog(), page="explore"))


@app.get("/explore/{schema}/{table}.csv")
def explore_csv(request: Request, schema: str, table: str):
    check_table(schema, table)
    sql, order, args, cols = filtered_query(schema, table, dict(request.query_params))
    limit = 1_000_000

    def gen():
        cur = con().cursor()
        res = cur.execute(f"SELECT * {sql}{order} LIMIT {limit}", args)
        buf = io.StringIO(); w = csv.writer(buf)
        w.writerow([c for c, _ in cols]); yield buf.getvalue()
        while True:
            chunk = res.fetchmany(20000)
            if not chunk:
                break
            buf = io.StringIO(); w = csv.writer(buf)
            w.writerows([[jsonable(v) for v in r] for r in chunk]); yield buf.getvalue()
    return StreamingResponse(gen(), media_type="text/csv",
                             headers={"Content-Disposition": f'attachment; filename="{schema}.{table}.csv"'})


@app.get("/explore/{schema}/{table}", response_class=HTMLResponse)
def explore_table(request: Request, schema: str, table: str, page: int = 1):
    meta = check_table(schema, table)
    p = dict(request.query_params)
    sql, order, args, cols = filtered_query(schema, table, p)
    size = 100
    page = max(1, page)
    total = one(f"SELECT count(*) {sql}", args)[0]
    data = con().cursor().execute(f"SELECT * {sql}{order} LIMIT {size} OFFSET {(page - 1) * size}", args).fetchall()
    data = [[jsonable(v) for v in r] for r in data]
    return templates.TemplateResponse(request, "table.html", ctx(request, meta=meta, cols=cols, data=data, total=total, pageno=page,
                                                                 size=size, q=p, pages=max(1, -(-total // size)), page="explore"))


# ---------------------------------------------------------------- dashboard APIs
def my_window(year: int) -> tuple[date, date]:
    return date(year - 1, 9, 1), date(year, 8, 31)


@app.get("/api/site/{num}/options")
def api_site_options(num: int, year: int):
    s = site_by_num(num)
    sk = s["site_key"]
    start, end = my_window(year)
    wells = rows("""SELECT st.station_key, st.station_code, st.location_group, st.depth_class, h.n
                    FROM (SELECT station_key, count(*) n FROM mart.t_hydrograph_daily
                          WHERE d BETWEEN ? AND ? AND series = 'logger' GROUP BY 1) h JOIN dw.dim_station st USING (station_key)
                    WHERE st.site_key = ? AND st.station_kind = 'GW_WELL'
                    ORDER BY st.wetland_hydrology_use <> 'yes', st.code_prefix NULLS FIRST,
                             try_cast(st.nest_number AS INTEGER) NULLS LAST, st.station_code""", [start, end, sk])
    gauges = rows("""SELECT st.station_key, st.station_code, count(*) n FROM mart.t_hydrograph_daily h JOIN dw.dim_station st USING (station_key)
                     WHERE st.site_key = ? AND st.station_kind = 'SW_GAUGE' AND h.d BETWEEN ? AND ? AND h.series = 'logger'
                     GROUP BY ALL ORDER BY st.station_code""", [sk, start, end])
    gs = rows("""SELECT method, start_date, end_date, length_days FROM dw.growing_season WHERE site_key = ? AND calendar_year = ?""", [sk, year])
    return {"wells": jrows(wells), "gauges": jrows(gauges), "growing_season": jrows(gs),
            "window": [start.isoformat(), end.isoformat()]}


@app.get("/api/hydrograph")
def api_hydrograph(station: int, start: date | None = None, end: date | None = None, daily: bool = False, format: str | None = None):
    if start is None or end is None:
        r = one("SELECT min(d), max(d) FROM mart.t_hydrograph_daily WHERE station_key = ?", [station])
        start, end = r[0], r[1]
    if start is None:
        return {"logger": [], "manual": [], "daily": True}
    use_daily = daily or (end - start).days > 400
    if use_daily:
        rs = rows("""SELECT strftime(d, '%Y-%m-%d') t, series, round(dtw_mean, 3) dtw, round(dtw_min, 3) dtw_min, round(dtw_max, 3) dtw_max,
                            round(wle_mean, 3) wle, n FROM mart.t_hydrograph_daily
                     WHERE station_key = ? AND d BETWEEN ? AND ? ORDER BY d""", [station, start, end])
    else:
        rs = rows("""SELECT strftime(obs_ts, '%Y-%m-%d %H:%M') t, series, round(depth_to_water_m, 3) dtw, round(water_level_elev_m, 3) wle,
                            read_status_key, qa_flag_key FROM mart.t_hydrograph
                     WHERE station_key = ? AND obs_ts >= ? AND obs_ts < ? + INTERVAL 1 DAY ORDER BY obs_ts""", [station, start, end])
    if format == "csv":
        return csv_response(rs, f"hydrograph_{station}")
    return {"daily": use_daily, "logger": jrows([r for r in rs if r["series"] == "logger"]),
            "manual": jrows([r for r in rs if r["series"] == "manual"])}


@app.get("/api/criteria")
def api_criteria(site: int, year: int, format: str | None = None):
    s = site_by_num(site)
    rs = rows("""SELECT l.location_id, l.criterion_code, l.meets_criterion, l.longest_run_days,
                        r.published, r.result
                 FROM mart.t_location_criteria l
                 LEFT JOIN mart.t_report_check_wells r ON r.isgs_site_num = ? AND r.dw_location_id = l.location_id
                       AND r.criterion_code = l.criterion_code AND l.year = 2026
                 WHERE l.site_key = ? AND l.year = ?
                 ORDER BY regexp_extract(l.location_id, '^([0-9]+)-', 1), try_cast(regexp_extract(l.location_id, '([0-9]+)[A-Z]', 1) AS INTEGER),
                          l.location_id""", [site, s["site_key"], year])
    gs = rows("""SELECT g.method, g.length_days, c.criterion_code, c.min_pct_growing_season, c.min_consecutive_days,
                        coalesce(c.min_consecutive_days, ceil(g.length_days * c.min_pct_growing_season / 100.0)) AS days_needed
                 FROM dw.growing_season g JOIN dw.dim_hydrology_criterion c ON c.growing_season_method = g.method
                 WHERE g.site_key = ? AND g.calendar_year = ? ORDER BY c.criterion_key""", [s["site_key"], year])
    if format == "csv":
        return csv_response(rs, f"criteria_site{site}_{year}")
    return {"rows": jrows(rs), "needed": jrows(gs)}


@app.get("/api/gauge")
def api_gauge(station: int, year: int, format: str | None = None):
    start, end = my_window(year)
    series = rows("""SELECT strftime(d, '%Y-%m-%d') t, round(wle_min, 3) wle_min, round(wle_mean, 3) wle, round(wle_max, 3) wle_max
                     FROM mart.t_hydrograph_daily WHERE station_key = ? AND series = 'logger' AND d BETWEEN ? AND ? ORDER BY d""",
                  [station, start, end])
    manual = rows("""SELECT strftime(d, '%Y-%m-%d') t, round(wle_mean, 3) wle FROM mart.t_hydrograph_daily
                     WHERE station_key = ? AND series = 'manual' AND d BETWEEN ? AND ? AND wle_mean IS NOT NULL ORDER BY d""",
                  [station, start, end])
    crit = rows("""SELECT g.criterion_code, round(g.criterion_elevation_m, 2) elev_m, r.published_m
                   FROM mart.t_gauge_criterion_elevation g JOIN dw.dim_station s USING (station_key) JOIN dw.dim_site d ON d.site_key = s.site_key
                   LEFT JOIN mart.t_report_check_gauges r ON r.isgs_site_num = d.isgs_site_num AND r.criterion_code = g.criterion_code
                        AND list_contains(string_split(replace(r.gauge_id, '*', ''), '/'), s.station_code) AND g.year = 2026
                   WHERE g.station_key = ? AND g.year = ? ORDER BY g.criterion_code""", [station, year])
    if format == "csv":
        return csv_response(series, f"gauge_{station}_{year}")
    return {"series": jrows(series), "manual": jrows(manual), "criteria": jrows(crit)}


@app.get("/api/precip")
def api_precip(site: int, year: int, format: str | None = None):
    s = site_by_num(site)
    have = [r["y"] for r in rows("""SELECT DISTINCT d.monitoring_year y FROM dw.fact_precip_daily f JOIN dw.dim_date d USING (date_key)
                                    WHERE f.site_key = ? ORDER BY 1""", [s["site_key"]])]
    shown = year if year in have else (max([y for y in have if y <= year], default=None) or (have[-1] if have else None))
    rs = [] if shown is None else rows("""SELECT st.station_code, d.month_of_monitoring_year m, strftime(min(d.full_date), '%b %Y') AS month_label,
                        round(sum(f.precip_in), 2) precip_in, count(*) n_days, bool_or(f.is_suspect) suspect,
                        string_agg(DISTINCT f.derivation, ', ') derivation
                 FROM dw.fact_precip_daily f JOIN dw.dim_date d USING (date_key) JOIN dw.dim_station st USING (station_key)
                 WHERE f.site_key = ? AND d.monitoring_year = ? GROUP BY ALL ORDER BY st.station_code, m""", [s["site_key"], shown])
    if format == "csv":
        return csv_response(rs, f"precip_site{site}_MY{shown}")
    return {"rows": jrows(rs), "year": shown, "requested": year, "years": have}


@app.get("/api/completeness")
def api_completeness(site: int, year: int, years: int = 3, format: str | None = None):
    s = site_by_num(site)
    start = date(year - years, 9, 1)
    end = date(year, 8, 31)
    rs = rows("""SELECT st.station_code, st.station_kind, strftime(c.month, '%Y-%m') AS "month", c.n_obs, c.expected,
                        round(c.completeness, 3) completeness
                 FROM mart.t_completeness c JOIN dw.dim_station st USING (station_key)
                 WHERE c.site_key = ? AND c.month BETWEEN ? AND ?
                 ORDER BY st.station_kind, st.code_prefix NULLS FIRST, try_cast(st.nest_number AS INTEGER) NULLS LAST, st.station_code, month""",
              [s["site_key"], start, end])
    months = []
    m = start
    while m <= end:
        months.append(m.strftime("%Y-%m"))
        m = (m.replace(day=28) + timedelta(days=4)).replace(day=1)
    if format == "csv":
        return csv_response(rs, f"completeness_site{site}_MY{year}")
    return {"rows": jrows(rs), "months": months}


@app.get("/api/wq")
def api_wq(station: int, format: str | None = None):
    rs = rows("""SELECT strftime(CAST(obs_ts AS DATE), '%Y-%m-%d') t, round(avg(value), 1) spc
                 FROM dw.fact_sensor_reading f JOIN dw.dim_parameter p USING (parameter_key) JOIN dw.dim_qa_flag q USING (qa_flag_key)
                 WHERE f.station_key = ? AND p.parameter_code = 'SPC' AND NOT q.value_excluded GROUP BY 1 ORDER BY 1""", [station])
    if format == "csv":
        return csv_response(rs, f"spc_daily_{station}")
    return {"rows": jrows(rs)}
