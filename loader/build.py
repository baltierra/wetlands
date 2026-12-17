"""Step 2 of the load: build the DuckDB warehouse (release 1.0) from the Parquet landing files.

    python -m loader.build --work /path/to/work --reference /path/to/reference --out data/wetlands.duckdb

* creates the schema from loader/sql/schema.sql (draft v2 dimensional model)
* raw (bronze)  <- every row of every workbook version, with lineage
* stg (silver)  <- normalised codes, dates, statuses; version selection (rules R-01, R-09)
* dw  (gold)    <- conformed dimensions and facts, release 1.0 = values as published (R-03)
* mart          <- the schema's views, plus mart.t_* tables saved from them for the web app
* audit         <- load batch, rules, version conflicts, anomalies, published report values

The reference folder holds small CSVs taken from the annual reports (site details, growing
seasons, areas meeting criteria, published criteria tables). Without it the build still runs;
site names and growing seasons are then left empty.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import time
from pathlib import Path

import duckdb
import pandas as pd

HERE = Path(__file__).parent
T0 = time.time()


def log(msg: str) -> None:
    print(f"[{time.time() - T0:6.0f}s] {msg}", flush=True)


MACROS = r"""
CREATE OR REPLACE TEMP MACRO station(c) AS
  regexp_replace(regexp_replace(upper(replace(regexp_replace(trim(c::VARCHAR),
    '_(M|DVR|L[0-9]?|INS|AQT|AXM|DEC|SOL|staff|Staff|STAFF)$',''),' ','')),
    '^([0-9][0-9])-([0-9])([A-Z])','\1-0\2\3'),'^ST_','');
CREATE OR REPLACE TEMP MACRO suffix(c) AS
  nullif(upper(regexp_extract(trim(c::VARCHAR),'_(M|DVR|L[0-9]?|INS|AQT|AXM|DEC|SOL|staff|Staff|STAFF)$',1)),'');
CREATE OR REPLACE TEMP MACRO num(s) AS try_cast(s AS DOUBLE);
CREATE OR REPLACE TEMP MACRO xts(s) AS coalesce(try_cast(s AS TIMESTAMP),
  CASE WHEN try_cast(s AS DOUBLE) BETWEEN 20000 AND 80000
       THEN TIMESTAMP '1899-12-30' + to_microseconds(CAST(round(try_cast(s AS DOUBLE) * 86400) AS BIGINT) * 1000000) END);
CREATE OR REPLACE TEMP MACRO xtime(s) AS coalesce(try_cast(s AS TIME), CAST(try_cast(s AS TIMESTAMP) AS TIME),
  CASE WHEN try_cast(s AS DOUBLE) >= 0 AND try_cast(s AS DOUBLE) < 1
       THEN TIME '00:00:00' + to_microseconds(CAST(round(try_cast(s AS DOUBLE) * 86400) AS BIGINT) * 1000000) END);
CREATE OR REPLACE TEMP MACRO dkey(d) AS CAST(strftime(d, '%Y%m%d') AS INTEGER);
"""


class Builder:
    def __init__(self, a):
        self.a = a
        self.raw = a.work / "raw"
        self.batch = None

    # ------------------------------------------------------------------ helpers
    def x(self, sql: str, *params):
        # staging (silver) tables are temporary: they never reach the warehouse file unless --keep-staging
        sql = re.sub(r"CREATE TABLE stg\.", f"CREATE {'' if self.a.keep_staging else 'TEMP '}TABLE stg_", sql)
        sql = re.sub(r"\bstg\.(\w+)", r"stg_\1", sql)
        return self.con.execute(sql, params if params else None)

    def q1(self, sql: str):
        return self.x(sql).fetchone()[0]

    def rp(self, fam: str) -> str:
        return f"read_parquet('{(self.raw / fam).as_posix()}/*.parquet', union_by_name=true)"

    def cols(self, fam: str) -> set[str]:
        if not (self.raw / fam).exists():
            return set()
        return {r[0] for r in self.con.execute(f"DESCRIBE SELECT * FROM {self.rp(fam)}").fetchall()}

    def c(self, cols: set[str], *names: str) -> str:
        """First existing column (quoted), coalesced across alternatives; NULL if none exist."""
        have = [f'"{n}"' for n in names if n in cols]
        if not have:
            return "NULL"
        return have[0] if len(have) == 1 else f"coalesce({', '.join(have)})"

    # ------------------------------------------------------------------ steps
    def setup(self):
        self.a.out.parent.mkdir(parents=True, exist_ok=True)
        out_tmp = self.a.out.parent / "building.duckdb"
        if out_tmp.exists():
            out_tmp.unlink()
        self.out_tmp = out_tmp
        self.con = duckdb.connect(str(out_tmp))
        tmpdir = self.a.work / "duckdb_tmp"
        tmpdir.mkdir(parents=True, exist_ok=True)
        self.x(f"SET memory_limit='{self.a.memory}'; SET threads={self.a.threads}; "
               f"SET preserve_insertion_order=false; SET temp_directory='{tmpdir.as_posix()}'")
        self.x((HERE / "sql" / "schema.sql").read_text())
        self.x(MACROS)
        self.x("CREATE SCHEMA IF NOT EXISTS ref")
        self.batch = self.q1(
            f"INSERT INTO audit.load_batch (started_by, source_root, n_files, status, notes) "
            f"VALUES ('{self.a.by}', 'Graph_Project exports', NULL, 'running', 'release 1.0 build') RETURNING load_batch_id")
        self.x(f"UPDATE dw.dim_release SET created_by = '{self.a.by}', created_at = current_timestamp::TIMESTAMP WHERE release_key = 1")
        log("schema created")

    def reference(self):
        r = self.a.reference
        def load(name, table):
            p = r / name if r else None
            if p and p.exists():
                self.x(f"CREATE OR REPLACE TABLE ref.{table} AS SELECT * FROM read_csv_auto('{p.as_posix()}', header=true, all_varchar=false)")
                return True
            return False
        self.has_sites = load("sites.csv", "sites")
        self.has_gs = load("growing_season.csv", "growing_season")
        self.has_area = load("hydrology_area_2026.csv", "hydrology_area")
        self.has_rw = load("report_well_criteria_2026.csv", "report_well_criteria")
        self.has_rg = load("report_gauge_criteria_2026.csv", "report_gauge_criteria")
        if not self.has_sites:
            self.x("CREATE TABLE ref.sites (isgs_site_num INTEGER, site_name VARCHAR, site_type VARCHAR, road_project VARCHAR, "
                   "fa_number VARCHAR, sequence_number VARCHAR, county VARCHAR, program_code VARCHAR, monitoring_status VARCHAR)")
        log(f"reference data: sites={self.has_sites} growing_season={self.has_gs} areas={self.has_area} report_tables={self.has_rw}")

    def source_files(self):
        meta = json.loads((self.a.work / "workbooks.json").read_text())
        rows = []
        for m in meta:
            folder, name = m["file"].split("/", 1)
            low = name.lower()
            variant = "baro_variant" if "baro" in low else ("archive" if "archive" in low else "standard")
            rows.append(dict(file_path=m["file"], folder_name=folder,
                             isgs_site_num=int(re.search(r"Graph_Project_(\d+)", name).group(1)),
                             ws=pd.to_datetime(folder[:8]).date(), we=pd.to_datetime(folder[9:17]).date(),
                             created=m["created"], modified=m["modified"], creator=m["creator"],
                             lmb=m["last_modified_by"], variant=variant, sha=m["sha256"]))
        self.con.register("wb_df", pd.DataFrame(rows))
        self.x(f"""
            INSERT INTO dw.dim_source_file
            SELECT row_number() OVER (ORDER BY w.file_path), w.file_path, 'graph_export', s.program_code, w.folder_name,
                   w.isgs_site_num, w.ws, w.we,
                   CAST(try_cast(w.created AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS TIMESTAMP),
                   CAST(try_cast(w.modified AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS TIMESTAMP),
                   w.creator, w.lmb, w.variant,
                   row_number() OVER (PARTITION BY w.isgs_site_num ORDER BY (w.variant <> 'standard'),
                                      try_cast(w.modified AS TIMESTAMPTZ) DESC NULLS LAST, w.we DESC, w.file_path),
                   w.sha, {self.batch}
            FROM wb_df w LEFT JOIN ref.sites s ON s.isgs_site_num = w.isgs_site_num""")
        self.x("UPDATE audit.load_batch SET n_files = (SELECT count(*) FROM dw.dim_source_file) WHERE load_batch_id = ?", self.batch)
        # sheet inventory (what was and was not loaded, rule R-10)
        inv = [dict(file_path=m["file"], **s) for m in meta for s in m["sheets"]]
        self.con.register("inv_df", pd.DataFrame(inv))
        self.x("CREATE TABLE audit.sheet_inventory AS SELECT f.source_file_key, i.sheet AS sheet_name, i.family, i.nrows, i.loaded "
               "FROM inv_df i JOIN dw.dim_source_file f USING (file_path)")
        log(f"dim_source_file: {self.q1('SELECT count(*) FROM dw.dim_source_file')} workbooks")

    def raw_tables(self):
        b = self.batch
        J = "JOIN dw.dim_source_file f ON f.file_path = r._file"
        # manual readings
        parts = []
        for fam in ["WLE_GW", "DTW_GW", "WLE_SW", "DTW_SW"]:
            cs = self.cols(fam)
            if not cs:
                continue
            parts.append(f"""SELECT f.source_file_key, r._sheet, r._layout, {self.c(cs,'ISGS_Num')}, {self.c(cs,'Code')},
                {self.c(cs,'DT','Date')}, {self.c(cs,'Time')}, {self.c(cs,'LevelX')}, {self.c(cs,'Status')}, {self.c(cs,'Note')}, {b}
                FROM {self.rp(fam)} r {J}""")
        self.x("INSERT INTO raw.manual_reading " + " UNION ALL ".join(parts))
        # logger readings
        for fam in ["GWl", "SWl", "GWlq", "SWlq"]:
            cs = self.cols(fam)
            if not cs:
                continue
            n = lambda *k: f"num({self.c(cs, *k)})" if self.c(cs, *k) != "NULL" else "NULL::DOUBLE"
            self.x(f"""INSERT INTO raw.logger_reading
                SELECT f.source_file_key, '{fam}', {self.c(cs,'ISGS_Num')}, {self.c(cs,'Code')}, xts({self.c(cs,'Timestamp')}),
                       {n('WL')}, {n('WLE')}, {n('DTW')}, {n('T','Temperature')}, {n('Spc')}, {n('TDS')}, {n('TRB')},
                       {n('DO')}, {n('DOS')}, {n('ORP')}, {n('PH')},
                       CAST(xts({self.c(cs,'Visit Date')}) AS DATE), {self.c(cs,'DL Time')}, {self.c(cs,'Note')}, {b}
                FROM {self.rp(fam)} r {J}""")
        cs = self.cols("STMl")
        if cs:
            self.x(f"""INSERT INTO raw.soil_moisture_reading SELECT f.source_file_key, r.Code, xts(r.Timestamp),
                num({self.c(cs,'Level1')}), num({self.c(cs,'Level2')}), num({self.c(cs,'Level3')}), num({self.c(cs,'Level4')}),
                num({self.c(cs,'Level5')}), num({self.c(cs,'Temperature','T')}), CAST(xts({self.c(cs,'Visit Date')}) AS DATE),
                {self.c(cs,'DL Time')}, {b} FROM {self.rp('STMl')} r {J}""")
        cs = self.cols("RD_BARl")
        if cs:
            self.x(f"""INSERT INTO raw.baro_reading SELECT f.source_file_key, r.Code, xts(r.Timestamp), num({self.c(cs,'Baro','Level')}),
                num({self.c(cs,'T','Temperature')}), CAST(xts({self.c(cs,'Visit Date')}) AS DATE), {self.c(cs,'DL Time')}, {b}
                FROM {self.rp('RD_BARl')} r {J}""")
        cs = self.cols("PPTl")
        if cs:
            self.x(f"""INSERT INTO raw.precip_tip SELECT f.source_file_key, r.Code, xts(r.Timestamp), num({self.c(cs,'Level')}),
                CAST(xts({self.c(cs,'Visit Date')}) AS DATE), {self.c(cs,'DL Time')}, {b} FROM {self.rp('PPTl')} r {J}""")
        for fam, col in [("PPTl-Da", "Day"), ("PPTl-Mo", "Month"), ("PPTl-Yr", "Year")]:
            cs = self.cols(fam)
            if cs:
                self.x(f"""INSERT INTO raw.precip_total SELECT f.source_file_key, r._sheet, r.Code, {self.c(cs, col)},
                    num({self.c(cs,'Total')}), {b} FROM {self.rp(fam)} r {J}""")
        cs = self.cols("RD_VST")
        if cs:
            self.x(f"""INSERT INTO raw.site_visit SELECT f.source_file_key, {self.c(cs,'ISGS_Num')}, CAST(xts({self.c(cs,'DT')}) AS DATE),
                {self.c(cs,'By')}, {self.c(cs,'Note')}, {b} FROM {self.rp('RD_VST')} r {J}""")
        cs = self.cols("RD_ST")
        if cs:
            self.x(f"""INSERT INTO raw.soil_temperature SELECT f.source_file_key, {self.c(cs,'ISGS_Num')}, {self.c(cs,'Code')},
                CAST(xts({self.c(cs,'DT')}) AS DATE), {self.c(cs,'LevelX')}, {b} FROM {self.rp('RD_ST')} r {J}""")
        for t in ["manual_reading", "logger_reading", "soil_moisture_reading", "baro_reading", "precip_tip",
                  "precip_total", "site_visit", "soil_temperature"]:
            log(f"raw.{t}: {self.q1(f'SELECT count(*) FROM raw.{t}'):,} rows")

    def staging(self):
        F = "JOIN dw.dim_source_file f USING (source_file_key)"
        # every raw code with the kind of station it belongs to
        self.x(f"""CREATE TABLE stg.code AS
            SELECT DISTINCT f.isgs_site_num AS site, code_raw, kind, source_file_key FROM (
              SELECT source_file_key, code_raw, CASE WHEN sheet_name ILIKE '%GW%' THEN 'GW_WELL' ELSE 'SW_GAUGE' END kind FROM raw.manual_reading
              UNION ALL SELECT source_file_key, code_raw, CASE WHEN sheet_name LIKE 'GW%' THEN 'GW_WELL' ELSE 'SW_GAUGE' END FROM raw.logger_reading
              UNION ALL SELECT source_file_key, code_raw, 'RAIN_GAUGE' FROM raw.precip_tip
              UNION ALL SELECT source_file_key, code_raw, 'RAIN_GAUGE' FROM raw.precip_total
              UNION ALL SELECT source_file_key, code_raw, 'BAROMETER' FROM raw.baro_reading
              UNION ALL SELECT source_file_key, code_raw, 'SOIL_MOISTURE' FROM raw.soil_moisture_reading
              UNION ALL SELECT source_file_key, code_raw, 'SOIL_TEMPERATURE' FROM raw.soil_temperature
            ) {F} WHERE code_raw IS NOT NULL AND trim(code_raw) <> ''""")
        self.x("""CREATE TABLE stg.station AS
            WITH s AS (SELECT DISTINCT site, station(code_raw) AS code, kind FROM stg.code),
            p AS (SELECT *, regexp_extract(code, '^(?:([0-9]{1,2})-)?([0-9]+)(VS|S|U|M|L|D)(R([0-9]*))?$', ['pre','nest','depth','r','rn']) m FROM s)
            SELECT site, code, kind,
                   nullif(regexp_extract(code, '^([0-9]{1,2})-', 1), '') AS code_prefix,
                   CASE WHEN kind = 'GW_WELL' THEN nullif(m.nest, '') END AS nest,
                   CASE WHEN kind = 'GW_WELL' THEN nullif(m.depth, '') END AS depth,
                   CASE WHEN kind = 'GW_WELL' AND m.r <> '' THEN coalesce(try_cast(nullif(m.rn,'') AS INTEGER), 1) ELSE 0 END AS rep,
                   CASE WHEN kind = 'GW_WELL' AND m.depth <> '' THEN coalesce(nullif(m.pre,'') || '-', '') || m.nest || m.depth END AS base
            FROM p""")
        # monitored areas: Site 99 code prefixes are its areas; every site also has MAIN
        self.x("""CREATE TABLE stg.area AS
            SELECT DISTINCT isgs_site_num AS site, 'MAIN' AS area_code, 'Whole site' AS area_name FROM dw.dim_source_file
            UNION SELECT DISTINCT site, code_prefix, 'Area ' || code_prefix FROM stg.station WHERE site = 99 AND code_prefix IS NOT NULL""")
        log(f"stg.station: {self.q1('SELECT count(*) FROM stg.station')} stations")

    def dimensions(self):
        self.x("""INSERT INTO dw.dim_site (site_key, isgs_site_num, site_name, site_type, county, road_project, fa_number, sequence_number,
                                         target_compensation_area_ha, monitoring_status)
            SELECT row_number() OVER (ORDER BY n), n, s.site_name, s.site_type, s.county, s.road_project, s.fa_number,
                   CAST(s.sequence_number AS VARCHAR),
                   (SELECT max(target_compensation_area_ha) FROM ref.hydrology_area h WHERE h.isgs_site_num = n) ,
                   coalesce(s.monitoring_status, 'not in the 2026 IDOT report')
            FROM (SELECT DISTINCT isgs_site_num n FROM dw.dim_source_file) LEFT JOIN ref.sites s ON s.isgs_site_num = n""") \
            if self.has_area else \
            self.x("""INSERT INTO dw.dim_site (site_key, isgs_site_num, site_name, site_type, county, road_project, fa_number, sequence_number, monitoring_status)
            SELECT row_number() OVER (ORDER BY n), n, s.site_name, s.site_type, s.county, s.road_project, s.fa_number,
                   CAST(s.sequence_number AS VARCHAR), coalesce(s.monitoring_status, 'not in the 2026 IDOT report')
            FROM (SELECT DISTINCT isgs_site_num n FROM dw.dim_source_file) LEFT JOIN ref.sites s ON s.isgs_site_num = n""")
        self.x("""INSERT INTO dw.bridge_site_program SELECT d.site_key, p.program_key FROM ref.sites s
                  JOIN dw.dim_site d ON d.isgs_site_num = s.isgs_site_num JOIN dw.dim_program p ON p.program_code = s.program_code""")
        self.x("""INSERT INTO dw.dim_site_area (site_area_key, site_key, area_code, area_name, in_scope)
                  SELECT row_number() OVER (ORDER BY d.isgs_site_num, a.area_code <> 'MAIN', a.area_code), d.site_key, a.area_code, a.area_name, TRUE
                  FROM stg.area a JOIN dw.dim_site d ON d.isgs_site_num = a.site""")
        self.x("""INSERT INTO dw.dim_station (station_key, site_key, site_area_key, station_code, station_kind, code_prefix, nest_number,
                     depth_class, depth_class_desc, wetland_hydrology_use, replacement_seq, location_group, wle_equation)
            WITH g AS (SELECT site, base, string_agg(code, '/' ORDER BY rep, code) AS grp FROM stg.station WHERE base IS NOT NULL GROUP BY ALL)
            SELECT row_number() OVER (ORDER BY st.site, st.kind, st.code), d.site_key,
                   coalesce(a2.site_area_key, a1.site_area_key), st.code, st.kind, st.code_prefix, st.nest, st.depth,
                   CASE st.depth WHEN 'VS' THEN 'very shallow (soil zone)' WHEN 'S' THEN 'shallow (soil zone)' WHEN 'U' THEN 'upper'
                                 WHEN 'M' THEN 'middle' WHEN 'L' THEN 'lower' WHEN 'D' THEN 'deep' END,
                   CASE WHEN st.depth IN ('VS','S') THEN 'yes' WHEN st.depth = 'U' THEN 'pm_decision' ELSE 'no' END,
                   st.rep, coalesce(g.grp, st.code),
                   CASE st.kind WHEN 'GW_WELL' THEN 'w' WHEN 'SW_GAUGE' THEN 's' END
            FROM stg.station st JOIN dw.dim_site d ON d.isgs_site_num = st.site
            JOIN dw.dim_site_area a1 ON a1.site_key = d.site_key AND a1.area_code = 'MAIN'
            LEFT JOIN dw.dim_site_area a2 ON a2.site_key = d.site_key AND a2.area_code = st.code_prefix AND st.site = 99
            LEFT JOIN g ON g.site = st.site AND g.base = st.base""")
        self.x("""UPDATE dw.dim_station t SET predecessor_station_key = p.station_key
            FROM stg.station a JOIN stg.station b ON a.site = b.site AND a.base = b.base AND b.rep = a.rep - 1 AND a.kind = b.kind
            JOIN dw.dim_site d ON d.isgs_site_num = a.site
            JOIN dw.dim_station p ON p.site_key = d.site_key AND p.station_code = b.code AND p.station_kind = b.kind
            WHERE t.site_key = d.site_key AND t.station_code = a.code AND t.station_kind = a.kind""")
        # a convenient key map for staging joins
        self.x("""CREATE TABLE stg.stkey AS SELECT d.isgs_site_num AS site, s.station_code AS code, s.station_kind AS kind, s.station_key, s.site_key
                  FROM dw.dim_station s JOIN dw.dim_site d USING (site_key)""")
        self.x("""INSERT INTO dw.station_code_alias
            SELECT site_key, code_raw, station_key, itc, f0, f1 FROM (
              SELECT k.site_key, c.code_raw, k.station_key, suffix(c.code_raw) itc,
                     min(c.source_file_key) f0, max(c.source_file_key) f1, count(*) n
              FROM stg.code c JOIN stg.stkey k ON k.site = c.site AND k.code = station(c.code_raw) AND k.kind = c.kind
              GROUP BY k.site_key, c.code_raw, k.station_key)
            QUALIFY row_number() OVER (PARTITION BY site_key, code_raw ORDER BY n DESC, station_key) = 1""")
        # QA flags from logger notes (rule R-06)
        self.x(r"""INSERT INTO dw.dim_qa_flag (qa_flag_key, note_text, category, threshold_m, value_excluded, hydro_interpretation, reviewed)
            WITH n AS (SELECT DISTINCT trim(note_raw) note FROM raw.logger_reading WHERE note_raw IS NOT NULL AND trim(note_raw) <> ''),
            c AS (SELECT note, lower(note) l,
                 CASE WHEN regexp_matches(lower(note), 'param\(?s?\)?\s*ae') THEN 'PARAM_AE'
                      WHEN regexp_matches(lower(note), 'spc') AND regexp_matches(lower(note), 'retained|plotting fine') THEN 'SPC_EXCLUDED'
                      WHEN regexp_matches(lower(note), 'dry|false wet|wl\s*(<|<=|@|less)|cutoff|spc\s*0|spc low|interpreted as dry') THEN 'DRY_BELOW_THRESHOLD'
                      WHEN regexp_matches(lower(note), 'negative') THEN 'NEGATIVE_WL'
                      WHEN regexp_matches(lower(note), 'frozen|ice') THEN 'FROZEN'
                      WHEN regexp_matches(lower(note), 'flat ?line') THEN 'FLATLINE'
                      WHEN regexp_matches(lower(note), 'turb|0\.5 filter') THEN 'TURBIDITY_FILTER'
                      WHEN regexp_matches(lower(note), 'spc') THEN 'SPC_EXCLUDED'
                      ELSE 'OTHER' END AS category FROM n)
            SELECT row_number() OVER (ORDER BY note), note, category,
                   CASE WHEN category = 'DRY_BELOW_THRESHOLD' THEN try_cast(regexp_extract(l, '(?:<=?|@|than or equal to|cutoff wl at)\s*([0-9]*\.[0-9]+)', 1) AS DOUBLE) END,
                   category NOT IN ('OTHER'),
                   CASE category WHEN 'DRY_BELOW_THRESHOLD' THEN 'BELOW_SENSOR' WHEN 'SPC_EXCLUDED' THEN 'MEASURED'
                                 WHEN 'OTHER' THEN 'MEASURED' ELSE 'UNKNOWN' END,
                   FALSE
            FROM c""")
        self.x("""INSERT INTO dw.dim_compensation_run VALUES (1, 'vendor_baromerge', NULL, NULL, NULL, NULL,
                  'Release 1.0: water levels as compensated by the vendor software before export')""")
        log(f"dimensions: {self.q1('SELECT count(*) FROM dw.dim_site')} sites, {self.q1('SELECT count(*) FROM dw.dim_station')} stations, "
            f"{self.q1('SELECT count(*) FROM dw.dim_qa_flag')} QA flags")

    def visits(self):
        # visits = RD_VST dates, logger download dates and manual reading dates, per site and day
        self.x("""CREATE TABLE stg.visit_src AS
            SELECT f.isgs_site_num site, v.visit_date d, 1 pri, 'RD_VST' origin, v.note_raw note, v.crew_raw crew
              FROM raw.site_visit v JOIN dw.dim_source_file f USING (source_file_key) WHERE v.visit_date IS NOT NULL
            UNION ALL SELECT f.isgs_site_num, l.visit_date, 2, 'logger_download', NULL, NULL
              FROM (SELECT DISTINCT source_file_key, visit_date FROM raw.logger_reading) l JOIN dw.dim_source_file f USING (source_file_key)
              WHERE l.visit_date IS NOT NULL AND f.variant <> 'baro_variant'
            UNION ALL SELECT f.isgs_site_num, CAST(xts(m.date_raw) AS DATE), 3, 'manual_reading', NULL, NULL
              FROM raw.manual_reading m JOIN dw.dim_source_file f USING (source_file_key) WHERE xts(m.date_raw) IS NOT NULL""")
        self.x("""INSERT INTO dw.dim_visit
            SELECT row_number() OVER (ORDER BY s.site_key, d), s.site_key, d, d,
                   string_agg(DISTINCT note, '; ') FILTER (WHERE note IS NOT NULL),
                   arg_min(origin, pri)
            FROM stg.visit_src v JOIN dw.dim_site s ON s.isgs_site_num = v.site
            WHERE d BETWEEN DATE '1995-01-01' AND DATE '2040-12-31' GROUP BY s.site_key, d""")
        self.x(r"""INSERT INTO dw.dim_person (person_key, initials)
            SELECT row_number() OVER (ORDER BY i), i FROM (
              SELECT DISTINCT upper(trim(unnest(regexp_split_to_array(crew, '[,;/&+]|\s+and\s+|\s+')))) i
              FROM stg.visit_src WHERE crew IS NOT NULL) WHERE regexp_matches(i, '^[A-Z]{2,4}$')""")
        self.x(r"""INSERT INTO dw.bridge_visit_person
            SELECT DISTINCT dv.visit_key, p.person_key, 'crew' FROM (
              SELECT site, d, upper(trim(unnest(regexp_split_to_array(crew, '[,;/&+]|\s+and\s+|\s+')))) i
              FROM stg.visit_src WHERE crew IS NOT NULL) c
            JOIN dw.dim_site s ON s.isgs_site_num = c.site JOIN dw.dim_visit dv ON dv.site_key = s.site_key AND dv.visit_start_date = c.d
            JOIN dw.dim_person p ON p.initials = c.i""")
        log(f"visits: {self.q1('SELECT count(*) FROM dw.dim_visit'):,}; people: {self.q1('SELECT count(*) FROM dw.dim_person')}")

    def manual_facts(self):
        self.x("""CREATE TABLE stg.manual AS
            SELECT m.source_file_key, f.precedence_rank, f.isgs_site_num site,
                   CASE WHEN m.sheet_name ILIKE '%GW%' THEN 'GW_WELL' ELSE 'SW_GAUGE' END kind,
                   upper(left(m.sheet_name, 3)) measure, station(m.code_raw) code, m.code_raw,
                   CAST(xts(m.date_raw) AS DATE) d, xtime(m.time_raw) t, num(m.level_raw) v,
                   nullif(trim(coalesce(m.status_raw, CASE WHEN num(m.level_raw) IS NULL THEN m.level_raw END)), '') status,
                   nullif(trim(m.note_raw), '') note
            FROM raw.manual_reading m JOIN dw.dim_source_file f USING (source_file_key)
            WHERE f.variant <> 'baro_variant'""")
        self.x("""INSERT INTO audit.anomaly SELECT row_number() OVER (), 'raw.manual_reading',
                    site || '|' || code_raw || '|' || source_file_key, 'UNDATED_ROW', v, 'excluded',
                    'Manual reading without a usable date', ? FROM stg.manual WHERE d IS NULL""", self.batch)
        self.x("""CREATE TABLE stg.manual_pair AS
            SELECT source_file_key, any_value(precedence_rank) precedence_rank, site, kind, code, d, max(t) t,
                   max(v) FILTER (WHERE measure = 'WLE') wle, max(v) FILTER (WHERE measure = 'DTW') dtw,
                   coalesce(max(status) FILTER (WHERE measure = 'WLE'), max(status) FILTER (WHERE measure = 'DTW')) status,
                   coalesce(max(note) FILTER (WHERE measure = 'WLE'), max(note) FILTER (WHERE measure = 'DTW')) note
            FROM stg.manual WHERE d BETWEEN DATE '1995-01-01' AND DATE '2040-12-31' AND code IS NOT NULL GROUP BY source_file_key, site, kind, code, d""")
        self.x("""CREATE TABLE stg.manual_sel AS
            WITH v AS (SELECT site, kind, code, d, count(DISTINCT source_file_key) nv,
                              count(DISTINCT round(wle, 3)) > 1 OR count(DISTINCT round(dtw, 3)) > 1 AS has_conflict
                       FROM stg.manual_pair GROUP BY ALL)
            SELECT p.*, v.nv, v.has_conflict FROM stg.manual_pair p JOIN v USING (site, kind, code, d)
            QUALIFY row_number() OVER (PARTITION BY site, kind, code, d ORDER BY precedence_rank) = 1""")
        self.x("""INSERT INTO dw.fact_manual_water_reading (release_key, date_key, station_key, site_key, visit_key, instrument_type_key,
                     read_status_key, reading_time, measured_value, measured_unit, water_level_elev_m, depth_to_water_m, reading_note,
                     source_file_key, n_source_versions, has_version_conflict, load_batch_id)
            SELECT 1, dkey(m.d), k.station_key, k.site_key, dv.visit_key,
                   (SELECT instrument_type_key FROM dw.dim_instrument_type WHERE instrument_type_code = CASE m.kind WHEN 'GW_WELL' THEN 'M' ELSE 'STAFF' END),
                   CASE WHEN m.status IS NULL AND (m.wle IS NOT NULL OR m.dtw IS NOT NULL) THEN 1
                        ELSE coalesce(rs.read_status_key, 16) END,
                   m.t, NULL, NULL, m.wle, m.dtw, m.note, m.source_file_key, m.nv, m.has_conflict, ?
            FROM stg.manual_sel m JOIN stg.stkey k ON k.site = m.site AND k.code = m.code AND k.kind = m.kind
            LEFT JOIN dw.dim_read_status rs ON lower(rs.status_text) = lower(m.status)
            LEFT JOIN dw.dim_visit dv ON dv.site_key = k.site_key AND dv.visit_start_date = m.d
            ORDER BY k.station_key, m.d""", self.batch)
        self.x("""INSERT INTO audit.value_conflict
            SELECT 'fact_manual_water_reading', p.site || '|' || p.code || '|' || p.d, p.source_file_key, a.attr, a.val, NULL,
                   p.source_file_key = s.source_file_key, 'R-01', ?
            FROM stg.manual_pair p JOIN stg.manual_sel s USING (site, kind, code, d)
            CROSS JOIN LATERAL (VALUES ('WLE', p.wle), ('DTW', p.dtw)) a(attr, val)
            WHERE s.has_conflict""", self.batch)
        log(f"fact_manual_water_reading: {self.q1('SELECT count(*) FROM dw.fact_manual_water_reading'):,} rows")

    def logger_facts(self):
        # all logger-type series (water level, soil moisture, barometer, rain gauge) share deployments and downloads
        self.x("""CREATE TABLE stg.logger AS
            SELECT r.*, f.precedence_rank, f.variant, f.isgs_site_num site,
                   CASE WHEN r.sheet_name LIKE 'GW%' THEN 'GW_WELL' ELSE 'SW_GAUGE' END kind,
                   station(r.code_raw) code, coalesce(suffix(r.code_raw), 'L') itype
            FROM raw.logger_reading r JOIN dw.dim_source_file f USING (source_file_key)
            WHERE r.obs_ts IS NOT NULL AND f.variant <> 'baro_variant'""")
        self.x("""CREATE TABLE stg.logger_ver AS
            SELECT site, kind, code, itype, obs_ts, count(DISTINCT source_file_key) nv,
                   count(DISTINCT round(wle, 3)) > 1 OR count(DISTINCT round(wl, 3)) > 1 AS has_conflict
            FROM stg.logger GROUP BY ALL""")
        self.x("""CREATE TABLE stg.logger_sel AS SELECT * FROM stg.logger
            QUALIFY row_number() OVER (PARTITION BY site, kind, code, itype, obs_ts
                                       ORDER BY precedence_rank, visit_date DESC NULLS LAST) = 1""")
        log(f"logger rows: {self.q1('SELECT count(*) FROM stg.logger'):,} versions -> {self.q1('SELECT count(*) FROM stg.logger_sel'):,} selected")
        self.x("""CREATE TABLE stg.stm_sel AS SELECT r.*, f.isgs_site_num site, 'SOIL_MOISTURE' kind, station(r.code_raw) code,
                     coalesce(suffix(r.code_raw), 'STM') itype
                  FROM raw.soil_moisture_reading r JOIN dw.dim_source_file f USING (source_file_key) WHERE r.obs_ts IS NOT NULL
                  QUALIFY row_number() OVER (PARTITION BY f.isgs_site_num, station(r.code_raw), r.obs_ts ORDER BY f.precedence_rank, r.visit_date DESC NULLS LAST) = 1""")
        self.x("""CREATE TABLE stg.baro_sel AS SELECT r.*, f.isgs_site_num site, 'BAROMETER' kind, station(r.code_raw) code,
                     coalesce(suffix(r.code_raw), 'L') itype
                  FROM raw.baro_reading r JOIN dw.dim_source_file f USING (source_file_key) WHERE r.obs_ts IS NOT NULL
                  QUALIFY row_number() OVER (PARTITION BY f.isgs_site_num, station(r.code_raw), r.obs_ts ORDER BY f.precedence_rank, r.visit_date DESC NULLS LAST) = 1""")
        self.x("""CREATE TABLE stg.tip_sel AS SELECT r.*, f.isgs_site_num site, 'RAIN_GAUGE' kind, station(r.code_raw) code,
                     CASE WHEN suffix(r.code_raw) = 'SOL' THEN 'SOL' ELSE 'TB' END itype
                  FROM raw.precip_tip r JOIN dw.dim_source_file f USING (source_file_key) WHERE r.obs_ts IS NOT NULL
                  QUALIFY row_number() OVER (PARTITION BY f.isgs_site_num, station(r.code_raw), r.obs_ts ORDER BY f.precedence_rank, r.visit_date DESC NULLS LAST) = 1""")
        self.x("""CREATE TABLE stg.series AS
            SELECT site, kind, code, itype, obs_ts, visit_date, dl_time FROM stg.logger_sel
            UNION ALL SELECT site, kind, code, itype, obs_ts, visit_date, dl_time FROM stg.stm_sel
            UNION ALL SELECT site, kind, code, itype, obs_ts, visit_date, dl_time FROM stg.baro_sel
            UNION ALL SELECT site, kind, code, itype, obs_ts, visit_date, dl_time FROM stg.tip_sel""")
        # deployments: one per station x instrument type (install records arrive with the Access/app data)
        self.x("""INSERT INTO dw.dim_deployment (deployment_key, station_key, instrument_type_key, installed_at, removed_at,
                     logging_interval_min, baro_compensation, note)
            WITH d AS (SELECT site, kind, code, itype, obs_ts,
                              datediff('minute', lag(obs_ts) OVER (PARTITION BY site, kind, code, itype ORDER BY obs_ts), obs_ts) gap
                       FROM stg.series WHERE kind <> 'RAIN_GAUGE')
            SELECT row_number() OVER (ORDER BY k.station_key, it.instrument_type_key), k.station_key, it.instrument_type_key,
                   min(obs_ts), max(obs_ts), CAST(mode(gap) FILTER (WHERE gap > 0) AS SMALLINT), 'standard',
                   'Derived from the exported records (first and last timestamp)'
            FROM (SELECT * FROM d UNION ALL SELECT site, kind, code, itype, obs_ts, NULL FROM stg.series WHERE kind = 'RAIN_GAUGE') d
            JOIN stg.stkey k USING (site, code, kind) JOIN dw.dim_instrument_type it ON it.instrument_type_code = d.itype
            GROUP BY k.station_key, it.instrument_type_key""")
        self.x("""CREATE TABLE stg.dep AS SELECT k.site, k.code, k.kind, it.instrument_type_code itype, dp.deployment_key, dp.station_key,
                         dp.instrument_type_key, k.site_key
                  FROM dw.dim_deployment dp JOIN stg.stkey k USING (station_key) JOIN dw.dim_instrument_type it USING (instrument_type_key)""")
        self.x("""INSERT INTO dw.dim_logger_download (download_key, deployment_key, visit_key, download_date, download_time,
                     first_obs_ts, last_obs_ts, n_observations)
            SELECT row_number() OVER (ORDER BY dp.deployment_key, s.visit_date NULLS FIRST), dp.deployment_key, dv.visit_key, s.visit_date,
                   xtime(any_value(s.dl_time)), min(s.obs_ts), max(s.obs_ts), count(*)
            FROM stg.series s JOIN stg.dep dp USING (site, code, kind, itype)
            LEFT JOIN dw.dim_visit dv ON dv.site_key = dp.site_key AND dv.visit_start_date = s.visit_date
            GROUP BY dp.deployment_key, s.visit_date, dv.visit_key""")
        self.x("""CREATE TABLE stg.dl AS SELECT dp.site, dp.code, dp.kind, dp.itype, dl.download_date, dl.download_key, dp.deployment_key,
                         dp.station_key, dp.site_key, dp.instrument_type_key
                  FROM dw.dim_logger_download dl JOIN stg.dep dp USING (deployment_key)""")
        self.x("""INSERT INTO dw.fact_logger_water_level (release_key, obs_ts, date_key, station_key, site_key, instrument_type_key,
                     deployment_key, download_key, compensation_run_key, qa_flag_key, water_level_m, water_temp_c,
                     water_level_elev_m, depth_to_water_m, source_file_key, n_source_versions, has_version_conflict, load_batch_id)
            SELECT 1, l.obs_ts, dkey(l.obs_ts), d.station_key, d.site_key, d.instrument_type_key, d.deployment_key, d.download_key, 1,
                   coalesce(q.qa_flag_key, 0), l.wl, l.temp_c, l.wle, l.dtw, l.source_file_key, v.nv, v.has_conflict, ?
            FROM stg.logger_sel l
            JOIN stg.dl d ON d.site = l.site AND d.code = l.code AND d.kind = l.kind AND d.itype = l.itype
                         AND d.download_date IS NOT DISTINCT FROM l.visit_date
            JOIN stg.logger_ver v ON v.site = l.site AND v.kind = l.kind AND v.code = l.code AND v.itype = l.itype AND v.obs_ts = l.obs_ts
            LEFT JOIN dw.dim_qa_flag q ON q.note_text = trim(l.note_raw)
            WHERE l.obs_ts BETWEEN TIMESTAMP '1995-01-01' AND TIMESTAMP '2040-12-31 23:59:59'
            ORDER BY d.station_key, l.obs_ts""", self.batch)
        log(f"fact_logger_water_level: {self.q1('SELECT count(*) FROM dw.fact_logger_water_level'):,} rows")
        self.x("""INSERT INTO audit.value_conflict
            SELECT 'fact_logger_water_level', l.site || '|' || l.code || '|' || l.itype || '|' || l.obs_ts,
                   l.source_file_key, 'WLE', any_value(l.wle), NULL, bool_or(l.source_file_key = s.source_file_key), 'R-01', ?
            FROM stg.logger l JOIN stg.logger_ver v USING (site, kind, code, itype, obs_ts)
            JOIN stg.logger_sel s USING (site, kind, code, itype, obs_ts)
            WHERE v.has_conflict GROUP BY l.site, l.code, l.itype, l.obs_ts, l.source_file_key""", self.batch)
        log(f"audit.value_conflict: {self.q1('SELECT count(*) FROM audit.value_conflict'):,} rows")

        # F4 other sensor series: water quality, soil moisture/temperature, barometer
        P = {r[0]: r[1] for r in self.con.execute("SELECT parameter_code, parameter_key FROM dw.dim_parameter").fetchall()}
        wq = " UNION ALL ".join(
            f"SELECT l.*, {P[p]} pk, 0 pos, l.{col} val FROM stg.logger_sel l WHERE l.{col} IS NOT NULL AND l.sheet_name IN ('GWlq','SWlq')"
            for p, col in [("SPC", "spc"), ("TDS", "tds"), ("TURB", "trb"), ("DO", "do_mgl"), ("DO_PCT", "do_pct"), ("ORP", "orp"), ("PH", "ph")])
        self.x(f"""INSERT INTO dw.fact_sensor_reading (release_key, obs_ts, date_key, station_key, site_key, instrument_type_key, parameter_key,
                     sensor_position_key, deployment_key, download_key, qa_flag_key, value, source_file_key, n_source_versions, load_batch_id)
            SELECT 1, w.obs_ts, dkey(w.obs_ts), d.station_key, d.site_key, d.instrument_type_key, w.pk, w.pos, d.deployment_key, d.download_key,
                   coalesce(q.qa_flag_key, 0), w.val, w.source_file_key, 1, ?
            FROM ({wq}) w JOIN stg.dl d ON d.site = w.site AND d.code = w.code AND d.kind = w.kind AND d.itype = w.itype
                                        AND d.download_date IS NOT DISTINCT FROM w.visit_date
            LEFT JOIN dw.dim_qa_flag q ON q.note_text = trim(w.note_raw)
            WHERE w.obs_ts BETWEEN TIMESTAMP '1995-01-01' AND TIMESTAMP '2040-12-31 23:59:59'""", self.batch)
        stm = " UNION ALL ".join([f"SELECT s.*, {P['VWC']} pk, {i} pos, s.level{i} val FROM stg.stm_sel s WHERE s.level{i} IS NOT NULL" for i in range(1, 6)]
                                 + [f"SELECT s.*, {P['SOIL_TEMP']} pk, 0 pos, s.temp_c val FROM stg.stm_sel s WHERE s.temp_c IS NOT NULL"])
        bar = (f"SELECT b.*, {P['BARO']} pk, 0 pos, b.baro_m_h2o val FROM stg.baro_sel b WHERE b.baro_m_h2o IS NOT NULL UNION ALL "
               f"SELECT b.*, {P['AIR_TEMP']} pk, 0 pos, b.temp_c val FROM stg.baro_sel b WHERE b.temp_c IS NOT NULL")
        for sub in (stm, bar):
            self.x(f"""INSERT INTO dw.fact_sensor_reading (release_key, obs_ts, date_key, station_key, site_key, instrument_type_key, parameter_key,
                         sensor_position_key, deployment_key, download_key, qa_flag_key, value, source_file_key, n_source_versions, load_batch_id)
                SELECT 1, w.obs_ts, dkey(w.obs_ts), d.station_key, d.site_key, d.instrument_type_key, w.pk, w.pos, d.deployment_key, d.download_key,
                       0, w.val, w.source_file_key, 1, ?
                FROM ({sub}) w JOIN stg.dl d ON d.site = w.site AND d.code = w.code AND d.kind = w.kind AND d.itype = w.itype
                                            AND d.download_date IS NOT DISTINCT FROM w.visit_date
                WHERE w.obs_ts BETWEEN TIMESTAMP '1995-01-01' AND TIMESTAMP '2040-12-31 23:59:59'""", self.batch)
        log(f"fact_sensor_reading: {self.q1('SELECT count(*) FROM dw.fact_sensor_reading'):,} rows")

        # F5 / F6 precipitation (rule R-07)
        self.x("""INSERT INTO dw.fact_precip_tip SELECT t.obs_ts, dkey(t.obs_ts), d.station_key, d.site_key, d.download_key,
                         coalesce(t.depth_in, 0.01), t.source_file_key, ?
                  FROM stg.tip_sel t JOIN stg.dl d ON d.site = t.site AND d.code = t.code AND d.kind = t.kind AND d.itype = t.itype
                                                  AND d.download_date IS NOT DISTINCT FROM t.visit_date""", self.batch)
        self.x("""CREATE TABLE stg.pday AS SELECT p.*, f.isgs_site_num site, station(p.code_raw) code, CAST(xts(p.period_raw) AS DATE) d,
                         CASE WHEN suffix(p.code_raw) = 'SOL' THEN 'SOL' ELSE 'TB' END itype
                  FROM raw.precip_total p JOIN dw.dim_source_file f USING (source_file_key)
                  WHERE p.sheet_name LIKE 'PPTl-Da%' AND xts(p.period_raw) IS NOT NULL AND p.total_in IS NOT NULL
                  QUALIFY row_number() OVER (PARTITION BY f.isgs_site_num, station(p.code_raw), CAST(xts(p.period_raw) AS DATE) ORDER BY f.precedence_rank) = 1""")
        self.x("""INSERT INTO dw.fact_precip_daily (release_key, date_key, station_key, site_key, instrument_type_key, precip_in, n_tips,
                     derivation, is_suspect, source_file_key, load_batch_id)
            WITH tips AS (SELECT station_key, site_key, date_key, sum(depth_in) p, count(*) n, max(source_file_key) sf
                          FROM dw.fact_precip_tip GROUP BY ALL),
            ex AS (SELECT k.station_key, k.site_key, dkey(p.d) date_key, p.total_in, p.itype, p.source_file_key
                   FROM stg.pday p JOIN stg.stkey k ON k.site = p.site AND k.code = p.code AND k.kind = 'RAIN_GAUGE'
                   WHERE p.d BETWEEN DATE '1995-01-01' AND DATE '2040-12-31')
            SELECT 1, date_key, station_key, site_key, (SELECT instrument_type_key FROM dw.dim_instrument_type WHERE instrument_type_code = 'TB'),
                   p, n, 'from_tips', p > 6, sf, ? FROM tips
            UNION ALL
            SELECT 1, ex.date_key, ex.station_key, ex.site_key, it.instrument_type_key, ex.total_in, NULL, 'export_daily', ex.total_in > 6,
                   ex.source_file_key, ? FROM ex JOIN dw.dim_instrument_type it ON it.instrument_type_code = ex.itype
            WHERE NOT EXISTS (SELECT 1 FROM tips t WHERE t.station_key = ex.station_key AND t.date_key = ex.date_key)""", self.batch, self.batch)
        self.x("""INSERT INTO audit.anomaly SELECT (SELECT coalesce(max(anomaly_id), 0) FROM audit.anomaly) + row_number() OVER (),
                    'fact_precip_daily', station_key || '|' || date_key, 'PRECIP_DAY_GT_6IN', precip_in, 'flagged',
                    'Daily total above 6 in (rule R-07)', ? FROM dw.fact_precip_daily WHERE is_suspect""", self.batch)
        # F8 manual soil temperature
        self.x("""INSERT INTO dw.fact_soil_temperature_manual
            SELECT dkey(s.obs_date), k.station_key, k.site_key,
                   CASE WHEN num(s.value_raw) IS NOT NULL THEN 1 ELSE coalesce(rs.read_status_key, 16) END, num(s.value_raw), s.source_file_key
            FROM raw.soil_temperature s JOIN dw.dim_source_file f USING (source_file_key)
            JOIN stg.stkey k ON k.site = f.isgs_site_num AND k.code = station(s.code_raw) AND k.kind = 'SOIL_TEMPERATURE'
            LEFT JOIN dw.dim_read_status rs ON lower(rs.status_text) = lower(trim(s.value_raw))
            WHERE s.obs_date BETWEEN DATE '1995-01-01' AND DATE '2040-12-31'
            QUALIFY row_number() OVER (PARTITION BY k.station_key, s.obs_date ORDER BY f.precedence_rank) = 1""")
        log(f"precip: {self.q1('SELECT count(*) FROM dw.fact_precip_tip'):,} tips, {self.q1('SELECT count(*) FROM dw.fact_precip_daily'):,} days; "
            f"soil temperature: {self.q1('SELECT count(*) FROM dw.fact_soil_temperature_manual'):,}")

    def visit_fact(self):
        self.x("""INSERT INTO dw.fact_site_visit
            SELECT v.visit_key, dkey(v.visit_start_date), v.site_key, 1,
                   (SELECT count(*) FROM dw.bridge_visit_person b WHERE b.visit_key = v.visit_key),
                   (SELECT count(DISTINCT m.station_key) FROM dw.fact_manual_water_reading m JOIN dw.dim_read_status rs USING (read_status_key)
                     WHERE m.visit_key = v.visit_key AND rs.was_read),
                   (SELECT count(DISTINCT m.station_key) FROM dw.fact_manual_water_reading m JOIN dw.dim_read_status rs USING (read_status_key)
                     WHERE m.visit_key = v.visit_key AND NOT rs.was_read),
                   (SELECT count(*) FROM dw.dim_logger_download d WHERE d.visit_key = v.visit_key),
                   NULL
            FROM dw.dim_visit v""")

    def elevations(self):
        # Rule R-11, derived from the published values until survey data is loaded:
        # LSE = WLE + DTW (a run of equal values = one survey period); sensor zero = WLE - WL per download
        self.x("""CREATE TABLE stg.lse_day AS
            SELECT station_key, d, median(lse) lse, count(*) n FROM (
              SELECT station_key, CAST(obs_ts AS DATE) d, water_level_elev_m + depth_to_water_m lse FROM dw.fact_logger_water_level
              WHERE water_level_elev_m IS NOT NULL AND depth_to_water_m IS NOT NULL
              UNION ALL
              SELECT m.station_key, dd.full_date, m.water_level_elev_m + m.depth_to_water_m FROM dw.fact_manual_water_reading m
              JOIN dw.dim_date dd USING (date_key) WHERE m.water_level_elev_m IS NOT NULL AND m.depth_to_water_m IS NOT NULL)
            GROUP BY ALL""")
        self.x("""CREATE TABLE stg.lse_run AS
            WITH r AS (SELECT *, round(lse, 3) g, lag(round(lse, 3)) OVER (PARTITION BY station_key ORDER BY d) pg FROM stg.lse_day),
            c AS (SELECT *, sum(CASE WHEN g IS DISTINCT FROM pg THEN 1 ELSE 0 END) OVER (PARTITION BY station_key ORDER BY d ROWS UNBOUNDED PRECEDING) run FROM r)
            SELECT station_key, run, min(d) d0, round(median(lse), 3) lse, sum(n) n, count(*) ndays FROM c GROUP BY ALL""")
        # drop short blips (< 3 days, rounding noise), then merge neighbours that end up equal
        self.x("""CREATE TABLE stg.lse_seg AS
            WITH k AS (SELECT * FROM stg.lse_run WHERE ndays >= 3 OR run = 1),
            r AS (SELECT *, lag(round(lse, 3)) OVER (PARTITION BY station_key ORDER BY d0) pl FROM k),
            g AS (SELECT *, sum(CASE WHEN round(lse, 3) IS DISTINCT FROM pl THEN 1 ELSE 0 END)
                            OVER (PARTITION BY station_key ORDER BY d0 ROWS UNBOUNDED PRECEDING) grp FROM r)
            SELECT station_key, grp, min(d0) d0, arg_max(lse, n) lse, sum(n) n FROM g GROUP BY ALL""")
        self.x("""INSERT INTO dw.station_elevation_history (station_elev_id, station_key, valid_from_date, valid_to_date, lse_m,
                     origin, n_supporting_readings, is_current)
            SELECT row_number() OVER (ORDER BY station_key, d0), station_key,
                   CASE WHEN row_number() OVER w = 1 THEN DATE '1900-01-01' ELSE d0 END,
                   coalesce(lead(d0) OVER w, DATE '9999-12-31'), lse, 'derived_from_export', n, lead(d0) OVER w IS NULL
            FROM stg.lse_seg WINDOW w AS (PARTITION BY station_key ORDER BY d0)""")
        # sensor zero can change inside one download (logger re-hung), so periods are found along the timestamps
        # sensor zero can change inside one download (logger re-hung), so periods are found along the timestamps;
        # a new period starts when WLE - WL moves by more than 2 mm (published values jitter by 1 mm)
        self.x("""CREATE TABLE stg.zero_run AS
            WITH o AS (SELECT station_key, instrument_type_key, obs_ts, water_level_elev_m - water_level_m z
                       FROM dw.fact_logger_water_level WHERE water_level_elev_m IS NOT NULL AND water_level_m IS NOT NULL),
            r AS (SELECT *, lag(z) OVER (PARTITION BY station_key, instrument_type_key ORDER BY obs_ts) pz FROM o),
            c AS (SELECT *, sum(CASE WHEN pz IS NULL OR abs(z - pz) > 0.002 THEN 1 ELSE 0 END)
                            OVER (PARTITION BY station_key, instrument_type_key ORDER BY obs_ts ROWS UNBOUNDED PRECEDING) run FROM r),
            runs AS (SELECT station_key, instrument_type_key, run, min(obs_ts) t0, round(median(z), 3) z, count(*) n FROM c GROUP BY ALL)
            SELECT * FROM runs WHERE n >= 6 OR run = 1""")
        self.x("""INSERT INTO dw.sensor_offset_history (sensor_offset_id, station_key, instrument_type_key, valid_from_ts, valid_to_ts,
                     sensor_zero_elev_m, origin, n_supporting_obs)
            SELECT row_number() OVER (ORDER BY station_key, instrument_type_key, t0), station_key, instrument_type_key,
                   CASE WHEN row_number() OVER w = 1 THEN TIMESTAMP '1900-01-01' ELSE t0 END,
                   coalesce(lead(t0) OVER w, TIMESTAMP '9999-12-31'), z, 'derived_from_export', n
            FROM stg.zero_run WINDOW w AS (PARTITION BY station_key, instrument_type_key ORDER BY t0)""")
        log(f"elevation histories: {self.q1('SELECT count(*) FROM dw.station_elevation_history'):,} LSE periods, "
            f"{self.q1('SELECT count(*) FROM dw.sensor_offset_history'):,} sensor-zero periods")

    def reference_facts(self):
        if self.has_gs:
            self.x("""INSERT INTO dw.growing_season (site_key, calendar_year, method, start_date, length_days, end_date, note)
                      SELECT s.site_key, g.calendar_year, g.method, g.start_date, g.length_days, g.end_date, g.note
                      FROM ref.growing_season g JOIN dw.dim_site s ON s.isgs_site_num = g.isgs_site_num""")
        if self.has_area:
            self.x("""INSERT INTO dw.fact_wetland_hydrology_area (site_key, site_area_key, calendar_year, criterion_key, area_ha, note)
                      SELECT s.site_key, a.site_area_key, 2026, c.criterion_key, h.area_ha, 'From Table 2 of the 2026 IDOT annual report (GIS delineation)'
                      FROM ref.hydrology_area h JOIN dw.dim_site s ON s.isgs_site_num = h.isgs_site_num
                      JOIN dw.dim_site_area a ON a.site_key = s.site_key AND a.area_code = 'MAIN'
                      JOIN dw.dim_hydrology_criterion c ON c.criterion_code = h.criterion_code""")
        # derived first/last observation dates
        self.x("""CREATE TABLE stg.obs_range AS SELECT station_key, min(d) d0, max(d) d1 FROM (
                    SELECT station_key, CAST(obs_ts AS DATE) d FROM dw.fact_logger_water_level
                    UNION ALL SELECT m.station_key, dd.full_date FROM dw.fact_manual_water_reading m JOIN dw.dim_date dd USING (date_key)
                    UNION ALL SELECT station_key, CAST(obs_ts AS DATE) FROM dw.fact_sensor_reading
                    UNION ALL SELECT station_key, dd.full_date FROM dw.fact_precip_daily p JOIN dw.dim_date dd USING (date_key)
                    UNION ALL SELECT station_key, dd.full_date FROM dw.fact_soil_temperature_manual s JOIN dw.dim_date dd USING (date_key)) GROUP BY ALL""")
        self.x("UPDATE dw.dim_station s SET first_obs_date = r.d0, last_obs_date = r.d1 FROM stg.obs_range r WHERE r.station_key = s.station_key")
        self.x("""UPDATE dw.dim_site s SET first_obs_date = r.d0, last_obs_date = r.d1
                  FROM (SELECT st.site_key, min(r.d0) d0, max(r.d1) d1 FROM stg.obs_range r JOIN dw.dim_station st USING (station_key) GROUP BY 1) r
                  WHERE r.site_key = s.site_key""")
        for t, ok in [("report_well_criteria", self.has_rw), ("report_gauge_criteria", self.has_rg)]:
            if ok:
                self.x(f"CREATE TABLE audit.{t}_2026 AS SELECT * FROM ref.{t}")

    def marts(self):
        """Save the mart views as tables: the web app opens the database read-only and needs fast answers."""
        steps = [
            ("t_hydrograph", "SELECT * FROM mart.v_hydrograph ORDER BY station_key, obs_ts"),
            ("t_station_daily_hydrology", "SELECT * FROM mart.v_station_daily_hydrology ORDER BY station_key, date_key"),
        ]
        for name, sql in steps:
            self.x(f"CREATE TABLE mart.{name} AS {sql}")
            log(f"mart.{name}: {self.q1(f'SELECT count(*) FROM mart.{name}'):,} rows")
        # the remaining marts read the saved daily table (same SQL as the views, one level down)
        hp = (HERE / "sql" / "schema.sql").read_text()
        for view, table in [("v_station_hydroperiod", "t_station_hydroperiod"), ("v_location_criteria", "t_location_criteria"),
                            ("v_gauge_criterion_elevation", "t_gauge_criterion_elevation")]:
            body = re.search(rf"CREATE OR REPLACE VIEW mart\.{view} AS\n(.*?);\n", hp, re.S).group(1)
            body = body.replace("mart.v_station_daily_hydrology", "mart.t_station_daily_hydrology").replace("mart.v_station_hydroperiod", "mart.t_station_hydroperiod")
            self.x(f"CREATE TABLE mart.{table} AS {body}")
            log(f"mart.{table}: {self.q1(f'SELECT count(*) FROM mart.{table}'):,} rows")
        for view, table in [("v_wq_summary", "t_wq_summary"), ("v_precip_monthly", "t_precip_monthly")]:
            self.x(f"CREATE TABLE mart.{table} AS SELECT * FROM mart.{view}")
        # logging intervals change over a record (e.g. 15 -> 60 min), so expected counts use the interval
        # actually seen in each download and each month (modal gap between consecutive readings)
        self.x("""CREATE TABLE stg.gap AS
            SELECT station_key, site_key, instrument_type_key, download_key, obs_ts,
                   datediff('minute', lag(obs_ts) OVER (PARTITION BY station_key, instrument_type_key ORDER BY obs_ts), obs_ts) gap
            FROM dw.fact_logger_water_level""")
        self.x("""CREATE TABLE mart.t_download_qa AS
            WITH g AS (SELECT download_key, mode(gap) FILTER (WHERE gap > 0) iv FROM stg.gap GROUP BY 1)
            SELECT dl.*, dp.station_key, s.station_code, it.instrument_type_code, g.iv AS logging_interval_min,
                   CAST(datediff('minute', dl.first_obs_ts, dl.last_obs_ts) / g.iv + 1 AS BIGINT) AS expected_obs,
                   least(1.0, dl.n_observations / (datediff('minute', dl.first_obs_ts, dl.last_obs_ts) / g.iv + 1)) AS completeness
            FROM dw.dim_logger_download dl JOIN g USING (download_key)
            JOIN dw.dim_deployment dp USING (deployment_key) JOIN dw.dim_station s ON s.station_key = dp.station_key
            JOIN dw.dim_instrument_type it ON it.instrument_type_key = dp.instrument_type_key""")
        self.x("""CREATE TABLE mart.t_completeness AS
            WITH m AS (SELECT station_key, site_key, date_trunc('month', obs_ts) AS month, count(DISTINCT obs_ts) n,
                              mode(gap) FILTER (WHERE gap > 0) iv FROM stg.gap GROUP BY ALL)
            SELECT station_key, site_key, CAST(month AS DATE) AS month, n AS n_obs, iv AS interval_min,
                   CAST(datediff('minute', month, month + INTERVAL 1 MONTH) / iv AS INTEGER) AS expected,
                   least(1.0, n / (datediff('minute', month, month + INTERVAL 1 MONTH) / iv)) AS completeness
            FROM m WHERE iv IS NOT NULL""")
        # hydrograph daily summary for long time ranges
        self.x("""CREATE TABLE mart.t_hydrograph_daily AS
            SELECT station_key, series, CAST(obs_ts AS DATE) AS d, min(water_level_elev_m) wle_min, avg(water_level_elev_m) wle_mean,
                   max(water_level_elev_m) wle_max, avg(depth_to_water_m) dtw_mean, min(depth_to_water_m) dtw_min, max(depth_to_water_m) dtw_max, count(*) n
            FROM mart.t_hydrograph GROUP BY ALL ORDER BY station_key, d""")
        # elevation check: recomputed (WL + sensor zero; LSE history) against published
        self.x("""CREATE TABLE mart.t_recompute_check AS
            SELECT s.station_kind, it.instrument_type_code, count(*) n,
                   count(*) FILTER (WHERE abs(wle_recomputed_m - water_level_elev_m) <= 0.002) n_wle_2mm,
                   count(*) FILTER (WHERE abs(dtw_recomputed_m - depth_to_water_m) <= 0.002) n_dtw_2mm,
                   count(*) FILTER (WHERE abs(dtw_recomputed_m - depth_to_water_m) <= 0.01) n_dtw_1cm
            FROM dw.v_logger_water_level v JOIN dw.dim_station s USING (station_key) JOIN dw.dim_instrument_type it USING (instrument_type_key)
            WHERE water_level_elev_m IS NOT NULL AND wle_recomputed_m IS NOT NULL AND depth_to_water_m IS NOT NULL
            GROUP BY ALL""")
        # the warehouse's own criteria against the tables published in the report
        if self.has_rw:
            self.x("""CREATE TABLE mart.t_report_check_wells AS
                WITH rep AS (SELECT isgs_site_num, location_id, regexp_replace(split_part(location_id, '/', 1), 'R[0-9]*$', '') base,
                                    unnest(['1987_5PCT', '1987_12_5PCT', '2010_14DAYS']) criterion_code,
                                    unnest([meets_1987_5PCT, meets_1987_12_5PCT, meets_2010_14DAYS]) published
                             FROM audit.report_well_criteria_2026),
                mine AS (SELECT d.isgs_site_num, l.location_id dw_location_id, l.criterion_code, l.meets_criterion, l.longest_run_days,
                                regexp_replace(split_part(l.location_id, '/', 1), 'R[0-9]*$', '') base
                         FROM mart.t_location_criteria l JOIN dw.dim_site d USING (site_key) WHERE l.year = 2026)
                SELECT rep.isgs_site_num, rep.location_id, rep.criterion_code, rep.published, mine.dw_location_id,
                       mine.meets_criterion AS computed, mine.longest_run_days,
                       CASE WHEN rep.published NOT IN ('Y', 'N') THEN 'not published'
                            WHEN mine.meets_criterion IS NULL THEN 'no logger data in the exports'
                            WHEN mine.meets_criterion = (rep.published = 'Y') THEN 'agrees' ELSE 'differs' END AS result
                FROM rep LEFT JOIN mine USING (isgs_site_num, base, criterion_code)""")
        if self.has_rg:
            self.x("""CREATE TABLE mart.t_report_check_gauges AS
                WITH rep AS (SELECT isgs_site_num, gauge_id, unnest(['1987_5PCT', '1987_12_5PCT', '2010_14DAYS']) criterion_code,
                                    unnest([try_cast(elev_1987_5PCT_m AS DOUBLE), try_cast(elev_1987_12_5PCT_m AS DOUBLE),
                                            try_cast(elev_2010_14DAYS_m AS DOUBLE)]) published_m
                             FROM audit.report_gauge_criteria_2026),
                mine AS (SELECT d.isgs_site_num, s.station_code, g.criterion_code, g.criterion_elevation_m
                         FROM mart.t_gauge_criterion_elevation g JOIN dw.dim_station s USING (station_key)
                         JOIN dw.dim_site d ON d.site_key = s.site_key WHERE g.year = 2026)
                SELECT rep.isgs_site_num, rep.gauge_id, rep.criterion_code, rep.published_m,
                       max(mine.criterion_elevation_m) AS computed_m, round(max(mine.criterion_elevation_m) - rep.published_m, 3) AS diff_m
                FROM rep LEFT JOIN mine ON mine.isgs_site_num = rep.isgs_site_num AND mine.criterion_code = rep.criterion_code
                     AND list_contains(string_split(replace(rep.gauge_id, '*', ''), '/'), mine.station_code)
                GROUP BY 1, 2, 3, 4""")
        # row counts per station (site and station pages)
        self.x("""CREATE TABLE mart.t_station_summary AS
            SELECT s.station_key, s.site_key,
                   (SELECT count(*) FROM dw.fact_logger_water_level f WHERE f.station_key = s.station_key) n_logger,
                   (SELECT count(*) FROM dw.fact_manual_water_reading f WHERE f.station_key = s.station_key) n_manual,
                   (SELECT count(*) FROM dw.fact_sensor_reading f WHERE f.station_key = s.station_key) n_sensor,
                   (SELECT count(*) FROM dw.fact_precip_daily f WHERE f.station_key = s.station_key) n_precip_days,
                   (SELECT count(*) FROM dw.fact_soil_temperature_manual f WHERE f.station_key = s.station_key) n_soil_temp
            FROM dw.dim_station s""")
        log("marts saved")

    def table_docs(self):
        """audit.table_doc: one line per table/view, from the comments in schema.sql (for the explore pages)."""
        ddl = (HERE / "sql" / "schema.sql").read_text().split("\n")
        docs = []
        for i, l in enumerate(ddl):
            m = re.match(r"CREATE (?:TABLE IF NOT EXISTS|OR REPLACE VIEW) (\w+)\.(\w+)[^-]*(?:--\s*(.*))?$", l)
            if not m:
                continue
            note = (m.group(3) or "").strip()
            above = []
            j = i - 1
            while j >= 0 and ddl[j].startswith("--") and not ddl[j].startswith("-- ---"):
                above.insert(0, ddl[j].lstrip("- ").strip()); j -= 1
            text = note or " ".join(above)
            docs.append((m.group(1), m.group(2), text.replace("[PHASE 2]", "").strip(" ;"),
                         "[PHASE 2]" in (note + " ".join(above))))
        extra = {
            "t_hydrograph": "Saved from mart.v_hydrograph: logger and manual readings on one timeline",
            "t_hydrograph_daily": "Daily min/mean/max of the hydrograph series (long time ranges)",
            "t_station_daily_hydrology": "Saved from mart.v_station_daily_hydrology",
            "t_station_hydroperiod": "Saved from mart.v_station_hydroperiod",
            "t_location_criteria": "Saved from mart.v_location_criteria (report table: well locations meeting criteria)",
            "t_gauge_criterion_elevation": "Saved from mart.v_gauge_criterion_elevation",
            "t_wq_summary": "Saved from mart.v_wq_summary", "t_precip_monthly": "Saved from mart.v_precip_monthly",
            "t_download_qa": "Saved from mart.v_download_qa", "t_completeness": "Logger readings per station and month against the logging interval",
            "t_recompute_check": "Recomputed WLE/DTW (WL + elevation history) against the published values",
            "t_report_check_wells": "Warehouse criteria (2026) against the Y/N tables published in the IDOT report",
            "t_report_check_gauges": "Warehouse gauge criterion elevations (2026) against the report",
            "t_station_summary": "Row counts per station",
        }
        docs += [("mart", k, v, False) for k, v in extra.items()]
        docs += [("audit", "sheet_inventory", "Every sheet of every workbook, with the loaded/skipped decision (rule R-10)", False),
                 ("audit", "report_well_criteria_2026", "Published Y/N table of the 2026 IDOT report (reference)", False),
                 ("audit", "report_gauge_criteria_2026", "Published gauge criterion elevations of the 2026 IDOT report (reference)", False)]
        self.con.register("doc_df", pd.DataFrame(docs, columns=["schema_name", "table_name", "description", "phase2"]))
        self.x("CREATE TABLE audit.table_doc AS SELECT DISTINCT ON (schema_name, table_name) * FROM doc_df")

    def finish(self, parquet_dir: Path | None):
        self.x("UPDATE audit.load_batch SET finished_at = current_timestamp::TIMESTAMP, status = 'succeeded' WHERE load_batch_id = ?", self.batch)
        self.x("DROP SCHEMA ref CASCADE")
        if parquet_dir:
            parquet_dir.mkdir(parents=True, exist_ok=True)
            for s, t in self.con.execute("SELECT schema_name, table_name FROM duckdb_tables() WHERE schema_name IN ('dw','mart','audit')").fetchall():
                self.x(f"COPY {s}.{t} TO '{(parquet_dir / f'{s}.{t}.parquet').as_posix()}' (FORMAT parquet, COMPRESSION zstd)")
            log(f"Parquet copies written to {parquet_dir}")
        self.x("CHECKPOINT")
        self.con.close()
        self.a.out.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(self.out_tmp, self.a.out)
        log(f"done: {self.a.out} ({self.a.out.stat().st_size / 1e6:.0f} MB)")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--work", required=True, type=Path, help="folder written by loader.extract")
    ap.add_argument("--reference", type=Path, help="folder with the reference CSVs taken from the reports")
    ap.add_argument("--out", required=True, type=Path, help="DuckDB file to create, e.g. data/wetlands.duckdb")
    ap.add_argument("--parquet", type=Path, help="also write every dw/mart/audit table as Parquet to this folder")
    ap.add_argument("--by", default=os.environ.get("USER", "loader"), help="NetID recorded on the load batch and release")
    ap.add_argument("--memory", default="3GB", help="DuckDB memory limit (default 3GB)")
    ap.add_argument("--threads", type=int, default=os.cpu_count() or 2)
    ap.add_argument("--keep-staging", action="store_true", help="keep the staging tables (main.stg_*) in the output")
    a = ap.parse_args(argv)
    b = Builder(a)
    b.setup(); b.reference(); b.source_files(); b.raw_tables(); b.staging(); b.dimensions(); b.visits()
    b.manual_facts(); b.logger_facts(); b.visit_fact(); b.elevations(); b.reference_facts(); b.marts(); b.table_docs(); b.finish(a.parquet)


if __name__ == "__main__":
    main()
