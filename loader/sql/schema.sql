-- =====================================================================================
-- ISGS Wetlands Monitoring Data Warehouse — dimensional schema, DRAFT v2 (DuckDB >= 1.1)
--
-- Sources
--   v1 load : "Graph_Project_NNN.xlsx" gold exports (IDOT; IDNR exports share the layout)
--   later   : WaterDB field app (Postgres) publish step, raw logger files, lab reports,
--             Access reference tables (benchmarks, elevation reads, well construction),
--             Tollway master spreadsheets, external climate data
--
-- Layers (medallion)
--   raw   = bronze : every source row, all versions, typed only, with lineage
--   stg   = silver : normalised, QC'd rows (codes, statuses, dates, units repaired)
--   dw    = gold   : conformed dimensions + facts (one row per observation per release)
--   mart  = gold   : views/aggregates for reports, dashboards, hydrology criteria, QA
--   audit         : load batches, change log, version conflicts, anomalies, rules
--
-- Conventions
--   * Units: metres for levels/elevations (staff readings entered in US feet are converted; the
--     entered value and unit are kept), °C, inches for precipitation (+ generated mm),
--     µS/cm, NTU, m H2O for barometric pressure.
--   * DTW = LSE − WLE  (> 0 below land surface; < 0 water above land surface).
--   * Time: every timestamp is Central Standard Time all year (UTC−6, no daylight saving);
--     timestamped facts carry a generated UTC column.
--   * Monitoring year (MY) = Sep 1 .. Aug 31, named by its ending year (MY2026 = MY25-26).
--   * Releases: every observation fact carries release_key. Release 1.0 = values as published
--     in the gold spreadsheets (the official record). Later releases (corrections, recomputation
--     from raw data) add rows only for the observations they change; the dw.v_* views return
--     the latest release per observation.
--   * Integer surrogate keys; natural keys kept and unique. FK constraints only on small tables
--     inside one schema (DuckDB has no cross-schema FKs, and FK checks slow bulk loads).
--   * [PHASE 2] = designed now, not filled by the v1 spreadsheet load.
--     [ref data pending] = column waits for reference data from the team.
-- =====================================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS audit;

-- -------------------------------------------------------------------------------------
-- AUDIT / LINEAGE / RELEASES
-- -------------------------------------------------------------------------------------
CREATE SEQUENCE IF NOT EXISTS audit.seq_load_batch;
CREATE TABLE IF NOT EXISTS audit.load_batch (
    load_batch_id      INTEGER PRIMARY KEY DEFAULT nextval('audit.seq_load_batch'),
    started_at         TIMESTAMP NOT NULL DEFAULT current_timestamp,
    finished_at        TIMESTAMP,
    started_by         VARCHAR,                      -- NetID of the person or service account
    source_root        VARCHAR,
    n_files            INTEGER,
    status             VARCHAR CHECK (status IN ('running','succeeded','failed')),
    notes              VARCHAR
);

CREATE TABLE IF NOT EXISTS dw.dim_release (           -- versions of the warehouse content
    release_key        SMALLINT PRIMARY KEY,
    release_code       VARCHAR NOT NULL UNIQUE,      -- '1.0', '1.1', '2.0'
    title              VARCHAR NOT NULL,
    method             VARCHAR NOT NULL CHECK (method IN ('published_export','manual_correction','recomputed_from_raw','app_publish')),
    based_on_release_key SMALLINT,
    created_at         TIMESTAMP NOT NULL,
    created_by         VARCHAR NOT NULL,             -- NetID
    description        VARCHAR,                      -- what changed and why
    is_current         BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS audit.change_log (         -- who changed what, when and why (value level)
    change_id          BIGINT,
    release_key        SMALLINT NOT NULL,            -- -> dw.dim_release
    changed_at         TIMESTAMP NOT NULL,
    changed_by         VARCHAR NOT NULL,             -- NetID
    table_name         VARCHAR NOT NULL,
    natural_key        VARCHAR NOT NULL,
    column_name        VARCHAR NOT NULL,
    old_value          VARCHAR,
    new_value          VARCHAR,
    reason             VARCHAR NOT NULL,
    reference          VARCHAR                       -- ticket, e-mail, field note
);

CREATE TABLE IF NOT EXISTS dw.dim_source_file (
    source_file_key    INTEGER PRIMARY KEY,
    file_path          VARCHAR NOT NULL UNIQUE,      -- relative to the source root
    source_system      VARCHAR NOT NULL CHECK (source_system IN
                         ('graph_export','tollway_master_spreadsheet','access_db','waterdb_app',
                          'raw_logger_file','lab_report','sonde_export','survey_file','external')),
    program_code       VARCHAR,                      -- IDOT / IDNR / TOLLWAY
    folder_name        VARCHAR,
    isgs_site_num      SMALLINT,
    query_window_start DATE,                         -- graph exports: from the folder name (query window, not data extent)
    query_window_end   DATE,
    workbook_created   TIMESTAMP,                    -- docProps/core.xml (UTC)
    workbook_modified  TIMESTAMP,                    -- docProps/core.xml (UTC) => version order (rule R-01)
    created_by         VARCHAR,
    last_modified_by   VARCHAR,
    variant            VARCHAR NOT NULL DEFAULT 'standard' CHECK (variant IN ('standard','archive','baro_variant')),
    precedence_rank    SMALLINT,                     -- 1 = preferred version within the site
    file_sha256        VARCHAR,
    load_batch_id      INTEGER                       -- -> audit.load_batch
);

CREATE TABLE IF NOT EXISTS audit.reconciliation_rule (
    rule_id            VARCHAR PRIMARY KEY,
    title              VARCHAR NOT NULL,
    description        VARCHAR NOT NULL,
    applies_to         VARCHAR
);

CREATE TABLE IF NOT EXISTS audit.value_conflict (     -- one row per (observation, competing version, attribute)
    fact_table         VARCHAR NOT NULL,
    natural_key        VARCHAR NOT NULL,
    source_file_key    INTEGER NOT NULL,
    attribute          VARCHAR NOT NULL,
    value_num          DOUBLE,
    value_text         VARCHAR,
    is_selected        BOOLEAN NOT NULL,
    rule_id            VARCHAR,
    load_batch_id      INTEGER
);

CREATE TABLE IF NOT EXISTS audit.anomaly (
    anomaly_id         BIGINT,
    fact_table         VARCHAR NOT NULL,
    natural_key        VARCHAR NOT NULL,
    check_code         VARCHAR NOT NULL,             -- e.g. 'WLE_LT_50', 'SOIL_TEMP_RANGE', 'PRECIP_DAY_GT_6IN'
    observed_value     DOUBLE,
    action             VARCHAR NOT NULL CHECK (action IN ('flagged','excluded','corrected')),
    detail             VARCHAR,
    load_batch_id      INTEGER
);

-- -------------------------------------------------------------------------------------
-- RAW (bronze): one table per source family, all versions, lineage on every row
-- -------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.manual_reading (          -- WLE_GW / DTW_GW / WLE_SW / DTW_SW (wide sheets unpivoted)
    source_file_key INTEGER NOT NULL, sheet_name VARCHAR NOT NULL,
    layout          VARCHAR NOT NULL,                -- 'wide' | 'long'
    isgs_num_raw VARCHAR, code_raw VARCHAR, date_raw VARCHAR, time_raw VARCHAR,
    level_raw VARCHAR, status_raw VARCHAR, note_raw VARCHAR, load_batch_id INTEGER
);
CREATE TABLE IF NOT EXISTS raw.logger_reading (          -- GWl / SWl / GWlq / SWlq
    source_file_key INTEGER NOT NULL, sheet_name VARCHAR NOT NULL, isgs_num_raw VARCHAR, code_raw VARCHAR,
    obs_ts TIMESTAMP, wl DOUBLE, wle DOUBLE, dtw DOUBLE, temp_c DOUBLE,
    spc DOUBLE, tds DOUBLE, trb DOUBLE, do_mgl DOUBLE, do_pct DOUBLE, orp DOUBLE, ph DOUBLE,
    visit_date DATE, dl_time VARCHAR, note_raw VARCHAR, load_batch_id INTEGER
);
CREATE TABLE IF NOT EXISTS raw.soil_moisture_reading (   -- STMl
    source_file_key INTEGER NOT NULL, code_raw VARCHAR, obs_ts TIMESTAMP,
    level1 DOUBLE, level2 DOUBLE, level3 DOUBLE, level4 DOUBLE, level5 DOUBLE, temp_c DOUBLE,
    visit_date DATE, dl_time VARCHAR, load_batch_id INTEGER
);
CREATE TABLE IF NOT EXISTS raw.baro_reading (            -- RD_BARl
    source_file_key INTEGER NOT NULL, code_raw VARCHAR, obs_ts TIMESTAMP, baro_m_h2o DOUBLE, temp_c DOUBLE,
    visit_date DATE, dl_time VARCHAR, load_batch_id INTEGER
);
CREATE TABLE IF NOT EXISTS raw.precip_tip (              -- PPTl
    source_file_key INTEGER NOT NULL, code_raw VARCHAR, obs_ts TIMESTAMP, depth_in DOUBLE,
    visit_date DATE, dl_time VARCHAR, load_batch_id INTEGER
);
CREATE TABLE IF NOT EXISTS raw.precip_total (            -- PPTl-Da / PPTl-Mo / PPTl-Yr
    source_file_key INTEGER NOT NULL, sheet_name VARCHAR NOT NULL, code_raw VARCHAR, period_raw VARCHAR,
    total_in DOUBLE, load_batch_id INTEGER
);
CREATE TABLE IF NOT EXISTS raw.site_visit (              -- RD_VST
    source_file_key INTEGER NOT NULL, isgs_num_raw VARCHAR, visit_date DATE, crew_raw VARCHAR, note_raw VARCHAR,
    load_batch_id INTEGER
);
CREATE TABLE IF NOT EXISTS raw.soil_temperature (        -- RD_ST (wide, unpivoted)
    source_file_key INTEGER NOT NULL, isgs_num_raw VARCHAR, code_raw VARCHAR, obs_date DATE, value_raw VARCHAR,
    load_batch_id INTEGER
);
CREATE TABLE IF NOT EXISTS raw.logger_file (             -- [PHASE 2] vendor files (.wsl/.mon/.csv): RAW, BARO, BAROMERGED
    source_file_key INTEGER NOT NULL, file_kind VARCHAR,
    instrument_serial VARCHAR, logging_mode VARCHAR, pressure_unit VARCHAR, header_json VARCHAR,
    load_batch_id INTEGER
);

-- -------------------------------------------------------------------------------------
-- DIMENSIONS — organisation
-- -------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key                 INTEGER PRIMARY KEY,    -- yyyymmdd
    full_date                DATE NOT NULL UNIQUE,
    year                     SMALLINT, quarter TINYINT, month TINYINT, month_name VARCHAR, day_of_month TINYINT,
    day_of_year              SMALLINT, iso_week TINYINT, day_of_week TINYINT, day_name VARCHAR, is_weekend BOOLEAN,
    monitoring_year          SMALLINT NOT NULL,      -- Sep 1 .. Aug 31, named by ending year
    monitoring_year_label    VARCHAR NOT NULL,       -- 'MY25-26'
    monitoring_year_long     VARCHAR NOT NULL,       -- 'Sep. 1, 2025 - Aug. 31, 2026'
    month_of_monitoring_year TINYINT NOT NULL,       -- Sep = 1 .. Aug = 12
    met_season               VARCHAR                 -- DJF / MAM / JJA / SON (reports use spring = Mar–May)
);

CREATE TABLE IF NOT EXISTS dw.dim_program (               -- IDOT, IDNR, Tollway
    program_key             SMALLINT PRIMARY KEY,
    program_code            VARCHAR NOT NULL UNIQUE,
    program_name            VARCHAR NOT NULL,
    sponsor                 VARCHAR,
    grant_codes             VARCHAR
);

CREATE TABLE IF NOT EXISTS dw.dim_site (                  -- an ISGS-numbered site (called "project" in the exports)
    site_key                INTEGER PRIMARY KEY,
    isgs_site_num           SMALLINT NOT NULL UNIQUE,    -- "Graph_Project_049" -> 49
    site_name               VARCHAR,                 -- 'Morris', 'Kaskaskia River'
    site_type               VARCHAR,                 -- 'Wetland Mitigation Bank', 'Proposed Wetland Mitigation Bank',
                                                     -- 'Wetland Mitigation Site', 'Habitat Hydrology Monitoring Site', ...
    county                  VARCHAR,
    road_project            VARCHAR,                 -- e.g. 'IL 22'
    fa_number               VARCHAR,                 -- federal-aid number, e.g. 'FAP 337'
    sequence_number         VARCHAR,                 -- IDOT sequence #, e.g. '25891'
    total_site_area_ha      DOUBLE,
    target_compensation_area_ha DOUBLE,
    latitude DOUBLE, longitude DOUBLE,
    monitoring_status       VARCHAR,                 -- active / ceased
    first_obs_date          DATE,                    -- derived
    last_obs_date           DATE                     -- derived
);

CREATE TABLE IF NOT EXISTS dw.bridge_site_program (       -- a site can belong to several programs
    site_key                INTEGER NOT NULL REFERENCES dw.dim_site(site_key),
    program_key             SMALLINT NOT NULL REFERENCES dw.dim_program(program_key),
    PRIMARY KEY (site_key, program_key)
);

CREATE TABLE IF NOT EXISTS dw.dim_site_area (             -- monitored area within a site (Site 99: Areas 1, 2, 5, 6, 7)
    site_area_key           INTEGER PRIMARY KEY,
    site_key                INTEGER NOT NULL REFERENCES dw.dim_site(site_key),
    area_code               VARCHAR NOT NULL,        -- 'MAIN' when the site has no areas
    area_name               VARCHAR,
    total_area_ha           DOUBLE,
    in_scope                BOOLEAN NOT NULL DEFAULT TRUE,  -- e.g. Site 99 Areas 3 and 4 excluded at IDOT's request
    UNIQUE (site_key, area_code)
);

CREATE TABLE IF NOT EXISTS dw.dim_person (                -- ISGS staff: field scientists, project managers, data entry
    person_key              INTEGER PRIMARY KEY,
    initials                VARCHAR UNIQUE,          -- 'ETP', 'NAS', ...
    full_name               VARCHAR,                 -- [ref data pending]
    netid                   VARCHAR UNIQUE           -- UIUC NetID (login identity in the app)
);

CREATE TABLE IF NOT EXISTS dw.bridge_site_person (        -- project managers per site or area, over time
    site_key                INTEGER NOT NULL REFERENCES dw.dim_site(site_key),
    site_area_key           INTEGER,                 -- set when the role is area-specific
    person_key              INTEGER NOT NULL REFERENCES dw.dim_person(person_key),
    person_role             VARCHAR NOT NULL CHECK (person_role IN ('primary_pm','secondary_pm','coordinator')),
    valid_from              DATE NOT NULL,
    valid_to                DATE NOT NULL DEFAULT DATE '9999-12-31'
);

CREATE TABLE IF NOT EXISTS dw.site_history_event (        -- site timeline as printed in the reports
    site_key                INTEGER NOT NULL REFERENCES dw.dim_site(site_key),
    event_date              DATE NOT NULL,
    date_precision          VARCHAR NOT NULL DEFAULT 'day' CHECK (date_precision IN ('day','month','season','year')),
    event_type              VARCHAR,                 -- 'report_submitted', 'installation', 'construction', 'access_lost', ...
    description             VARCHAR NOT NULL
);

-- -------------------------------------------------------------------------------------
-- DIMENSIONS — stations, elevations, instruments
-- -------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_station (               -- physical monitoring location
    station_key             INTEGER PRIMARY KEY,
    site_key                INTEGER NOT NULL REFERENCES dw.dim_site(site_key),
    site_area_key           INTEGER NOT NULL REFERENCES dw.dim_site_area(site_area_key),
    station_code            VARCHAR NOT NULL,        -- code without input suffix: '14SR', '2-4S', 'AR2', 'RG53', 'STM53', 'BARO74'
    station_kind            VARCHAR NOT NULL CHECK (station_kind IN
                              ('GW_WELL','SW_GAUGE','RAIN_GAUGE','BAROMETER','SOIL_MOISTURE','SOIL_TEMPERATURE')),
    code_prefix             VARCHAR,                 -- '2' in 2-4S (Site 99 area); '09' in 09-05SR (Sites 31/43: to confirm)
    nest_number             VARCHAR,                 -- '14' for 14L/14M/14S/14SR
    depth_class             VARCHAR,                 -- VS / S / U / M / L / D (GW only)
    depth_class_desc        VARCHAR,                 -- VS, S shallow soil zone; U upper; M middle; L lower; D deep
    wetland_hydrology_use   VARCHAR,                 -- 'yes' (VS, S) | 'pm_decision' (U) | 'no' (M, L, D, other kinds)
    replacement_seq         TINYINT NOT NULL DEFAULT 0, -- 0 original, 1 = R, 2 = R2 ...
    predecessor_station_key INTEGER,                 -- 3SR -> 3S
    location_group          VARCHAR,                 -- reporting location across replacements: '3S/3SR', 'D/DR'
    wle_equation            VARCHAR,                 -- 'w' well, 's' staff/stream (Access LUT_Station_InstType)
    graph_group             VARCHAR,                 -- report graph panel, e.g. 'Northwest' [ref data pending]
    well_depth_m            DOUBLE,                  -- [ref data pending: Access WellConstruction]
    screen_top_m            DOUBLE,
    screen_bottom_m         DOUBLE,
    stickup_init_m          DOUBLE,
    latitude DOUBLE, longitude DOUBLE,               -- [ref data pending]
    install_date            DATE,
    decommission_date       DATE,                    -- e.g. destroyed by plowing
    first_obs_date          DATE,                    -- derived
    last_obs_date           DATE,                    -- derived
    UNIQUE (site_key, station_code, station_kind)
);

CREATE TABLE IF NOT EXISTS dw.station_code_alias (       -- raw codes -> station + input type (rule R-02)
    site_key                INTEGER NOT NULL,
    code_raw                VARCHAR NOT NULL,        -- '11-1 VS', '14SR_M', '14SR_INS', 'ST_13S'
    station_key             INTEGER NOT NULL REFERENCES dw.dim_station(station_key),
    instrument_type_code    VARCHAR,                 -- decoded suffix: M, INS, DVR, L, AQT, ...
    first_seen_file_key     INTEGER,
    last_seen_file_key      INTEGER,
    PRIMARY KEY (site_key, code_raw)
);

CREATE TABLE IF NOT EXISTS dw.dim_benchmark (             -- surveyed reference point of a site; never edited once confirmed
    benchmark_key           INTEGER PRIMARY KEY,
    site_key                INTEGER NOT NULL REFERENCES dw.dim_site(site_key),
    benchmark_name          VARCHAR,
    easting                 DOUBLE,
    northing                DOUBLE,
    ortho_height_m          DOUBLE,
    state_plane_zone        VARCHAR,                 -- 'Illinois East' | 'Illinois West'
    vertical_datum          VARCHAR,                 -- 'NAVD88' | 'NGVD29' | Great Lakes datum
    elevation_source        VARCHAR,                 -- 'ISGS OPUS' | 'ISGS LEVEL' | 'IDOT' | 'NGS'
    active_from             DATE,
    active_to               DATE NOT NULL DEFAULT DATE '9999-12-31',
    note                    VARCHAR
);

CREATE TABLE IF NOT EXISTS dw.dim_instrument_type (
    instrument_type_key     INTEGER PRIMARY KEY,
    instrument_type_code    VARCHAR NOT NULL UNIQUE, -- M, STAFF, L, L2, DVR, INS, AQT, AXM, DEC, TB, SOL, THERM, STM
    method                  VARCHAR NOT NULL CHECK (method IN ('manual','logger')),
    manufacturer            VARCHAR,
    model_family            VARCHAR,
    entry_unit              VARCHAR,                 -- manual inputs: 'm' (well tape, 0.001) | 'ft' (staff gauge, 0.01)
    description             VARCHAR
);

CREATE TABLE IF NOT EXISTS dw.dim_instrument (            -- [PHASE 2] a physical unit, registered by serial number
    instrument_key          INTEGER PRIMARY KEY,
    serial_number           VARCHAR NOT NULL UNIQUE,
    instrument_type_key     INTEGER NOT NULL REFERENCES dw.dim_instrument_type(instrument_type_key),
    model                   VARCHAR,                 -- e.g. 'Aqua TROLL 200', 'BaroTROLL'
    is_vented               BOOLEAN,                 -- IDOT/IDNR In-Situ loggers vented; Tollway both
    pressure_range          VARCHAR,
    status                  VARCHAR                  -- in service / retired / lost
);

CREATE TABLE IF NOT EXISTS dw.dim_deployment (            -- an instrument input installed at a station for a period
    deployment_key          INTEGER PRIMARY KEY,
    station_key             INTEGER NOT NULL REFERENCES dw.dim_station(station_key),
    instrument_type_key     INTEGER NOT NULL REFERENCES dw.dim_instrument_type(instrument_type_key),
    instrument_key          INTEGER,                 -- [PHASE 2] -> dim_instrument
    installed_at            TIMESTAMP,
    removed_at              TIMESTAMP,
    logging_interval_min    SMALLINT,                -- 15 / 30 / 60 / 180
    logging_mode            VARCHAR,                 -- 'pressure' | 'depth' | 'level_surface' | 'level_dtw'
    reference_level_m       DOUBLE,                  -- Lr when a level mode is used
    specific_gravity        DOUBLE,
    baro_station_key        INTEGER,                 -- barometer used for compensation
    baro_compensation       VARCHAR NOT NULL DEFAULT 'standard', -- 'standard' | 'EC25' | 'SwanRd' | 'nearby_baro' | 'weather_station'
    note                    VARCHAR
);

CREATE TABLE IF NOT EXISTS dw.dim_logger_download (       -- one logger record segment, closed by a download
    download_key            INTEGER PRIMARY KEY,
    deployment_key          INTEGER NOT NULL REFERENCES dw.dim_deployment(deployment_key),
    visit_key               INTEGER,                 -- -> dim_visit
    download_date           DATE,                    -- "Visit Date" column of the logger sheets
    download_time           TIME,                    -- "DL Time" (CST)
    first_obs_ts            TIMESTAMP,
    last_obs_ts             TIMESTAMP,
    n_observations          INTEGER,
    raw_file_name           VARCHAR                  -- [PHASE 2]
);

CREATE TABLE IF NOT EXISTS dw.dim_compensation_run (      -- how WL was produced from raw pressure
    compensation_run_key    INTEGER PRIMARY KEY,
    method                  VARCHAR NOT NULL,        -- 'vendor_baromerge' (release 1.0) | 'isgs_python'
    code_version            VARCHAR,
    interpolation           VARCHAR,                 -- e.g. 'PCHIP'
    run_at                  TIMESTAMP,
    run_by                  VARCHAR,
    note                    VARCHAR
);

-- Elevation history (Type 2, joined by date/time range). Rule R-11: a survey value applies from its
-- survey date forward; the first known value is backfilled to the start of the record.
CREATE TABLE IF NOT EXISTS dw.station_elevation_history (  -- station-level survey values
    station_elev_id         INTEGER PRIMARY KEY,
    station_key             INTEGER NOT NULL REFERENCES dw.dim_station(station_key),
    valid_from_date         DATE NOT NULL,           -- survey date; DATE '1900-01-01' for a backfilled first value
    valid_to_date           DATE NOT NULL DEFAULT DATE '9999-12-31',  -- exclusive
    lse_m                   DOUBLE,                  -- land surface elevation (SW gauge: telespar bolt / staff zero)
    mpe_m                   DOUBLE,                  -- measuring point elevation (top of casing / staff / telespar)
    staff_offset_m          DOUBLE,                  -- SW manual
    staff_length_m          DOUBLE,                  -- SW manual
    benchmark_key           INTEGER,
    origin                  VARCHAR NOT NULL CHECK (origin IN ('survey','derived_from_export','manual_override')),
    n_supporting_readings   INTEGER,
    source_file_key         INTEGER,
    is_current              BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.sensor_offset_history (     -- logger-input values
    sensor_offset_id        INTEGER PRIMARY KEY,
    station_key             INTEGER NOT NULL REFERENCES dw.dim_station(station_key),
    instrument_type_key     INTEGER NOT NULL REFERENCES dw.dim_instrument_type(instrument_type_key),
    valid_from_ts           TIMESTAMP NOT NULL,
    valid_to_ts             TIMESTAMP NOT NULL DEFAULT TIMESTAMP '9999-12-31 00:00:00', -- exclusive
    mpo_m                   DOUBLE,                  -- measuring point offset: MP down to the logger reference (tape)
    so_m                    DOUBLE,                  -- sensor offset of the logger model (e.g. 0.018 m Diver)
    sensor_zero_elev_m      DOUBLE NOT NULL,         -- = MPE − (MPO − SO); from exports: WLE − WL
    origin                  VARCHAR NOT NULL CHECK (origin IN ('survey','derived_from_export','manual_override')),
    n_supporting_obs        INTEGER,
    source_file_key         INTEGER
);

-- -------------------------------------------------------------------------------------
-- DIMENSIONS — visits, statuses, flags, parameters, criteria, external stations
-- -------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.dim_visit (                 -- a field visit to a site (may span several days)
    visit_key               INTEGER PRIMARY KEY,
    site_key                INTEGER NOT NULL REFERENCES dw.dim_site(site_key),
    visit_start_date        DATE NOT NULL,
    visit_end_date          DATE NOT NULL,
    visit_note              VARCHAR,
    origin                  VARCHAR NOT NULL CHECK (origin IN ('RD_VST','logger_download','manual_reading','waterdb_app')),
    UNIQUE (site_key, visit_start_date)
);

CREATE TABLE IF NOT EXISTS dw.bridge_visit_person (
    visit_key               INTEGER NOT NULL REFERENCES dw.dim_visit(visit_key),
    person_key              INTEGER NOT NULL REFERENCES dw.dim_person(person_key),
    person_role             VARCHAR NOT NULL CHECK (person_role IN ('field_scientist','second_field_scientist','crew','entered_by')),
    PRIMARY KEY (visit_key, person_key, person_role)
);

CREATE TABLE IF NOT EXISTS dw.dim_read_status (
    read_status_key         SMALLINT PRIMARY KEY,
    status_code             VARCHAR NOT NULL UNIQUE,
    status_text             VARCHAR NOT NULL,
    was_read                BOOLEAN NOT NULL,
    has_numeric_value       BOOLEAN NOT NULL,
    hydro_interpretation    VARCHAR NOT NULL         -- 'MEASURED' | 'BELOW_WELL_BOTTOM' | 'AT_WELL_BOTTOM' | 'UNKNOWN'
);

CREATE TABLE IF NOT EXISTS dw.dim_qa_flag (               -- junk dimension built from logger "Note" text (rule R-06)
    qa_flag_key             INTEGER PRIMARY KEY,     -- 0 = no flag
    note_text               VARCHAR NOT NULL UNIQUE,
    category                VARCHAR NOT NULL,        -- NONE, DRY_BELOW_THRESHOLD, PARAM_AE, FROZEN, TURBIDITY_FILTER,
                                                     -- SPC_EXCLUDED, NEGATIVE_WL, FLATLINE, SENSOR_ISSUE, OTHER
    threshold_m             DOUBLE,
    value_excluded          BOOLEAN NOT NULL,
    hydro_interpretation    VARCHAR NOT NULL,        -- 'MEASURED' | 'BELOW_SENSOR' | 'UNKNOWN'
    reviewed                BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS dw.dim_parameter (
    parameter_key           SMALLINT PRIMARY KEY,
    parameter_code          VARCHAR NOT NULL UNIQUE,
    parameter_name          VARCHAR NOT NULL,
    unit                    VARCHAR NOT NULL,
    source_column           VARCHAR,
    is_derived              BOOLEAN NOT NULL DEFAULT FALSE  -- e.g. chloride estimated from SpC
);

CREATE TABLE IF NOT EXISTS dw.dim_sensor_position (       -- soil-moisture probe position (Level1..Level5)
    sensor_position_key     TINYINT PRIMARY KEY,
    position_no             TINYINT NOT NULL,
    depth_cm                DOUBLE                   -- [ref data pending]
);

CREATE TABLE IF NOT EXISTS dw.dim_hydrology_criterion (   -- wetland-hydrology tests used in the IDOT report
    criterion_key           SMALLINT PRIMARY KEY,
    criterion_code          VARCHAR NOT NULL UNIQUE,
    saturation_depth_m      DOUBLE NOT NULL,         -- water table shallower than this: DTW < 0.3048 (1 ft)
    max_inundation_depth_m  DOUBLE NOT NULL,         -- inundation counts up to 2 m of water (DTW >= −2)
    min_pct_growing_season  DOUBLE,                  -- 5 / 12.5 (continuous)
    min_consecutive_days    SMALLINT,                -- 14
    growing_season_method   VARCHAR NOT NULL,        -- which dw.growing_season method the test uses
    reference               VARCHAR
);

CREATE TABLE IF NOT EXISTS dw.dim_climate_station (       -- external stations: MRCC, WARM/ICN, USGS and USACE gauges
    climate_station_key     INTEGER PRIMARY KEY,
    network                 VARCHAR NOT NULL,        -- 'MRCC' | 'WARM_ICN' | 'USGS' | 'USACE' | 'NWS'
    station_id              VARCHAR NOT NULL,        -- e.g. '110500', '07010000'
    station_name            VARCHAR,
    latitude DOUBLE, longitude DOUBLE,
    UNIQUE (network, station_id)
);

CREATE TABLE IF NOT EXISTS dw.bridge_site_climate_station (
    site_key                INTEGER NOT NULL REFERENCES dw.dim_site(site_key),
    climate_station_key     INTEGER NOT NULL REFERENCES dw.dim_climate_station(climate_station_key),
    purpose                 VARCHAR NOT NULL,        -- 'precipitation' | 'growing_season_1987' | 'soil_temperature' | 'river_stage'
    PRIMARY KEY (site_key, climate_station_key, purpose)
);

CREATE TABLE IF NOT EXISTS dw.growing_season (            -- per site, year and method
    site_key                INTEGER NOT NULL REFERENCES dw.dim_site(site_key),
    calendar_year           SMALLINT NOT NULL,
    method                  VARCHAR NOT NULL,        -- '1987_MRCC_28F_MEDIAN' | '2010_SOIL_TEMP_5C' | '2010_VEGETATION'
    start_date              DATE NOT NULL,
    length_days             SMALLINT NOT NULL,
    end_date                DATE NOT NULL,
    source_climate_station_key INTEGER,              -- MRCC or WARM station; NULL for on-site soil temperature
    note                    VARCHAR,
    PRIMARY KEY (site_key, calendar_year, method)
);

-- [PHASE 2] water sampling
CREATE TABLE IF NOT EXISTS dw.dim_sample (               -- one bottle set taken at a station on a visit
    sample_key              INTEGER PRIMARY KEY,
    lab_sample_id           VARCHAR NOT NULL UNIQUE, -- predetermined sequence assigned by the ISWS HEAL lab
    bottle_set              VARCHAR,
    station_key             INTEGER,                 -- NULL for an equipment blank
    visit_key               INTEGER,
    collected_at            TIMESTAMP,
    sample_type             VARCHAR NOT NULL CHECK (sample_type IN ('regular','field_duplicate','equipment_blank')),
    duplicate_of_sample_key INTEGER,
    lab_name                VARCHAR DEFAULT 'ISWS HEAL'
);

CREATE TABLE IF NOT EXISTS dw.dim_analyte (               -- ~40 lab analytes
    analyte_key             SMALLINT PRIMARY KEY,
    analyte_code            VARCHAR NOT NULL UNIQUE, -- 'CL', 'NA', 'CA', 'SO4', 'ALK', 'TDS', 'TSS', ...
    analyte_name            VARCHAR NOT NULL,
    unit                    VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_regulatory_standard (   -- thresholds printed in the reports
    standard_key            SMALLINT PRIMARY KEY,
    analyte_key             SMALLINT,
    parameter_key           SMALLINT,
    medium                  VARCHAR NOT NULL,        -- 'groundwater Class III' | 'surface water' | 'TMDL' | ...
    limit_value             DOUBLE NOT NULL,
    unit                    VARCHAR NOT NULL,
    source                  VARCHAR,                 -- e.g. 'IPCB 2023'
    effective_from          DATE
);

-- -------------------------------------------------------------------------------------
-- FACTS
-- -------------------------------------------------------------------------------------

-- F1  Manual water-level reading.  Grain: station x reading date x release.
CREATE TABLE IF NOT EXISTS dw.fact_manual_water_reading (
    release_key             SMALLINT NOT NULL,       -- -> dim_release
    date_key                INTEGER NOT NULL,        -- -> dim_date
    station_key             INTEGER NOT NULL,        -- -> dim_station (GW_WELL | SW_GAUGE)
    site_key                INTEGER NOT NULL,        -- -> dim_site
    visit_key               INTEGER,                 -- -> dim_visit
    instrument_type_key     INTEGER NOT NULL,        -- -> dim_instrument_type (M | STAFF)
    read_status_key         SMALLINT NOT NULL,       -- -> dim_read_status
    reading_time            TIME,                    -- time of the manual reading (Access TimeOfWL), CST
    measured_value          DOUBLE,                  -- as entered: tape depth below MP (m) or staff reading (ft) [app source]
    measured_unit           VARCHAR,                 -- 'm' | 'ft'
    water_level_elev_m      DOUBLE,                  -- WLE as published (GW: MPE − tape depth; SW: LSE + staff reading)
    depth_to_water_m        DOUBLE,                  -- DTW as published (= LSE − WLE)
    below_threshold         BOOLEAN GENERATED ALWAYS AS (depth_to_water_m < 0.3048) VIRTUAL,  -- the gray cells
    reading_note            VARCHAR,
    source_file_key         INTEGER NOT NULL,        -- version selected (rule R-01)
    n_source_versions       SMALLINT NOT NULL,
    has_version_conflict    BOOLEAN NOT NULL,
    load_batch_id           INTEGER,
    PRIMARY KEY (release_key, station_key, date_key)
);

-- F2  Logger water level (GWl, SWl and the level part of GWlq/SWlq).
--     Grain: station x instrument type x timestamp x release (x baro-compensation variant via deployment).
CREATE TABLE IF NOT EXISTS dw.fact_logger_water_level (
    release_key             SMALLINT NOT NULL,
    obs_ts                  TIMESTAMP NOT NULL,      -- CST
    obs_ts_utc              TIMESTAMP GENERATED ALWAYS AS (obs_ts + INTERVAL 6 HOUR) VIRTUAL,
    date_key                INTEGER NOT NULL,
    station_key             INTEGER NOT NULL,
    site_key                INTEGER NOT NULL,
    instrument_type_key     INTEGER NOT NULL,        -- L, L2, DVR, INS, AQT, AXM
    deployment_key          INTEGER,                 -- -> dim_deployment
    download_key            INTEGER,                 -- -> dim_logger_download
    compensation_run_key    INTEGER,                 -- -> dim_compensation_run
    qa_flag_key             INTEGER NOT NULL DEFAULT 0,
    water_level_m           DOUBLE,                  -- WL: water above the sensor ("head"), barometrically compensated
    water_temp_c            DOUBLE,
    water_level_elev_m      DOUBLE,                  -- WLE as published
    depth_to_water_m        DOUBLE,                  -- DTW as published
    source_file_key         INTEGER NOT NULL,
    n_source_versions       SMALLINT NOT NULL,
    has_version_conflict    BOOLEAN NOT NULL,
    load_batch_id           INTEGER
);

-- F3  [PHASE 2] Raw logger reading before compensation.  Grain: deployment x timestamp.
CREATE TABLE IF NOT EXISTS dw.fact_logger_raw_reading (
    obs_ts                  TIMESTAMP NOT NULL,      -- CST
    date_key                INTEGER NOT NULL,
    station_key             INTEGER NOT NULL,
    deployment_key          INTEGER NOT NULL,
    download_key            INTEGER,
    raw_pressure            DOUBLE,                  -- absolute or gauge pressure as recorded
    pressure_unit           VARCHAR,                 -- 'psi' | 'cmH2O' | 'mbar' | 'kPa'
    raw_level               DOUBLE,                  -- level/depth as recorded when the logger ran in a level mode
    raw_temp_c              DOUBLE,
    source_file_key         INTEGER NOT NULL,
    load_batch_id           INTEGER
);

-- F4  Other sensor series, long format.
--     Grain: station x instrument x timestamp x parameter x probe position x release.
--     Water quality (SpC, turbidity, ...), soil moisture and temperature, barometric pressure.
CREATE TABLE IF NOT EXISTS dw.fact_sensor_reading (
    release_key             SMALLINT NOT NULL,
    obs_ts                  TIMESTAMP NOT NULL,
    obs_ts_utc              TIMESTAMP GENERATED ALWAYS AS (obs_ts + INTERVAL 6 HOUR) VIRTUAL,
    date_key                INTEGER NOT NULL,
    station_key             INTEGER NOT NULL,
    site_key                INTEGER NOT NULL,
    instrument_type_key     INTEGER NOT NULL,
    parameter_key           SMALLINT NOT NULL,
    sensor_position_key     TINYINT NOT NULL DEFAULT 0,
    deployment_key          INTEGER,
    download_key            INTEGER,
    qa_flag_key             INTEGER NOT NULL DEFAULT 0,
    value                   DOUBLE,
    source_file_key         INTEGER NOT NULL,
    n_source_versions       SMALLINT NOT NULL,
    load_batch_id           INTEGER
);

-- F5  Precipitation tips.  Grain: rain gauge x tip timestamp.
CREATE TABLE IF NOT EXISTS dw.fact_precip_tip (
    obs_ts                  TIMESTAMP NOT NULL,
    date_key                INTEGER NOT NULL,
    station_key             INTEGER NOT NULL,
    site_key                INTEGER NOT NULL,
    download_key            INTEGER,
    depth_in                DOUBLE NOT NULL,         -- 0.01 in per tip
    source_file_key         INTEGER NOT NULL,
    load_batch_id           INTEGER,
    PRIMARY KEY (station_key, obs_ts)
);

-- F6  Daily on-site precipitation.  Grain: rain gauge x day x release.
CREATE TABLE IF NOT EXISTS dw.fact_precip_daily (
    release_key             SMALLINT NOT NULL,
    date_key                INTEGER NOT NULL,
    station_key             INTEGER NOT NULL,
    site_key                INTEGER NOT NULL,
    instrument_type_key     INTEGER NOT NULL,        -- TB | SOL
    precip_in               DOUBLE NOT NULL,
    precip_mm               DOUBLE GENERATED ALWAYS AS (precip_in * 25.4) VIRTUAL,
    n_tips                  INTEGER,
    derivation              VARCHAR NOT NULL CHECK (derivation IN ('from_tips','export_daily')),
    is_suspect              BOOLEAN NOT NULL DEFAULT FALSE,
    source_file_key         INTEGER NOT NULL,
    load_batch_id           INTEGER,
    PRIMARY KEY (release_key, station_key, date_key)
);

-- F7  Monthly climate-station data (external).  Grain: climate station x month.
CREATE TABLE IF NOT EXISTS dw.fact_climate_monthly (
    climate_station_key     INTEGER NOT NULL,
    year                    SMALLINT NOT NULL,
    month                   TINYINT NOT NULL,
    precip_in               DOUBLE,
    snowfall_in             DOUBLE,
    is_complete             BOOLEAN,
    normal_precip_in        DOUBLE,                  -- 30-year normal (NWCC)
    below_normal_30pct_in   DOUBLE,                  -- 30% below-normal threshold (WETS, 2-parameter gamma)
    above_normal_30pct_in   DOUBLE,                  -- 30% above-normal threshold
    normals_period          VARCHAR,                 -- '1991-2020'
    source_file_key         INTEGER,
    PRIMARY KEY (climate_station_key, year, month)
);

-- F8  Manual soil temperature (RD_ST).  Grain: station x date.
CREATE TABLE IF NOT EXISTS dw.fact_soil_temperature_manual (
    date_key                INTEGER NOT NULL,
    station_key             INTEGER NOT NULL,
    site_key                INTEGER NOT NULL,
    read_status_key         SMALLINT NOT NULL,
    soil_temp_c             DOUBLE,
    source_file_key         INTEGER NOT NULL,
    PRIMARY KEY (station_key, date_key)
);

-- F9  Station survey reading (Access LSE_Read, MPE_Read, MPO_Read, SO_Read; app elevation edits).
--     Grain: station x survey date x measurement type. Feeds the two elevation-history tables.
CREATE TABLE IF NOT EXISTS dw.fact_station_survey_reading (
    date_key                INTEGER NOT NULL,
    station_key             INTEGER NOT NULL,
    site_key                INTEGER NOT NULL,
    visit_key               INTEGER,
    instrument_type_key     INTEGER,                 -- set for MPO/SO (logger input)
    measurement_type        VARCHAR NOT NULL CHECK (measurement_type IN ('LSE','MPE','MPO','SO','STAFF_OFFSET','STAFF_LENGTH')),
    value_m                 DOUBLE,
    read_status_key         SMALLINT,
    benchmark_key           INTEGER,
    survey_method           VARCHAR,                 -- 'GPS' | 'total station' | 'rod and level' | 'tape'
    note                    VARCHAR,                 -- e.g. 'Well pushed down as of 5/2025'
    source_file_key         INTEGER NOT NULL,
    PRIMARY KEY (station_key, date_key, measurement_type)
);

-- F10 Site visit (factless + derived counts).  Grain: visit.
CREATE TABLE IF NOT EXISTS dw.fact_site_visit (
    visit_key               INTEGER PRIMARY KEY,
    date_key                INTEGER NOT NULL,        -- first day of the visit
    site_key                INTEGER NOT NULL,
    n_days                  SMALLINT,
    n_people                SMALLINT,
    n_stations_read         SMALLINT,
    n_stations_not_read     SMALLINT,
    n_loggers_downloaded    SMALLINT,
    n_samples               SMALLINT                 -- [PHASE 2]
);

-- F11 Wetland-hydrology area (GIS output entered per report).  Grain: site area x year x criterion.
CREATE TABLE IF NOT EXISTS dw.fact_wetland_hydrology_area (
    site_key                INTEGER NOT NULL,
    site_area_key           INTEGER NOT NULL,
    calendar_year           SMALLINT NOT NULL,       -- growing-season year
    criterion_key           SMALLINT NOT NULL,
    area_ha                 DOUBLE,
    area_ac                 DOUBLE GENERATED ALWAYS AS (area_ha * 2.4710538) VIRTUAL,
    assessed_area_ha        DOUBLE,                  -- total (monitored) area assessed
    is_estimate             BOOLEAN NOT NULL DEFAULT FALSE,  -- e.g. Morris estimated from historical data
    note                    VARCHAR,
    PRIMARY KEY (site_area_key, calendar_year, criterion_key)
);

-- F12 [PHASE 2] Field parameters measured at sampling (flow-through cell).  Grain: sample x parameter.
CREATE TABLE IF NOT EXISTS dw.fact_field_parameter (
    sample_key              INTEGER NOT NULL,
    parameter_key           SMALLINT NOT NULL,       -- WATER_TEMP, PH, SPC, TURB, ORP, DO
    date_key                INTEGER NOT NULL,
    station_key             INTEGER,
    value                   DOUBLE,
    source_file_key         INTEGER NOT NULL,
    PRIMARY KEY (sample_key, parameter_key)
);

-- F13 [PHASE 2] Laboratory result.  Grain: sample x analyte.
CREATE TABLE IF NOT EXISTS dw.fact_lab_result (
    sample_key              INTEGER NOT NULL,
    analyte_key             SMALLINT NOT NULL,
    date_key                INTEGER NOT NULL,        -- collection date
    station_key             INTEGER,
    result_value            DOUBLE,
    qualifier               VARCHAR,                 -- '<' below detection, ...
    is_detected             BOOLEAN,
    mdl                     DOUBLE,                  -- method detection limit (Analyte_MDL tab)
    qc_recovery_pct         DOUBLE,                  -- QC_Recovery tab
    lab_batch               VARCHAR,
    source_file_key         INTEGER NOT NULL,
    PRIMARY KEY (sample_key, analyte_key)
);

-- -------------------------------------------------------------------------------------
-- VIEWS: latest release + recomputed elevations (rules R-03, R-11)
-- -------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW dw.v_logger_water_level AS
WITH cur AS (
    SELECT f.* FROM dw.fact_logger_water_level f
    JOIN dw.dim_release r USING (release_key)
    QUALIFY row_number() OVER (PARTITION BY f.station_key, f.instrument_type_key, f.deployment_key, f.obs_ts
                               ORDER BY r.created_at DESC) = 1)
SELECT cur.*,
       so.sensor_zero_elev_m,
       cur.water_level_m + so.sensor_zero_elev_m                               AS wle_recomputed_m,
       se.lse_m,
       se.lse_m - (cur.water_level_m + so.sensor_zero_elev_m)                  AS dtw_recomputed_m,
       cur.depth_to_water_m < 0.3048                                           AS below_threshold
FROM cur
LEFT JOIN dw.sensor_offset_history so
       ON so.station_key = cur.station_key AND so.instrument_type_key = cur.instrument_type_key
      AND cur.obs_ts >= so.valid_from_ts AND cur.obs_ts < so.valid_to_ts
LEFT JOIN dw.station_elevation_history se
       ON se.station_key = cur.station_key
      AND CAST(cur.obs_ts AS DATE) >= se.valid_from_date AND CAST(cur.obs_ts AS DATE) < se.valid_to_date;

CREATE OR REPLACE VIEW dw.v_manual_water_reading AS
WITH cur AS (
    SELECT f.* FROM dw.fact_manual_water_reading f
    JOIN dw.dim_release r USING (release_key)
    QUALIFY row_number() OVER (PARTITION BY f.station_key, f.date_key ORDER BY r.created_at DESC) = 1)
SELECT cur.*, d.full_date AS reading_date, rs.status_code, rs.was_read, rs.hydro_interpretation,
       se.lse_m, se.mpe_m,
       coalesce(cur.depth_to_water_m, se.lse_m - cur.water_level_elev_m) AS depth_to_water_best_m
FROM cur
JOIN dw.dim_date d USING (date_key)
JOIN dw.dim_read_status rs USING (read_status_key)
LEFT JOIN dw.station_elevation_history se
       ON se.station_key = cur.station_key AND d.full_date >= se.valid_from_date AND d.full_date < se.valid_to_date;

-- -------------------------------------------------------------------------------------
-- MARTS
-- -------------------------------------------------------------------------------------

-- Hydrograph series (report graphs plot "Well 3S" and "Well 3S (logger)")
CREATE OR REPLACE VIEW mart.v_hydrograph AS
SELECT station_key, site_key, obs_ts, 'logger' AS series, water_level_elev_m, depth_to_water_m,
       water_temp_c, qa_flag_key, CAST(NULL AS SMALLINT) AS read_status_key
FROM dw.v_logger_water_level
UNION ALL
SELECT station_key, site_key, reading_date + coalesce(reading_time, TIME '12:00:00'),
       'manual', water_level_elev_m, depth_to_water_best_m, NULL, NULL, read_status_key
FROM dw.v_manual_water_reading;

-- Daily hydrology per station; a reading meets the test when -2 m <= DTW < 0.3048 m (rule R-12)
CREATE OR REPLACE VIEW mart.v_station_daily_hydrology AS
WITH l AS (
    SELECT v.station_key, v.site_key, v.date_key,
           count(*)                                                         AS n_obs,
           count(v.water_level_m)                                           AS n_valid,
           count(*) FILTER (WHERE q.hydro_interpretation = 'BELOW_SENSOR')  AS n_dry_censored,
           min(v.depth_to_water_m) AS min_dtw_m, avg(v.depth_to_water_m) AS mean_dtw_m, max(v.depth_to_water_m) AS max_dtw_m,
           avg(v.water_level_elev_m) AS mean_wle_m, min(v.water_level_elev_m) AS min_wle_m,
           count(*) FILTER (WHERE v.depth_to_water_m < 0.3048 AND v.depth_to_water_m >= -2.0) AS n_meeting
    FROM dw.v_logger_water_level v JOIN dw.dim_qa_flag q USING (qa_flag_key)
    GROUP BY ALL)
SELECT l.*,
       n_meeting::DOUBLE / nullif(n_valid + n_dry_censored, 0)             AS frac_meeting,
       (n_meeting::DOUBLE / nullif(n_valid + n_dry_censored, 0)) >= 0.5    AS is_saturated_day  -- day rule: open question
FROM l;

-- Hydroperiod per station, year and criterion (growing season chosen by the criterion's method)
CREATE OR REPLACE VIEW mart.v_station_hydroperiod AS
WITH days AS (
    SELECT h.station_key, h.site_key, d.full_date, d.year, h.is_saturated_day,
           c.criterion_key, c.criterion_code, c.min_pct_growing_season, c.min_consecutive_days,
           gs.start_date, gs.end_date, gs.length_days
    FROM mart.v_station_daily_hydrology h
    JOIN dw.dim_date d USING (date_key)
    CROSS JOIN dw.dim_hydrology_criterion c
    JOIN dw.growing_season gs ON gs.site_key = h.site_key AND gs.calendar_year = d.year
                              AND gs.method = c.growing_season_method
    WHERE d.full_date BETWEEN gs.start_date AND gs.end_date),
runs AS (
    SELECT *, full_date - CAST(row_number() OVER (PARTITION BY station_key, criterion_key, year, is_saturated_day ORDER BY full_date) AS INTEGER) AS grp
    FROM days),
agg AS (
    SELECT station_key, site_key, year, criterion_key, criterion_code,
           any_value(min_pct_growing_season) AS min_pct, any_value(min_consecutive_days) AS min_days,
           any_value(length_days)              AS gs_days,
           count(*)                            AS days_with_data,
           count(*) FILTER (WHERE is_saturated_day) AS days_saturated
    FROM days GROUP BY ALL),
longest AS (
    SELECT station_key, criterion_key, year, max(n) AS longest_run_days
    FROM (SELECT station_key, criterion_key, year, grp, count(*) AS n FROM runs WHERE is_saturated_day GROUP BY ALL) GROUP BY ALL)
SELECT a.*, coalesce(l.longest_run_days, 0) AS longest_run_days,
       100.0 * coalesce(l.longest_run_days, 0) / a.gs_days AS longest_run_pct_gs,
       100.0 * a.days_with_data / a.gs_days                AS data_coverage_pct,
       (a.min_pct IS NULL OR 100.0 * coalesce(l.longest_run_days, 0) / a.gs_days > a.min_pct)
       AND (a.min_days IS NULL OR coalesce(l.longest_run_days, 0) >= a.min_days) AS meets_criterion
FROM agg a LEFT JOIN longest l USING (station_key, criterion_key, year);

-- Report table "Well locations meeting wetland hydrology criteria" (replacements combined: 3S/3SR)
CREATE OR REPLACE VIEW mart.v_location_criteria AS
SELECT s.site_key, coalesce(s.location_group, s.station_code) AS location_id, h.year, h.criterion_code,
       bool_or(h.meets_criterion) AS meets_criterion,
       max(h.longest_run_days)    AS longest_run_days
FROM mart.v_station_hydroperiod h
JOIN dw.dim_station s USING (station_key)
WHERE s.station_kind = 'GW_WELL' AND s.wetland_hydrology_use IN ('yes','pm_decision')
GROUP BY ALL;

-- Report table "Surface-water gauge elevations meeting criteria": the highest daily-minimum
-- elevation sustained for the required number of consecutive growing-season days
CREATE OR REPLACE VIEW mart.v_gauge_criterion_elevation AS
WITH daily AS (
    SELECT h.station_key, h.site_key, d.full_date, d.year, h.min_wle_m
    FROM mart.v_station_daily_hydrology h JOIN dw.dim_date d USING (date_key)
    JOIN dw.dim_station s USING (station_key) WHERE s.station_kind = 'SW_GAUGE'),
need AS (
    SELECT c.criterion_key, c.criterion_code, gs.site_key, gs.calendar_year AS year, gs.start_date, gs.end_date,
           CAST(coalesce(c.min_consecutive_days, ceil(gs.length_days * c.min_pct_growing_season / 100.0)) AS INTEGER) AS n_days
    FROM dw.dim_hydrology_criterion c JOIN dw.growing_season gs ON gs.method = c.growing_season_method),
windows AS (
    SELECT d1.station_key, n.criterion_code, n.year, d1.full_date AS window_start,
           min(d2.min_wle_m) AS sustained_wle_m, count(d2.full_date) AS n_present, any_value(n.n_days) AS n_days
    FROM daily d1
    JOIN need n ON n.site_key = d1.site_key AND n.year = d1.year AND d1.full_date BETWEEN n.start_date AND n.end_date
    JOIN daily d2 ON d2.station_key = d1.station_key
                 AND d2.full_date BETWEEN d1.full_date AND d1.full_date + (n.n_days - 1)
    GROUP BY ALL)
SELECT station_key, criterion_code, year, max(sustained_wle_m) AS criterion_elevation_m,
       max(sustained_wle_m) / 0.3048 AS criterion_elevation_ft
FROM windows WHERE n_present = n_days
GROUP BY ALL;

-- Water-quality summary statistics per station and monitoring year (e.g. specific-conductivity table)
CREATE OR REPLACE VIEW mart.v_wq_summary AS
SELECT f.station_key, f.site_key, d.monitoring_year, p.parameter_code, p.unit,
       count(f.value) AS n, avg(f.value) AS mean, min(f.value) AS minimum,
       median(f.value) AS median, max(f.value) AS maximum
FROM dw.fact_sensor_reading f
JOIN dw.dim_date d USING (date_key) JOIN dw.dim_parameter p USING (parameter_key)
JOIN dw.dim_qa_flag q USING (qa_flag_key)
WHERE NOT q.value_excluded
GROUP BY ALL;

-- On-site precipitation by month
CREATE OR REPLACE VIEW mart.v_precip_monthly AS
SELECT f.station_key, f.site_key, d.year, d.month, d.monitoring_year,
       sum(f.precip_in) AS precip_in, count(*) AS n_days, bool_or(f.is_suspect) AS has_suspect_day
FROM dw.fact_precip_daily f JOIN dw.dim_date d USING (date_key) GROUP BY ALL;

-- Climate-station precipitation against normals (report precipitation graphs, "% of normal")
CREATE OR REPLACE VIEW mart.v_climate_vs_normal AS
SELECT b.site_key, c.station_name, m.year, m.month, m.precip_in, m.normal_precip_in,
       m.below_normal_30pct_in, m.above_normal_30pct_in,
       CASE WHEN m.precip_in > m.above_normal_30pct_in THEN 'above'
            WHEN m.precip_in < m.below_normal_30pct_in THEN 'below' ELSE 'normal' END AS normal_range,
       100.0 * m.precip_in / nullif(m.normal_precip_in, 0) AS pct_of_normal
FROM dw.fact_climate_monthly m
JOIN dw.dim_climate_station c USING (climate_station_key)
JOIN dw.bridge_site_climate_station b ON b.climate_station_key = m.climate_station_key AND b.purpose = 'precipitation';

-- QA: logger download completeness
CREATE OR REPLACE VIEW mart.v_download_qa AS
SELECT dl.*, dp.station_key, s.station_code, it.instrument_type_code, dp.logging_interval_min,
       CAST(datediff('minute', dl.first_obs_ts, dl.last_obs_ts) / nullif(dp.logging_interval_min, 0) + 1 AS BIGINT) AS expected_obs,
       dl.n_observations::DOUBLE /
         nullif(datediff('minute', dl.first_obs_ts, dl.last_obs_ts) / nullif(dp.logging_interval_min, 0) + 1, 0) AS completeness
FROM dw.dim_logger_download dl
JOIN dw.dim_deployment dp USING (deployment_key)
JOIN dw.dim_station s ON s.station_key = dp.station_key
JOIN dw.dim_instrument_type it ON it.instrument_type_key = dp.instrument_type_key;

-- -------------------------------------------------------------------------------------
-- SEED: static domains
-- -------------------------------------------------------------------------------------
INSERT OR IGNORE INTO dw.dim_program VALUES
 (1,'IDOT','IDOT Wetland Mitigation and Habitat Hydrology Monitoring','Illinois Department of Transportation','D6099, D4429'),
 (2,'IDNR','IDNR monitoring (incl. Coastal Management)','Illinois Department of Natural Resources',NULL),
 (3,'TOLLWAY','Tollway water-quality monitoring','Illinois State Toll Highway Authority','D5482 (ITHA 004516)');

INSERT OR IGNORE INTO dw.dim_release VALUES
 (1,'1.0','Published gold spreadsheets (Graph_Project exports)','published_export',NULL,TIMESTAMP '2026-12-16 00:00:00','tbd',
  'Values exactly as published in the exported workbooks; conflicts between exports resolved by rule R-01.',TRUE);

INSERT OR IGNORE INTO dw.dim_instrument_type VALUES
 (1,'M','manual',NULL,'Water-level tape','m','Manual tape reading in a well, recorded to 0.001 m (suffix _M)'),
 (2,'STAFF','manual',NULL,'Staff gauge','ft','Surface-water staff gauge, recorded to 0.01 US ft and converted to m'),
 (3,'L','logger','Solinst (assumed)','Levelogger',NULL,'Pressure transducer, suffix _L'),
 (4,'L2','logger','Solinst (assumed)','Levelogger (2nd unit)',NULL,'Second logger at the same station, suffix _L2'),
 (5,'DVR','logger','Van Essen','Diver',NULL,'Non-vented; compensated as raw pressure − baro pressure (cmH2O); suffix _DVR'),
 (6,'INS','logger','In-Situ','Level TROLL / Rugged TROLL',NULL,'Pressure transducer (vented in IDOT/IDNR), suffix _INS'),
 (7,'AQT','logger','In-Situ','Aqua TROLL 200',NULL,'Level, temperature, specific conductivity; suffix _AQT'),
 (8,'AXM','logger',NULL,'(to confirm)',NULL,'Multiparameter sonde with turbidity, suffix _AXM'),
 (9,'DEC','logger','METER/Decagon (assumed)','Soil moisture sensor',NULL,'Suffix _DEC (STM52_DEC)'),
 (10,'TB','logger',NULL,'Tipping-bucket rain gauge (unheated)',NULL,'0.01 in per tip (RGnn)'),
 (11,'SOL','logger',NULL,'(to confirm)',NULL,'Rain gauge variant, suffix _SOL'),
 (12,'THERM','manual',NULL,'Soil thermometer',NULL,'RD_ST soil temperature'),
 (13,'STM','logger',NULL,'Soil moisture / temperature station',NULL,'STMnn without suffix');

INSERT OR IGNORE INTO dw.dim_read_status VALUES
 (1,'READ_VALUE','(numeric value)',TRUE,TRUE,'MEASURED'),
 (2,'READ_DRY','Read - dry',TRUE,FALSE,'BELOW_WELL_BOTTOM'),
 (3,'READ_MUDDY','Read - muddy',TRUE,FALSE,'AT_WELL_BOTTOM'),
 (4,'READ_WET_TIP','Read - wet tip',TRUE,FALSE,'AT_WELL_BOTTOM'),
 (5,'READ_FROZEN','Read - frozen',TRUE,FALSE,'UNKNOWN'),
 (6,'READ_OTHER','Read - other',TRUE,FALSE,'UNKNOWN'),
 (7,'READ_ERROR','Read - error',TRUE,FALSE,'UNKNOWN'),
 (8,'NOT_READ_FLOODED','Not read - flooded',FALSE,FALSE,'UNKNOWN'),
 (9,'NOT_READ_INACCESSIBLE','Not read - inaccessible',FALSE,FALSE,'UNKNOWN'),
 (10,'NOT_READ_DAMAGED','Not read - damaged',FALSE,FALSE,'UNKNOWN'),
 (11,'NOT_READ_NOT_FOUND','Not read - not found',FALSE,FALSE,'UNKNOWN'),
 (12,'NOT_READ_REMOVED','Not read - removed',FALSE,FALSE,'UNKNOWN'),
 (13,'NOT_READ_DISCONTINUED','Not read - discontinued',FALSE,FALSE,'UNKNOWN'),
 (14,'NOT_READ_FROZEN','Not read - frozen',FALSE,FALSE,'UNKNOWN'),
 (15,'NOT_READ_OTHER','Not read - other',FALSE,FALSE,'UNKNOWN'),
 (16,'INVALID','(invalid)',FALSE,FALSE,'UNKNOWN');

INSERT OR IGNORE INTO dw.dim_parameter VALUES
 (1,'WATER_TEMP','Water temperature','°C','T / Temperature (water-level loggers)',FALSE),
 (2,'SPC','Specific conductivity','µS/cm','Spc',FALSE),
 (3,'TDS','Total dissolved solids','mg/L','TDS',FALSE),
 (4,'TURB','Turbidity','NTU','TRB',FALSE),
 (5,'DO','Dissolved oxygen','mg/L','DO',FALSE),
 (6,'DO_PCT','Dissolved oxygen saturation','%','DOS',FALSE),
 (7,'ORP','Oxidation-reduction potential','mV','ORP',FALSE),
 (8,'PH','pH','pH units','PH',FALSE),
 (9,'VWC','Volumetric water content','m3/m3','Level1..Level5 (STMl)',FALSE),
 (10,'SOIL_TEMP','Soil temperature','°C','Temperature (STMl)',FALSE),
 (11,'BARO','Barometric pressure','m H2O','Baro / Level (RD_BARl)',FALSE),
 (12,'AIR_TEMP','Air temperature (baro logger)','°C','T / Temperature (RD_BARl)',FALSE),
 (13,'DISCHARGE','Stream discharge','ft3/s',NULL,FALSE),
 (14,'EST_CHLORIDE','Chloride estimated from specific conductivity','mg/L',NULL,TRUE);

INSERT OR IGNORE INTO dw.dim_sensor_position VALUES (0,0,NULL),(1,1,NULL),(2,2,NULL),(3,3,NULL),(4,4,NULL),(5,5,NULL);

INSERT OR IGNORE INTO dw.dim_qa_flag (qa_flag_key, note_text, category, threshold_m, value_excluded, hydro_interpretation, reviewed)
VALUES (0, '', 'NONE', NULL, FALSE, 'MEASURED', TRUE);

INSERT OR IGNORE INTO dw.dim_hydrology_criterion VALUES
 (1,'1987_5PCT',0.3048,2.0,5.0,NULL,'1987_MRCC_28F_MEDIAN','1987 Manual: inundated or saturated continuously for > 5% of the growing season'),
 (2,'1987_12_5PCT',0.3048,2.0,12.5,NULL,'1987_MRCC_28F_MEDIAN','1987 Manual: > 12.5% of the growing season (conclusive)'),
 (3,'2010_14DAYS',0.3048,2.0,NULL,14,'2010_SOIL_TEMP_5C','2010 Midwest Region Supplement: 14 or more consecutive days');

INSERT OR IGNORE INTO audit.reconciliation_rule VALUES
 ('R-01','Version precedence','Within a site, export files rank by variant (standard first), then workbook_modified desc, then query_window_end desc. Per observation key the best-ranked file wins; all versions stay in raw.* and differing ones go to audit.value_conflict.','all facts'),
 ('R-02','Code normalisation','Station code = raw code without input suffix (_M,_L,_L2,_DVR,_INS,_AQT,_AXM,_DEC,_SOL,_staff), spaces removed, upper-cased, 11-1VS -> 11-01VS, ST_ prefix removed. Mapping kept in dw.station_code_alias.','dim_station'),
 ('R-03','Published values are the record','Release 1.0 stores WLE and DTW exactly as published, plus the raw WL. Recomputed values (WL + elevation history) appear beside them in the views and become a new release only when the team adopts them.','fact_logger_water_level, fact_manual_water_reading'),
 ('R-04','Wide-to-long manual sheets','Older wide sheets are unpivoted; a non-numeric cell is the read status. WLE and DTW come from one field observation and are joined per station and date.','fact_manual_water_reading'),
 ('R-05','Excel type repair','ISGS_Num stored as a date is converted back to its serial (1900 leap-year bug handled); serial dates converted with epoch 1899-12-30.','all'),
 ('R-06','QA notes','Logger Note text maps to dim_qa_flag; dry-flagged rows are kept as censored observations.','fact_logger_water_level, fact_sensor_reading'),
 ('R-07','Precipitation','Daily on-site precipitation from tips where present, else PPTl-Da; monthly/yearly sheets only as checks; > 6 in/day flagged.','fact_precip_daily'),
 ('R-08','Baro-compensation variants','Alternate compensation files are loaded as deployments with baro_compensation set and never preferred.','fact_logger_water_level'),
 ('R-09','Overlapping logger records','Loggers are rarely cleared, so downloads overlap; a duplicated timestamp keeps the row from the later download.','fact_logger_water_level'),
 ('R-10','Out-of-scope sheets','Empty sheets and one-off analysis sheets are not loaded.','raw'),
 ('R-11','Elevation validity','A survey value applies from its survey date forward; the first known value is backfilled to the start of the record. Logger sensor zero = MPE − (MPO − SO).','station_elevation_history, sensor_offset_history'),
 ('R-12','Wetland hydrology test','A reading meets the test when -2.0 m <= DTW < 0.3048 m; the growing season comes from dw.growing_season by the criterion''s method.','mart'),
 ('R-13','Time','All timestamps are Central Standard Time (UTC-6) all year, no daylight saving.','all timestamped facts');

-- dim_date: 1995-01-01 .. 2040-12-31 (monitoring year rolls over on Sep 1)
INSERT OR IGNORE INTO dw.dim_date
SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER), d::DATE, year(d), quarter(d), month(d), monthname(d), day(d),
       dayofyear(d), weekofyear(d), isodow(d), dayname(d), isodow(d) >= 6,
       year(d) + (month(d) >= 9)::INTEGER,
       'MY' || right(CAST(year(d) + (month(d) >= 9)::INTEGER - 1 AS VARCHAR), 2) || '-' || right(CAST(year(d) + (month(d) >= 9)::INTEGER AS VARCHAR), 2),
       'Sep. 1, ' || (year(d) + (month(d) >= 9)::INTEGER - 1) || ' - Aug. 31, ' || (year(d) + (month(d) >= 9)::INTEGER),
       ((month(d) + 3) % 12) + 1,
       CASE WHEN month(d) IN (12, 1, 2) THEN 'DJF' WHEN month(d) IN (3, 4, 5) THEN 'MAM'
            WHEN month(d) IN (6, 7, 8) THEN 'JJA' ELSE 'SON' END
FROM range(DATE '1995-01-01', DATE '2041-01-01', INTERVAL 1 DAY) t(d);
