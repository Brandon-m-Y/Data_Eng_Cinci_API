-- ============================================================
-- Cincinnati Traffic Crash Reports (CPD) — Star Schema, BigQuery
-- Source: Socrata dataset 7iz8-ecuw (data.cincinnati-oh.gov). History up
--         to 2026-10-14 came from rvmt-pkmq, which the city made private on
--         2026-10-15; see TWO SOURCES below.
-- Manual (state-anchored) surrogate key pattern
-- Run order: Section 10, then 1, 2, 7 on --setup (safe to rerun);
--            Sections 3, 4, 5, 6, 9 every load (--delta or --full);
--            Section 11 only when a load fails.
--            Section 8 is retired (folded into Section 5).
--            Sections 3, 4, 5, 9 and 11 take query parameters (@window_start,
--            @reprocess, @load_id, ...) supplied by Run_Pipeline.py, which also
--            holds the ETL lease (Section 10) for the whole run.
-- The dataset is written `crashes` so this file runs as-is in the console;
-- Run_Pipeline.py substitutes GCP_DATASET for it (Pipeline_Config.render).
-- ============================================================


-- ============================================================
-- TWO SOURCES, ONE FACT. fact_crash_person.source_dataset names the feed
-- each crash came from:
--   'rvmt-pkmq'  the history: 221,289 crashes through 2026-08-24, loaded
--                until 2026-10-14. That feed is gone, so these rows are
--                FROZEN. No load rewrites, re-hashes or deletes them, and
--                --reprocess can no longer rebuild them: these tables are the
--                only copy (crashes_archive_rvmt holds a backup taken
--                2026-10-15). A load's one write to them is filling
--                `neighborhood` once (Section 5).
--   '7iz8-ecuw'  everything since. This feed republishes the whole history
--                too, so a staged crash is loaded only when its reportnumber
--                is not already a history localreportno. They are the same
--                police report number: 220,957 of the 221,289 history
--                crashes match one in the new feed, and the two feeds'
--                leftovers (332 and 311) don't match each other on time and
--                block address, so they are different crashes, not re-keyed
--                ones.
-- 7iz8-ecuw publishes fewer columns. Its crashes carry NULL for zip,
-- community council, CPD neighborhood, road class, severity id and exact
-- age; the cleaning view (Section 1) maps the rest.
--
-- GRAIN: one row per PERSON/UNIT involved in one crash.
-- Measured on 7iz8-ecuw (449,817 rows, 2026-10-15):
--   :id            unique per person-row, but only within one Socrata
--                  publish: every republish regenerates all :id and :version
--                  values (measured on rvmt-pkmq; same behaviour assumed)
--   reportnumber   221,268 distinct -> crash level (~2.03 rows per crash).
--                  This feed has no instanceid, so its crashes use the
--                  report number as instanceid: Section 5 replaces the fact
--                  crash by crash on it. History instanceids are GUIDs and
--                  can't collide with it.
-- instanceid and localreportno are therefore degenerate dimensions.
-- Staging must receive the UNdeduped feed — deduping on reportnumber
-- collapses the grain to one row per crash and throws away every passenger
-- and pedestrian. Section 6's persons_per_crash catches it if it happens.
-- The one dedupe that IS applied: a driver row repeated exactly (Section 5).
--
-- TWO CODING ERAS: Ohio re-coded its crash report around 2019 and the feed
-- mixes both vintages in the same columns. The numeric prefix is not stable:
--   injuries         '1 - FATAL' (old) and '5 - FATAL' (new) are the same
--                    outcome — the old scale runs fatal->none, the new one
--                    none->fatal
--   crashseverityid  '1','2','3' (old) alongside '201901'..'201905' (new)
--                    (rvmt-pkmq only; 7iz8-ecuw dates the era instead)
--   unittype         '03 - MID SIZE' (old) vs '03 - SPORT UTILITY VEHICLE' (new);
--                    CPD's 2026-11 reporting system drops the code: 'SUV'
-- So every dimension is keyed on the RAW string and carries a canonical
-- attribute that reconciles the eras. Group by the canonical column; never
-- order by the raw prefix.
-- ============================================================


-- ============================================================
-- SECTION 1: TABLE DDL + MIGRATIONS + CLEANING VIEW (--setup; safe to rerun)
-- Note: BigQuery PK/FK constraints are metadata only (NOT ENFORCED).
-- Uniqueness and referential integrity are guaranteed by the load
-- logic in Sections 4 and 5, not by the engine.
-- ============================================================

-- Staging: raw 7iz8-ecuw payload, all STRING because the JSON API returns
-- every column as a string. Typing happens in the cleaning view below, so a
-- malformed value can't fail the load — it lands, and SAFE_CAST quarantines
-- it where Section 6 can count it. ':' is illegal in BigQuery column names,
-- so the Socrata system fields are renamed.
CREATE TABLE IF NOT EXISTS crashes.stg_crash_person (
  socrata_id                      STRING,   -- :id
  socrata_version                 STRING,   -- :version
  socrata_created_at              STRING,   -- :created_at
  socrata_updated_at              STRING,   -- :updated_at (see watermark note, Section 3)
  reportnumber                    STRING,   -- police report number: the crash key
  unitno                          STRING,   -- vehicle/unit within the crash
  eventdate                       STRING,   -- when the crash happened
  reportdate                      STRING,   -- when it was reported
  address                         STRING,   -- exact house number; the view masks it to the block
  latitude                        STRING,
  longitude                       STRING,
  snaneighborhood                 STRING,   -- the city's current SNA neighborhoods
  crashlocation                   STRING,
  lightconditionsprimary          STRING,
  roadconditionsprimary           STRING,
  roadcontour                     STRING,
  roadsurface                     STRING,
  weather                         STRING,
  mannerofcrash                   STRING,
  crashseverity                   STRING,   -- label only, no code: 'Property Damage Only'
  typeofperson                    STRING,
  unittype                        STRING,   -- the unit's vehicle type, on every person row in it
  gender                          STRING,
  agerange                        STRING,   -- '15 or Under', '16-19', ... '75+', 'Unknown'
  injuries                        STRING
);

-- Role-playing: joined twice from the fact (crash date, reported date).
CREATE TABLE IF NOT EXISTS crashes.dim_date (
  date_key          INT64  NOT NULL,        -- smart key: YYYYMMDD
  full_date         DATE   NOT NULL,
  day_of_week       INT64  NOT NULL,        -- 1 = Sunday ... 7 = Saturday
  day_of_week_name  STRING NOT NULL,
  day_of_week_abbr  STRING NOT NULL,        -- 'MON', same form as the dropped source column
  is_weekend        BOOL   NOT NULL,
  day_of_month      INT64  NOT NULL,
  week_of_year      INT64  NOT NULL,        -- ISO week
  month_number      INT64  NOT NULL,
  month_name        STRING NOT NULL,
  year_month        STRING NOT NULL,        -- '2024-07'
  quarter           INT64  NOT NULL,
  year              INT64  NOT NULL,
  PRIMARY KEY (date_key) NOT ENFORCED
);

-- Minute grain: 1,440 fixed rows. Kept separate from dim_date so the calendar
-- isn't multiplied by 1,440 rows per day.
CREATE TABLE IF NOT EXISTS crashes.dim_time (
  time_key          INT64  NOT NULL,        -- smart key: HHMM (0 .. 2359)
  time_of_day       TIME   NOT NULL,
  hour_24           INT64  NOT NULL,
  hour_12           INT64  NOT NULL,
  am_pm             STRING NOT NULL,
  minute_of_hour    INT64  NOT NULL,
  hour_label        STRING NOT NULL,        -- '15:00-15:59'
  time_of_day_band  STRING NOT NULL,        -- Overnight / Morning Rush / ...
  is_rush_hour      BOOL   NOT NULL,
  is_overnight      BOOL   NOT NULL,
  PRIMARY KEY (time_key) NOT ENFORCED
);

-- Highest-cardinality dimension. Exact lat/long are NOT here: each unit in a
-- crash is geocoded separately, so coordinates made nearly every row unique
-- (19,999 distinct in a 20,000-row sample) and the dimension grew as large as
-- the fact. They live on the fact instead. This keeps the descriptive
-- location — block address, neighborhoods, road class — that analysts group by.
CREATE TABLE IF NOT EXISTS crashes.dim_location (
  location_key                    INT64  NOT NULL,
  location_nk                     STRING NOT NULL,  -- MD5 of the raw attribute tuple
  address                         STRING,           -- block level, '23XX BOUDINOT AV'
  zip                             STRING,           -- NULL unless exactly 5 digits
  community_council_neighborhood  STRING,
  cpd_neighborhood                STRING,           -- whitespace collapsed ('MOUNT  AUBURN')
  sna_neighborhood                STRING,
  road_class_code                 STRING,
  road_class_desc                 STRING,
  crash_location_raw              STRING,
  crash_location                  STRING,           -- prefix stripped
  is_intersection                 BOOL,
  PRIMARY KEY (location_key) NOT ENFORCED
);

-- Junk dimension: built from the combinations actually observed, not the
-- Cartesian product (~79,000 combinations, almost all of which never occur).
CREATE TABLE IF NOT EXISTS crashes.dim_conditions (
  conditions_key        INT64  NOT NULL,
  conditions_nk         STRING NOT NULL,    -- delimited raw tuple
  light_conditions_raw  STRING,
  light_conditions      STRING,
  is_dark               BOOL,
  road_conditions_raw   STRING,
  road_conditions       STRING,
  is_slick              BOOL,               -- wet / snow / ice / slush / standing water
  road_contour_raw      STRING,
  road_contour          STRING,
  is_curve              BOOL,
  is_grade              BOOL,
  road_surface_raw      STRING,
  road_surface          STRING,
  weather_raw           STRING,
  weather               STRING,
  is_adverse_weather    BOOL,               -- anything but clear / cloudy / unknown
  PRIMARY KEY (conditions_key) NOT ENFORCED
);

-- Manner + severity kept together: they're always queried together and
-- splitting severity out buys a ~6-row table and an extra join.
CREATE TABLE IF NOT EXISTS crashes.dim_crash_type (
  crash_type_key         INT64  NOT NULL,
  crash_type_nk          STRING NOT NULL,
  manner_of_crash_raw    STRING,
  manner_of_crash        STRING,
  is_collision           BOOL,              -- FALSE for 'not collision between two MV in transport'
  crash_severity_raw     STRING,
  crash_severity_id_raw  STRING,
  crash_severity         STRING,            -- canonical across both eras
  crash_severity_rank    INT64,             -- 1 = PDO ... 5 = fatal, 0 = unknown
  is_injury_crash        BOOL,
  is_fatal_crash         BOOL,
  coding_era             STRING,            -- 'Pre-2019' | '2019+' | 'Unknown'
  PRIMARY KEY (crash_type_key) NOT ENFORCED
);

-- Junk dimension. Age is banded here; the raw integer stays on the fact so it
-- can still be averaged. age_band is each source's own banding: exact-age
-- bands for rvmt-pkmq, the published ranges for 7iz8-ecuw. They agree from
-- 25 up and differ below it (16-20/21-24 vs 16-19/20-24); the fact's
-- age_range is the one banding both share.
CREATE TABLE IF NOT EXISTS crashes.dim_person_profile (
  person_profile_key    INT64  NOT NULL,
  person_profile_nk     STRING NOT NULL,
  type_of_person_raw    STRING,
  type_of_person        STRING,             -- Driver / Occupant / Pedestrian
  is_motorist           BOOL,
  unit_type_raw         STRING,
  unit_type             STRING,             -- prefix stripped
  unit_category         STRING,             -- coarse rollup, era-independent
  gender_raw            STRING,
  gender                STRING,             -- Male / Female / Unknown
  age_band              STRING,
  age_band_sort         INT64,              -- so bands sort by age, not alphabetically
  injury_severity_raw   STRING,
  injury_severity       STRING,             -- canonical KABCO across both eras
  injury_severity_code  STRING,             -- K / A / B / C / O / U
  injury_severity_rank  INT64,              -- 1 = none ... 5 = fatal, 0 = unknown
  PRIMARY KEY (person_profile_key) NOT ENFORCED
);

CREATE TABLE IF NOT EXISTS crashes.fact_crash_person (
  crash_date_key       INT64  NOT NULL,     -- role-playing dim_date
  reported_date_key    INT64  NOT NULL,     -- role-playing dim_date
  crash_time_key       INT64  NOT NULL,
  location_key         INT64  NOT NULL,
  conditions_key       INT64  NOT NULL,
  crash_type_key       INT64  NOT NULL,
  person_profile_key   INT64  NOT NULL,
  instanceid           STRING NOT NULL,     -- degenerate dimension: the crash key (= reportnumber for 7iz8-ecuw)
  localreportno        STRING,              -- degenerate dimension: the police report number
  source_dataset       STRING,              -- 'rvmt-pkmq' (frozen history) | '7iz8-ecuw' (see TWO SOURCES)
  socrata_id           STRING NOT NULL,     -- Socrata row id; regenerated on every republish, NOT a stable key
  crash_date           DATE,                -- carried into the fact for partitioning
  crash_datetime       DATETIME,
  reporting_lag_hours  FLOAT64,             -- reported minus occurred; negative = bad data
  latitude             FLOAT64,             -- per unit; NULL as a PAIR with longitude if
  longitude            FLOAT64,              -- missing or outside Hamilton County
  -- Geodesic metres from Fountain Square, the centre of downtown (Section 5).
  -- Derived from latitude/longitude, so it inherits their published fuzz:
  -- usable in aggregate, meaningless for a single crash. See Section 5.
  distance_to_cbd_m    FLOAT64,
  -- Measures are INT64, not BOOL, so they're additive: SUM(is_fatal) is a
  -- fatality count, AVG(is_injured) an injury rate.
  person_count         INT64  NOT NULL,     -- always 1
  is_injured           INT64  NOT NULL,     -- injury_severity_rank >= 2 (possible injury or worse)
  is_fatal             INT64  NOT NULL,     -- injury_severity_rank  = 5
  age                  INT64,               -- raw, validated 0-110; NULL for 'BB', 'NN', 913, ...
                                            -- rvmt-pkmq only: 7iz8-ecuw publishes ranges
  -- '00-15' '16-19' '20-24' '25-34' '35-44' '45-54' '55-64' '65-74' '75+'
  -- 'Unknown', which sort as written. 7iz8-ecuw's own ranges, and the history
  -- banded the same way from its exact age (Section 1), so it is the one age
  -- band that means the same thing for both sources.
  age_range            STRING,
  -- The SNA neighborhood as 7iz8-ecuw names it, for crashes from BOTH
  -- sources: history crashes are matched to the new feed by report number
  -- (Section 5). dim_location's neighborhood columns are rvmt-pkmq's own
  -- schemes and are NULL for 7iz8-ecuw crashes, so this is the only
  -- neighborhood that spans the whole fact. NULL for the 332 history crashes
  -- the new feed doesn't have.
  neighborhood         STRING,
  socrata_version      STRING,              -- ETL audit
  socrata_updated_at   TIMESTAMP,           -- ETL audit
  loaded_at            TIMESTAMP NOT NULL,  -- ETL audit
  crash_hash           STRING,              -- ETL change detection: MD5 of the crash's raw rows (Section 5)
  FOREIGN KEY (crash_date_key)    REFERENCES crashes.dim_date(date_key)                     NOT ENFORCED,
  FOREIGN KEY (reported_date_key)  REFERENCES crashes.dim_date(date_key)                     NOT ENFORCED,
  FOREIGN KEY (crash_time_key)     REFERENCES crashes.dim_time(time_key)                     NOT ENFORCED,
  FOREIGN KEY (location_key)       REFERENCES crashes.dim_location(location_key)             NOT ENFORCED,
  FOREIGN KEY (conditions_key)     REFERENCES crashes.dim_conditions(conditions_key)         NOT ENFORCED,
  FOREIGN KEY (crash_type_key)     REFERENCES crashes.dim_crash_type(crash_type_key)         NOT ENFORCED,
  FOREIGN KEY (person_profile_key) REFERENCES crashes.dim_person_profile(person_profile_key) NOT ENFORCED
)
-- Monthly, not daily: ~82 rows/day would make ~5,000 tiny daily partitions
-- whose metadata costs more than the pruning saves.
PARTITION BY DATE_TRUNC(crash_date, MONTH)
CLUSTER BY crash_type_key, person_profile_key, location_key;

-- ETL audit: one row per pipeline load. Section 5 inserts it inside the fact
-- transaction (status 'fact_committed'), Section 9 marks it 'succeeded' once
-- the ML panel is published, and Section 11 marks it 'failed' (inserting it
-- if the load failed before the fact commit). fact_committed_at says whether
-- a failed load had already changed the fact. window_start is the crash-date
-- watermark a delta load pulled from; NULL on a full load.
-- socrata_updated_at records which Socrata publish the load read — the one
-- use :updated_at has on this feed (see Section 3).
CREATE TABLE IF NOT EXISTS crashes.etl_load_log (
  load_id              STRING    NOT NULL,
  load_mode            STRING    NOT NULL,  -- 'delta' | 'full' | 'reprocess'
  window_start         DATE,                -- delta watermark; NULL = full history
  started_at           TIMESTAMP NOT NULL,
  finished_at          TIMESTAMP NOT NULL,  -- last status change
  rows_staged          INT64,
  fact_inserted        INT64,               -- fact rows inserted
  fact_updated         INT64,               -- NULL since the crash-level replace: rows are never updated
  fact_deleted         INT64,               -- fact rows deleted (replaced + removed upstream)
  socrata_updated_at   STRING,              -- publish stamp of the staged feed
  crashes_new          INT64,               -- crashes loaded for the first time
  crashes_changed      INT64,               -- existing crashes rewritten because their content changed
  crashes_removed      INT64,               -- crashes deleted because the feed dropped them
  crashes_deferred     INT64,               -- changed crashes a delta left for the next full load (Section 5)
  status               STRING,              -- 'fact_committed' | 'succeeded' | 'failed'; NULL before 2026-09-19
  error_message        STRING,              -- first line of the error when status = 'failed'
  fact_committed_at    TIMESTAMP            -- when this load's fact transaction committed; NULL = fact untouched
);

-- The source switch (2026-10-15). CREATE TABLE IF NOT EXISTS never alters an
-- existing table, so --setup adds these columns to a fact built before them
-- (production did that on 2026-10-15). It stays for one case: the history
-- restored from crashes_archive_rvmt, which predates them. On a current or
-- fresh fact it's a no-op, and the INFORMATION_SCHEMA guard keeps it from
-- spending metadata-update quota.
IF (SELECT COUNT(*) FROM crashes.INFORMATION_SCHEMA.COLUMNS
    WHERE table_name = 'fact_crash_person'
      AND column_name IN ('source_dataset', 'age_range', 'neighborhood')) < 3 THEN
  ALTER TABLE crashes.fact_crash_person
    ADD COLUMN IF NOT EXISTS source_dataset STRING,
    ADD COLUMN IF NOT EXISTS age_range      STRING,
    ADD COLUMN IF NOT EXISTS neighborhood   STRING;
END IF;

-- Staging gained unittype on 2026-11-28. A load's WRITE_TRUNCATE replaces
-- staging's schema with Load_to_GBQ's, but setup runs before the load
-- (--reprocess implies --setup), and the view below reads s.unittype, so
-- staging must already have the column when the view is created.
IF NOT EXISTS (SELECT 1 FROM crashes.INFORMATION_SCHEMA.COLUMNS
               WHERE table_name = 'stg_crash_person' AND column_name = 'unittype') THEN
  ALTER TABLE crashes.stg_crash_person ADD COLUMN IF NOT EXISTS unittype STRING;
END IF;

-- Label the history. Section 5 sets source_dataset on every row it inserts,
-- so a row without one predates the column and came from rvmt-pkmq. Its
-- age_range comes from the exact age only that feed published, cut at
-- 7iz8-ecuw's boundaries (checked 2026-10-15 on 34,798 single-person crashes
-- in both feeds: every exact age fell inside its published range). Section 3
-- refuses to load while any row is unlabelled.
IF EXISTS (SELECT 1 FROM crashes.fact_crash_person WHERE source_dataset IS NULL) THEN
  UPDATE crashes.fact_crash_person
  SET source_dataset = 'rvmt-pkmq',
      age_range = CASE
        WHEN age IS NULL THEN 'Unknown'
        WHEN age < 16    THEN '00-15'
        WHEN age < 20    THEN '16-19'
        WHEN age < 25    THEN '20-24'
        WHEN age < 35    THEN '25-34'
        WHEN age < 45    THEN '35-44'
        WHEN age < 55    THEN '45-54'
        WHEN age < 65    THEN '55-64'
        WHEN age < 75    THEN '65-74'
        ELSE '75+'
      END
  WHERE source_dataset IS NULL;
END IF;

-- Cleaning view: the single place normalization happens. Sections 4 and 5
-- both read it, so a dimension's natural key is computed identically when the
-- dimension is built and when the fact looks it up. Duplicating these CASE
-- ladders is how facts silently stop matching and fall through to Unknown.
-- After changing anything here (or a derived column in Section 4), run
-- Run_Pipeline.py --full --reprocess: the crash hash covers raw values only,
-- so an ordinary load would leave unchanged crashes and existing dimension
-- members on the old logic. That rewrites the 7iz8-ecuw crashes only; the
-- rvmt-pkmq history was built by the earlier version of this view, and its
-- feed is gone, so it keeps the logic it was loaded with.
--
-- The view reads 7iz8-ecuw staging and returns it under the column names the
-- star schema has always used, with NULL for what this feed doesn't publish.
-- It returns only crashes this load owns: a staged crash already in the
-- history (same report number) is left out here, so neither the dimensions
-- nor the fact ever see it. Section 5 reads staging directly for the one
-- thing it takes from those crashes, their neighborhood. The filter is a
-- join, not NOT EXISTS: Sections 4 and 5 put their own subqueries and window
-- functions on top of this view, and BigQuery refuses a correlated subquery
-- it can't de-correlate in some of those compositions.
--
-- It also returns only the latest version of a report. CPD's new reporting
-- system (from ~2026-11-09) numbered reports '265013198-1', and a revised
-- report arrived as '-2' next to the '-1' rather than replacing it. Measured
-- 2026-11-28: 43 of 3,815 report numbers had two versions, every pair with
-- the same report date and all but one with the same event time; 32 were
-- exact copies, and the rest revised injuries or severity, added people, or
-- corrected the address or manner. A superseded version drops out here, so
-- Section 5 removes it from the fact as it would any crash the feed dropped.
-- A delta only sees the versions inside its window; the weekly full load
-- settles a revision whose event date moved across the window start.
--
-- The 2026-12-08 publish dropped the suffix from every report number
-- ('265013198-1' became '265013198'), so this filter has nothing to remove
-- unless suffixes come back. The rename changed the crash key of every
-- new-system crash, and Section 5's deletion cap stopped the 12-09 load:
-- OPERATIONS.md, "The report-number rename", has the check and the fix.
CREATE OR REPLACE VIEW crashes.vw_stg_crash_person_clean AS
WITH owned AS (
  SELECT
    s.*,
    NULLIF(REGEXP_REPLACE(UPPER(TRIM(s.address)), r'\s+', ' '), '') AS address_norm
  FROM crashes.stg_crash_person s
  LEFT JOIN (
    SELECT DISTINCT localreportno FROM crashes.fact_crash_person
    WHERE source_dataset = 'rvmt-pkmq'
  ) h ON h.localreportno = s.reportnumber
  WHERE h.localreportno IS NULL
  -- Report numbers without a '-N' version (every one before the new system,
  -- and every one since the 2026-12-08 publish) are kept as they are.
  QUALIFY REGEXP_EXTRACT(s.reportnumber, r'^(\d+)-\d+$') IS NULL
       OR SAFE_CAST(REGEXP_EXTRACT(s.reportnumber, r'-(\d+)$') AS INT64)
          = MAX(SAFE_CAST(REGEXP_EXTRACT(s.reportnumber, r'-(\d+)$') AS INT64))
              OVER (PARTITION BY REGEXP_EXTRACT(s.reportnumber, r'^(\d+)-\d+$'))
),
typed AS (
  SELECT
    -- Section 5's change-detection input: every raw staged column except the
    -- ones the publisher regenerates. Built from the staging columns before
    -- any cast or cleanup, so it changes only when the published content
    -- does. Changing its fields or their order makes every 7iz8-ecuw crash
    -- look changed once (unittype joined on 2026-11-28, and the --full
    -- --reprocess that installed it rewrote every crash anyway). The
    -- history's stored hashes came from rvmt-pkmq's columns and are never
    -- compared again.
    --
    -- Excluded, and why:
    --   :id, :version, :created_at, :updated_at  Socrata system fields, new
    --     on every publish.
    --   latitude, longitude  The city fuzzes each ROW's coordinates
    --     independently for privacy and re-randomized them on every rvmt-pkmq
    --     publish, so they cannot witness a content change. Evidence, measured
    --     on rvmt-pkmq 2026-10-01: a crash's own person rows sit a median 113 m
    --     apart (p99 236 m, max 280 m) within a single publish, and 163,056 of
    --     163,107 multi-row crashes disagree. Across the 09-19 and 10-01
    --     publishes, 3,317 of 3,317 crashes in the delta window differ when
    --     coordinates are hashed and 3 of 3,317 when they are not -- hashing
    --     them rewrites the whole window on every republish and empties
    --     etl_load_log.crashes_changed of meaning. 7iz8-ecuw's coordinates are
    --     fuzzed too (a median 79 m from rvmt-pkmq's for the same crash), so
    --     the same rule holds until a republish shows otherwise. They are still
    --     loaded and stored on the fact; they just don't decide whether a
    --     crash is rewritten, and a crash rewritten for another reason picks
    --     up the current ones. Block-level location lives in address and the
    --     neighborhood, and those ARE hashed.
    TO_JSON_STRING(STRUCT(
      reportnumber, unitno, eventdate, reportdate, address, snaneighborhood, crashlocation,
      lightconditionsprimary, roadconditionsprimary, roadcontour, roadsurface, weather,
      mannerofcrash, crashseverity, typeofperson, unittype, gender, agerange, injuries
    )) AS row_json,
    socrata_id,
    socrata_version,
    SAFE_CAST(socrata_updated_at AS TIMESTAMP)  AS socrata_updated_at,
    '7iz8-ecuw'                                 AS source_dataset,
    -- No instanceid in this feed: the report number is the crash key
    reportnumber                                AS instanceid,
    reportnumber                                AS localreportno,
    SAFE_CAST(eventdate  AS DATETIME)           AS crash_datetime,
    SAFE_CAST(reportdate AS DATETIME)           AS reported_datetime,

    -- Raw coded columns: stable natural keys and the audit trail. The one
    -- this feed doesn't publish is NULL under the name the dimension uses.
    lightconditionsprimary, roadconditionsprimary, roadcontour, roadsurface, weather,
    mannerofcrash, crashseverity, CAST(NULL AS STRING) AS crashseverityid, crashlocation,
    typeofperson, unittype, gender, injuries,

    -- Labels with the leading code stripped ('3 - DUSK' -> 'DUSK'). Regex on
    -- the prefix rather than SPLIT(x, ' - '), because some labels contain
    -- their own ' - ' ('3 - DARK - LIGHTED ROADWAY').
    REPLACE(UPPER(TRIM(REGEXP_REPLACE(lightconditionsprimary, r'^\s*\d+\s*-\s*', ''))),
            'LIGHTIED', 'LIGHTED') AS light_lbl,
    UPPER(TRIM(REGEXP_REPLACE(roadconditionsprimary,  r'^\s*\d+\s*-\s*', ''))) AS roadcond_lbl,
    UPPER(TRIM(REGEXP_REPLACE(roadcontour,            r'^\s*\d+\s*-\s*', ''))) AS contour_lbl,
    UPPER(TRIM(REGEXP_REPLACE(roadsurface,            r'^\s*\d+\s*-\s*', ''))) AS surface_lbl,
    UPPER(TRIM(REGEXP_REPLACE(weather,                r'^\s*\d+\s*-\s*', ''))) AS weather_lbl,
    -- Punctuation collapses to one space: CPD's new reporting system (from
    -- ~2026-11-09) writes 'Rear End', 'Sideswipe Same', 'Head On' where the
    -- old one wrote '2 - Rear-end', '7 - Sideswipe, Same Direction'.
    UPPER(TRIM(REGEXP_REPLACE(REGEXP_REPLACE(mannerofcrash, r'^\s*\d+\s*-\s*', ''),
                              r'[\s,-]+', ' ')))                         AS manner_lbl,
    UPPER(TRIM(REGEXP_REPLACE(crashseverity,          r'^\s*\d+\s*-\s*', ''))) AS severity_lbl,
    UPPER(TRIM(REGEXP_REPLACE(crashlocation,          r'^\s*\d+\s*-\s*', ''))) AS crashloc_lbl,
    -- Three styles: '06 - Sport Utility Vehicle' and '03 - Mid Size' (the two
    -- Ohio eras), and the new reporting system's 'PASSENGER_CAR', whose
    -- underscores read as spaces.
    UPPER(TRIM(REPLACE(REGEXP_REPLACE(unittype, r'^\s*\d+\s*-\s*', ''), '_', ' '))) AS unit_lbl,
    UPPER(TRIM(REGEXP_REPLACE(injuries,               r'^\s*\d+\s*-\s*', ''))) AS injury_lbl,
    UPPER(TRIM(REGEXP_REPLACE(typeofperson,           r'^\s*[A-Z]\s*-\s*', ''))) AS person_lbl,
    UPPER(TRIM(REGEXP_REPLACE(gender,                 r'^\s*[A-Z]\s*-\s*', ''))) AS gender_lbl,

    -- Block level, the form the history has: '1610 Joseph St' -> '16XX JOSEPH ST'.
    -- 7iz8-ecuw publishes the exact house number; rvmt-pkmq published the
    -- block, and dim_location groups by it. Only the first token is masked:
    -- all digits loses its last two ('6' -> 'X'), anything else its last
    -- digit ('I75' -> 'I7X', '0.2' -> '0.X'). Measured 2026-10-15 on the
    -- 220,957 crashes in both feeds: reproduces rvmt-pkmq's address for
    -- 99.94%; the other 126 are mostly crashes whose address really differs.
    CASE
      WHEN address_norm IS NULL OR address_norm = 'NOT APPLICABLE OR UNKNOWN' THEN NULL
      WHEN REGEXP_CONTAINS(address_norm, r'^\d\d+( |$)')
        THEN REGEXP_REPLACE(address_norm, r'^(\d*)\d\d( |$)', r'\1XX\2')
      WHEN REGEXP_CONTAINS(address_norm, r'^\d( |$)')
        THEN REGEXP_REPLACE(address_norm, r'^\d', 'X')
      ELSE REGEXP_REPLACE(address_norm, r'^(\S*)\d([^\s\d]*)( |$)', r'\1X\2\3')
    END                                                              AS address,
    -- Outside Hamilton County = geocoding failure, not a real location
    -- Hamilton County bounds, applied to the PAIR. Half a coordinate is not
    -- a location: it can't be mapped, measured or joined, and it reads as
    -- present to anything that checks one axis. On rvmt-pkmq 176 rows of
    -- 433K kept one axis after the bounds check (140 longitude-only, 36
    -- latitude-only); both axes go together so a row has a usable point or none.
    CASE WHEN SAFE_CAST(latitude  AS FLOAT64) BETWEEN  38.9 AND  39.4
          AND SAFE_CAST(longitude AS FLOAT64) BETWEEN -84.9 AND -84.2
         THEN SAFE_CAST(latitude  AS FLOAT64) END                    AS latitude,
    CASE WHEN SAFE_CAST(latitude  AS FLOAT64) BETWEEN  38.9 AND  39.4
          AND SAFE_CAST(longitude AS FLOAT64) BETWEEN -84.9 AND -84.2
         THEN SAFE_CAST(longitude AS FLOAT64) END                    AS longitude,
    -- rvmt-pkmq's location columns that 7iz8-ecuw doesn't publish. Its SNA
    -- neighborhoods use different boundaries from rvmt-pkmq's (Queensgate
    -- merged into Lower Price Hill, Paddock Hills split from North
    -- Avondale), so they go in `neighborhood`, not sna_neighborhood: each
    -- dim_location column keeps one meaning.
    CAST(NULL AS STRING)                                             AS zip,
    CAST(NULL AS STRING)                                             AS community_council_neighborhood,
    CAST(NULL AS STRING)                                             AS cpd_neighborhood,
    CAST(NULL AS STRING)                                             AS sna_neighborhood,
    CAST(NULL AS STRING)                                             AS road_class_code,
    CAST(NULL AS STRING)                                             AS road_class_desc,
    NULLIF(TRIM(snaneighborhood), '')                                AS neighborhood,
    -- Exact age is rvmt-pkmq only; this feed publishes agerange (canonical below)
    CAST(NULL AS INT64)                                              AS age,
    agerange
  FROM owned
),
canonical AS (
  SELECT
    *,
    -- 'NOT LIGHTED' must be tested before 'LIGHTED'. REPLACE fixes the source
    -- misspelling 'LIGHTIED'; the mangled dash in 'DARK <?> ROADWAY' doesn't
    -- matter because matching is by substring.
    CASE
      WHEN light_lbl IS NULL OR light_lbl = ''                         THEN 'Unknown'
      WHEN light_lbl LIKE 'DAYLIGHT%'                                  THEN 'Daylight'
      -- CPD's new reporting system has one twilight label, 'Dawn Dusk'. The
      -- clock splits it: dawn is morning twilight, dusk evening. Checked
      -- against the officer-coded history: 92.5% of Dawn person rows are
      -- before noon and 97.9% of Dusk after. Because the raw label alone no
      -- longer decides the value, conditions_nk carries the result.
      WHEN light_lbl LIKE 'DAWN%DUSK%' THEN
        CASE
          WHEN crash_datetime IS NULL                                  THEN 'Unknown'
          WHEN EXTRACT(HOUR FROM crash_datetime) < 12                  THEN 'Dawn'
          ELSE 'Dusk'
        END
      WHEN light_lbl LIKE 'DAWN%'                                      THEN 'Dawn'
      WHEN light_lbl LIKE 'DUSK%'                                      THEN 'Dusk'
      WHEN light_lbl LIKE 'DARK%NOT LIGHTED%'                           THEN 'Dark - Not Lighted'
      WHEN light_lbl LIKE 'DARK%UNKNOWN%'                              THEN 'Dark - Unknown Lighting'
      WHEN light_lbl LIKE 'DARK%LIGHTED%'                              THEN 'Dark - Lighted'
      WHEN light_lbl LIKE 'DARK%'                                      THEN 'Dark - Unknown Lighting'
      WHEN light_lbl LIKE 'UNKNOWN%'                                   THEN 'Unknown'
      ELSE 'Other'
    END AS light_conditions,

    CASE
      WHEN roadcond_lbl IS NULL OR roadcond_lbl = ''  THEN 'Unknown'
      WHEN roadcond_lbl LIKE 'DRY%'                   THEN 'Dry'
      WHEN roadcond_lbl LIKE 'WET%'                   THEN 'Wet'
      WHEN roadcond_lbl LIKE 'SNOW%'                  THEN 'Snow'
      WHEN roadcond_lbl LIKE 'ICE%'                   THEN 'Ice'
      WHEN roadcond_lbl LIKE 'SLUSH%'                 THEN 'Slush'
      WHEN roadcond_lbl LIKE 'WATER%'                 THEN 'Standing/Moving Water'
      WHEN roadcond_lbl LIKE 'SAND%'                  THEN 'Sand/Mud/Dirt/Oil/Gravel'
      WHEN roadcond_lbl LIKE 'UNKNOWN%'               THEN 'Unknown'
      ELSE 'Other'
    END AS road_conditions,

    CASE contour_lbl
      WHEN 'STRAIGHT LEVEL' THEN 'Straight Level'
      WHEN 'STRAIGHT GRADE' THEN 'Straight Grade'
      WHEN 'CURVE LEVEL'    THEN 'Curve Level'
      WHEN 'CURVE GRADE'    THEN 'Curve Grade'
      ELSE 'Unknown'
    END AS road_contour,

    CASE
      WHEN surface_lbl IS NULL OR surface_lbl = ''    THEN 'Unknown'
      WHEN surface_lbl LIKE 'BLACKTOP%'               THEN 'Blacktop/Asphalt'
      WHEN surface_lbl LIKE 'CONCRETE%'               THEN 'Concrete'
      WHEN surface_lbl LIKE 'BRICK%'                  THEN 'Brick/Block'
      WHEN surface_lbl LIKE 'SLAG%'                   THEN 'Slag/Gravel/Stone'
      WHEN surface_lbl LIKE 'DIRT%'                   THEN 'Dirt'
      WHEN surface_lbl LIKE 'UNKNOWN%'                THEN 'Unknown'
      ELSE 'Other'
    END AS road_surface,

    CASE
      WHEN weather_lbl IS NULL OR weather_lbl = ''    THEN 'Unknown'
      WHEN weather_lbl LIKE 'CLEAR%'                  THEN 'Clear'
      WHEN weather_lbl LIKE 'CLOUDY%'                 THEN 'Cloudy'
      WHEN weather_lbl LIKE 'RAIN%'                   THEN 'Rain'
      WHEN weather_lbl LIKE 'SNOW%'                   THEN 'Snow'
      WHEN weather_lbl LIKE 'FREEZING%'               THEN 'Freezing Rain/Drizzle'
      WHEN weather_lbl LIKE 'SLEET%'                  THEN 'Sleet/Hail'   -- 'SLEET, HAIL' and 'SLEET,HAIL'
      WHEN weather_lbl LIKE 'FOG%'                    THEN 'Fog/Smog/Smoke'
      WHEN weather_lbl LIKE 'SEVERE CROSSWINDS%'      THEN 'Severe Crosswinds'
      WHEN weather_lbl LIKE 'BLOWING%'                THEN 'Blowing Sand/Soil/Dirt/Snow'
      ELSE 'Other/Unknown'
    END AS weather_norm,

    CASE
      WHEN manner_lbl IS NULL OR manner_lbl = ''      THEN 'Unknown'
      WHEN manner_lbl LIKE 'ANGLE%'                   THEN 'Angle'
      WHEN manner_lbl LIKE 'REAR END%'                THEN 'Rear-End'
      WHEN manner_lbl LIKE 'REAR TO REAR%'            THEN 'Rear-to-Rear'
      WHEN manner_lbl LIKE 'HEAD ON%'                 THEN 'Head-On'
      WHEN manner_lbl LIKE 'BACKING%'                 THEN 'Backing'
      WHEN manner_lbl LIKE 'SIDESWIPE SAME%'          THEN 'Sideswipe - Same Direction'
      WHEN manner_lbl LIKE 'SIDESWIPE OPPOSITE%'      THEN 'Sideswipe - Opposite Direction'
      WHEN manner_lbl LIKE 'NOT COLLISION%'           THEN 'Not Collision Between Two Motor Vehicles'
      ELSE 'Unknown'
    END AS manner_of_crash,

    CASE
      WHEN crashloc_lbl IS NULL OR crashloc_lbl = ''  THEN NULL
      ELSE INITCAP(crashloc_lbl)
    END AS crash_location,

    -- Pre-2019 'INJURY' is one bucket the 2019+ coding splits three ways, so
    -- it's labelled as unspecified rather than passed off as 'minor'.
    -- 7iz8-ecuw calls that bucket 'Nonfatal Injury' (20,027 history crashes
    -- coded '2 - INJURY' carry it there) and drops the numeric codes.
    CASE
      WHEN severity_lbl IS NULL OR severity_lbl = ''   THEN 'Unknown'
      WHEN severity_lbl LIKE 'FATAL%'                  THEN 'Fatal'
      WHEN severity_lbl LIKE 'SERIOUS INJURY%'         THEN 'Serious Injury Suspected'
      WHEN severity_lbl LIKE 'MINOR INJURY%'           THEN 'Minor Injury Suspected'
      WHEN severity_lbl LIKE 'INJURY POSSIBLE%'        THEN 'Possible Injury'
      WHEN severity_lbl = 'INJURY'
        OR severity_lbl = 'NONFATAL INJURY'            THEN 'Injury (Severity Unspecified)'
      WHEN severity_lbl LIKE 'PROPERTY DAMAGE ONLY%'   THEN 'Property Damage Only'
      ELSE 'Unknown'
    END AS crash_severity,

    -- KABCO ladder; both eras collapse onto it
    CASE
      WHEN injury_lbl IS NULL OR injury_lbl = ''       THEN 'Unknown'
      WHEN injury_lbl LIKE 'FATAL%'                    THEN 'K - Fatal'
      WHEN injury_lbl LIKE 'INCAPACITATING%'
        OR injury_lbl LIKE 'SUSPECTED SERIOUS%'        THEN 'A - Suspected Serious'
      WHEN injury_lbl LIKE 'NON-INCAPACITATING%'
        OR injury_lbl LIKE 'SUSPECTED MINOR%'          THEN 'B - Suspected Minor'
      WHEN injury_lbl LIKE 'POSSIBLE%'                 THEN 'C - Possible'
      WHEN injury_lbl LIKE 'NO %'                      THEN 'O - No Apparent Injury'  -- 'NO APPARENTY INJURY' (sic), 'NO INJURY / NONE REPORTED'
      ELSE 'Unknown'
    END AS injury_severity,

    CASE
      WHEN person_lbl LIKE 'DRIVER%'                   THEN 'Driver'
      WHEN person_lbl LIKE 'OCCUPANT%'                 THEN 'Occupant'
      WHEN person_lbl LIKE 'PEDESTRIAN%'               THEN 'Pedestrian'
      ELSE 'Unknown'
    END AS type_of_person,

    -- The ladder rvmt-pkmq's members were built with, plus the new reporting
    -- system's spellings ('SUV', 'PASSENGER VAN', 'OTHER NON MOTORIST'). Order
    -- matters: vans before cars, mopeds before bicycles. A train, motorhome,
    -- ATV, golf cart, limo, snowmobile, farm equipment or animal is Other,
    -- as in the history; Section 6 lists any other label that lands there.
    CASE
      WHEN unit_lbl IS NULL OR unit_lbl = ''           THEN 'Unknown'
      WHEN unit_lbl LIKE '%SPORT UTILITY%'
        OR unit_lbl = 'SUV'                            THEN 'SUV'
      WHEN unit_lbl LIKE 'PICK%'                       THEN 'Pickup'
      WHEN unit_lbl LIKE '%MINIVAN%'
        OR unit_lbl LIKE 'VAN%'
        OR unit_lbl LIKE 'CARGO VAN%'
        OR unit_lbl LIKE 'PASSENGER VAN%'              THEN 'Van'
      WHEN unit_lbl LIKE 'BUS%'                        THEN 'Bus'
      WHEN unit_lbl LIKE '%SEMI%'
        OR unit_lbl LIKE 'TRACTOR%'                    -- TRACTOR/DOUBLES, TRACTOR/TRIPLES
        OR unit_lbl LIKE '%TRUCK%'
        OR unit_lbl LIKE '%HEAVY%'                     THEN 'Truck/Heavy'
      WHEN unit_lbl LIKE 'MOTORCYCLE%'
        OR unit_lbl LIKE 'MOPED%'
        OR unit_lbl LIKE 'MOTORIZED BICYCLE%'
        OR unit_lbl LIKE 'AUTOCYCLE%'                  THEN 'Motorcycle/Moped'
      WHEN unit_lbl LIKE 'BICYCLE%'                    THEN 'Bicycle'
      WHEN unit_lbl LIKE 'PEDESTRIAN%'                 THEN 'Pedestrian/Skater'
      WHEN unit_lbl LIKE '%NON%MOTORIST%'
        OR unit_lbl LIKE 'WHEELCHAIR%'                 THEN 'Other Non-Motorist'
      WHEN unit_lbl LIKE 'PASSENGER CAR%'
        OR unit_lbl LIKE '%COMPACT%'
        OR unit_lbl LIKE 'MID SIZE%'
        OR unit_lbl LIKE 'FULL SIZE%'
        OR unit_lbl LIKE '%PASSENGER VEHICLE%'         THEN 'Passenger Car'
      WHEN unit_lbl LIKE 'UNKNOWN%'                    THEN 'Unknown'
      ELSE 'Other'
    END AS unit_category,

    -- 'M - MALE' and bare 'MALE' both occur
    CASE
      WHEN gender_lbl LIKE 'M%'                        THEN 'Male'
      WHEN gender_lbl LIKE 'F%'                        THEN 'Female'
      ELSE 'Unknown'
    END AS gender_norm,

    -- The published range, under the labels the fact's age_range uses (the
    -- history's exact ages are cut at the same boundaries, Section 1). A
    -- label outside this list lands in Unknown, and Section 6 lists it.
    CASE
      WHEN UPPER(TRIM(agerange)) = '15 OR UNDER' THEN '00-15'
      WHEN TRIM(agerange) IN ('16-19', '20-24', '25-34', '35-44', '45-54',
                              '55-64', '65-74', '75+') THEN TRIM(agerange)
      ELSE 'Unknown'
    END AS age_range,

    -- rvmt-pkmq read the era off crashseverityid, which 7iz8-ecuw doesn't
    -- publish. Ohio's switch was a clean cutover by crash date: of ~2,500-
    -- 3,200 person rows a month either side, at most 107 a month in late 2018
    -- carried 2019 codes and 2 in January 2019 carried old ones.
    CASE
      WHEN crash_datetime IS NULL                  THEN 'Unknown'
      WHEN crash_datetime < DATETIME '2019-01-01'  THEN 'Pre-2019'
      ELSE '2019+'
    END AS coding_era
  FROM typed
)
SELECT
  c.*,

  CASE injury_severity
    WHEN 'K - Fatal'              THEN 5
    WHEN 'A - Suspected Serious'  THEN 4
    WHEN 'B - Suspected Minor'    THEN 3
    WHEN 'C - Possible'           THEN 2
    WHEN 'O - No Apparent Injury' THEN 1
    ELSE 0
  END AS injury_severity_rank,

  IF(injury_severity = 'Unknown', 'U', SUBSTR(injury_severity, 1, 1)) AS injury_severity_code,

  CASE crash_severity
    WHEN 'Fatal'                         THEN 5
    WHEN 'Serious Injury Suspected'      THEN 4
    WHEN 'Minor Injury Suspected'        THEN 3
    WHEN 'Injury (Severity Unspecified)' THEN 3
    WHEN 'Possible Injury'               THEN 2
    WHEN 'Property Damage Only'          THEN 1
    ELSE 0
  END AS crash_severity_rank,

  -- dim_person_profile's age_band. For this feed it is the published range
  -- (see the dimension's DDL comment); the rvmt-pkmq members keep their
  -- exact-age bands, which sort into the same slots.
  c.age_range AS age_band,
  CASE c.age_range
    WHEN '00-15' THEN 1 WHEN '16-19' THEN 2 WHEN '20-24' THEN 3
    WHEN '25-34' THEN 4 WHEN '35-44' THEN 5 WHEN '45-54' THEN 6
    WHEN '55-64' THEN 7 WHEN '65-74' THEN 8 WHEN '75+'   THEN 9
    ELSE 99
  END AS age_band_sort,

  -- Natural keys. Conditions, crash type and person profile are built from
  -- RAW values (plus the derived age_band and coding_era), so correcting a
  -- canonicalization rule keeps each member's surrogate key and --reprocess
  -- updates its attributes in place. Location hashes the CLEANED address, zip,
  -- neighborhood and road-class values, so changing that cleanup (or the age
  -- bands) creates new members instead and leaves the old ones orphaned.
  -- IFNULL(x, '~') because NULL propagates through FORMAT/CONCAT. The '|' and
  -- '~' separators are unambiguous only because Section 3 rejects raw values
  -- containing either character.
  -- 7iz8-ecuw's values are title case where rvmt-pkmq's were upper case
  -- ('D - Driver', 'D - DRIVER'), so its crashes get members of their own;
  -- the canonical attributes line up across both.
  -- 'Dawn Dusk' is the one raw light value whose canonical value depends on
  -- the crash time, so its key carries the result ('Dawn Dusk~Dusk'). '~'
  -- can't occur in a raw value, so this collides with nothing, and every
  -- other key is unchanged.
  FORMAT('%s|%s|%s|%s|%s',
    IF(c.light_lbl LIKE 'DAWN%DUSK%',
       FORMAT('%s~%s', lightconditionsprimary, c.light_conditions),
       IFNULL(lightconditionsprimary, '~')),
    IFNULL(roadconditionsprimary, '~'),
    IFNULL(roadcontour, '~'), IFNULL(roadsurface, '~'), IFNULL(weather, '~')
  ) AS conditions_nk,

  -- The middle part was rvmt-pkmq's crashseverityid, which said the era.
  -- This feed has no code, so the era itself takes its place: without it,
  -- one 'Property Damage Only' key would cover crashes of both eras and
  -- Section 4 would build two members with that key.
  FORMAT('%s|%s|%s',
    IFNULL(mannerofcrash, '~'), coding_era, IFNULL(crashseverity, '~')
  ) AS crash_type_nk,

  FORMAT('%s|%s|%s|%s|%s',
    IFNULL(typeofperson, '~'), IFNULL(unittype, '~'), IFNULL(gender, '~'),
    c.age_range, IFNULL(injuries, '~')
  ) AS person_profile_nk,

  -- Hashed: the readable tuple runs ~150 chars on the widest dimension.
  TO_HEX(MD5(FORMAT('%s|%s|%s|%s|%s|%s|%s|%s',
    IFNULL(address, '~'),
    IFNULL(zip, '~'),
    IFNULL(community_council_neighborhood, '~'), IFNULL(cpd_neighborhood, '~'),
    IFNULL(sna_neighborhood, '~'),
    IFNULL(road_class_code, '~'), IFNULL(road_class_desc, '~'),
    IFNULL(crashlocation, '~')
  ))) AS location_nk
FROM canonical c;


-- ============================================================
-- SECTION 2: PRE-POPULATED DIMENSIONS (setup; guarded so
-- reruns are no-ops — a bare INSERT run twice would duplicate
-- every row and fan out every fact join).
-- dim_date and dim_time are generated, never merged.
-- Unknown members get -1 / 19000101.
-- ============================================================

-- Earliest real reported date is 2012-01-02. Two source rows carry a
-- crashdate of 1900-02-06 (entry damage); they fall through to 19000101.
INSERT INTO crashes.dim_date
SELECT
  CAST(FORMAT_DATE('%Y%m%d', d) AS INT64)   AS date_key,
  d                                         AS full_date,
  EXTRACT(DAYOFWEEK FROM d)                 AS day_of_week,
  FORMAT_DATE('%A', d)                      AS day_of_week_name,
  UPPER(FORMAT_DATE('%a', d))               AS day_of_week_abbr,
  EXTRACT(DAYOFWEEK FROM d) IN (1, 7)       AS is_weekend,
  EXTRACT(DAY FROM d)                       AS day_of_month,
  EXTRACT(ISOWEEK FROM d)                   AS week_of_year,
  EXTRACT(MONTH FROM d)                     AS month_number,
  FORMAT_DATE('%B', d)                      AS month_name,
  FORMAT_DATE('%Y-%m', d)                   AS year_month,
  EXTRACT(QUARTER FROM d)                   AS quarter,
  EXTRACT(YEAR FROM d)                      AS year
FROM UNNEST(GENERATE_DATE_ARRAY('2010-01-01', '2035-12-31')) AS d
WHERE NOT EXISTS (SELECT 1 FROM crashes.dim_date);

-- Rush-hour bands follow the observed hour histogram: the real peaks are
-- 07:00-08:59 and 15:00-17:59 (not the textbook 16-18).
INSERT INTO crashes.dim_time
SELECT
  h * 100 + m                                           AS time_key,
  TIME(h, m, 0)                                         AS time_of_day,
  h                                                     AS hour_24,
  IF(MOD(h, 12) = 0, 12, MOD(h, 12))                    AS hour_12,
  IF(h < 12, 'AM', 'PM')                                AS am_pm,
  m                                                     AS minute_of_hour,
  FORMAT('%02d:00-%02d:59', h, h)                       AS hour_label,
  CASE
    WHEN h < 5  THEN 'Overnight'
    WHEN h < 7  THEN 'Early Morning'
    WHEN h < 9  THEN 'Morning Rush'
    WHEN h < 12 THEN 'Midday'
    WHEN h < 15 THEN 'Afternoon'
    WHEN h < 18 THEN 'Evening Rush'
    WHEN h < 22 THEN 'Evening'
    ELSE 'Night'
  END                                                   AS time_of_day_band,
  h IN (7, 8, 15, 16, 17)                               AS is_rush_hour,
  h < 5 OR h >= 22                                      AS is_overnight
FROM UNNEST(GENERATE_ARRAY(0, 23)) AS h,
     UNNEST(GENERATE_ARRAY(0, 59)) AS m
WHERE NOT EXISTS (SELECT 1 FROM crashes.dim_time);

-- Unknown members (one per dimension)
INSERT INTO crashes.dim_date
SELECT 19000101, DATE '1900-01-01', 2, 'Unknown', 'UNK', FALSE, 1, 1, 1, 'Unknown', 'Unknown', 1, 1900
FROM UNNEST([1]) AS one
WHERE NOT EXISTS (SELECT 1 FROM crashes.dim_date WHERE date_key = 19000101);

INSERT INTO crashes.dim_time
SELECT -1, TIME '00:00:00', -1, -1, 'NA', -1, 'Unknown', 'Unknown', FALSE, FALSE
FROM UNNEST([1]) AS one
WHERE NOT EXISTS (SELECT 1 FROM crashes.dim_time WHERE time_key = -1);

INSERT INTO crashes.dim_location
SELECT -1, '~UNKNOWN~', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
FROM UNNEST([1]) AS one
WHERE NOT EXISTS (SELECT 1 FROM crashes.dim_location WHERE location_key = -1);

INSERT INTO crashes.dim_conditions
SELECT -1, '~UNKNOWN~', NULL, 'Unknown', NULL, NULL, 'Unknown', NULL,
       NULL, 'Unknown', NULL, NULL, NULL, 'Unknown', NULL, 'Unknown', NULL
FROM UNNEST([1]) AS one
WHERE NOT EXISTS (SELECT 1 FROM crashes.dim_conditions WHERE conditions_key = -1);

INSERT INTO crashes.dim_crash_type
SELECT -1, '~UNKNOWN~', NULL, 'Unknown', NULL, NULL, NULL, 'Unknown', 0, NULL, NULL, 'Unknown'
FROM UNNEST([1]) AS one
WHERE NOT EXISTS (SELECT 1 FROM crashes.dim_crash_type WHERE crash_type_key = -1);

INSERT INTO crashes.dim_person_profile
SELECT -1, '~UNKNOWN~', NULL, 'Unknown', NULL, NULL, NULL, 'Unknown',
       NULL, 'Unknown', 'Unknown', 99, NULL, 'Unknown', 'U', 0
FROM UNNEST([1]) AS one
WHERE NOT EXISTS (SELECT 1 FROM crashes.dim_person_profile WHERE person_profile_key = -1);


-- ============================================================
-- SECTION 3: STAGING VALIDATION (every load; parameters @window_start,
-- @expected_rows, @publish_stamp)
-- Python pulls the feed and replaces crashes.stg_crash_person with it
-- (WRITE_TRUNCATE; if loading via SQL for practice, TRUNCATE it first).
-- Get_Data.fetch() has already matched the extract against the source's own
-- row count and publish stamp. This section checks what actually landed,
-- BEFORE Section 4 changes anything. Every check fails the load.
--
-- WATERMARK: :updated_at does not work as a per-row watermark on this feed.
-- Measured on the live API: COUNT(DISTINCT :updated_at) = 1 and
-- COUNT(DISTINCT :created_at) = 1 across all 433,160 rvmt-pkmq rows, while
-- COUNT(DISTINCT :version) = 433,160; 7iz8-ecuw likewise carries one
-- :updated_at and one :created_at across its 449,817 rows (2026-10-15).
-- Socrata restamps every row on each
-- publish, so `:updated_at > last_run` returns everything or nothing.
-- It's still stored on the fact (it identifies the publish a row came from).
-- :version is unique per row but random ('rv-ei6x_bj7f_buq7'), so it can't
-- be ordered into a watermark either. Neither :id nor :version survives a
-- republish: both are regenerated for every row.
--
-- DELTA LOADS therefore window on crash date. Run_Pipeline.py --delta reads
--   DATE_SUB(MAX(crash_date), INTERVAL 90 DAY)   (DELTA_LOOKBACK_DAYS in .env)
-- from the fact and pulls only crashes on or after it. 90 days covers
-- late-filed reports: measured lag p99 = 3.7 days, 0.08% of rows over 90.
-- Section 5 then skips crashes whose content hash hasn't changed, so a delta
-- rewrites only new and amended crashes. Amendments to crashes older than
-- the window are picked up by the next --full load.
-- ============================================================

DECLARE staged_crashes, staged_people, window_crashes, window_people INT64;

ASSERT (SELECT COUNT(*) FROM crashes.stg_crash_person) > 0
  AS 'Staging is empty.';

ASSERT NOT EXISTS (
  SELECT 1 FROM crashes.stg_crash_person
  WHERE socrata_id IS NULL OR reportnumber IS NULL OR socrata_updated_at IS NULL
) AS 'Staging has rows without :id, reportnumber or :updated_at.';

-- What this load owns is decided by source_dataset (see TWO SOURCES), so
-- every fact row must carry one. Rows without it predate the column and
-- --setup labels them.
ASSERT NOT EXISTS (SELECT 1 FROM crashes.fact_crash_person WHERE source_dataset IS NULL)
  AS 'fact_crash_person has rows without source_dataset. Run Run_Pipeline.py --setup before loading.';

-- One publish. A republish mid-fetch regenerates every :id, and pages
-- ordered by :id then skip or repeat rows. On this feed every row of a
-- publish carries the same :updated_at; if Socrata ever stamps rows one by
-- one, this fails every load and should be dropped in favor of fetch()'s
-- before-and-after check.
ASSERT (SELECT COUNT(DISTINCT socrata_updated_at) FROM crashes.stg_crash_person) = 1
  AS 'Staging spans more than one Socrata publish (the feed republished mid-fetch). Rerun the load.';

-- Staging must be exactly the extract this run's fetch() verified: its row
-- count and publish stamp. Anything else means staging was replaced.
ASSERT (SELECT COUNT(*) FROM crashes.stg_crash_person) = @expected_rows
  AS 'Staging does not hold the row count fetch() verified for this run.';
ASSERT (SELECT LOGICAL_AND(SAFE_CAST(socrata_updated_at AS TIMESTAMP) = @publish_stamp)
        FROM crashes.stg_crash_person)
  AS 'Staging is not the publish fetch() verified for this run.';

-- The same :id twice is acceptable only as an exact repeat
ASSERT NOT EXISTS (
  SELECT socrata_id
  FROM (SELECT DISTINCT * FROM crashes.stg_crash_person)
  GROUP BY socrata_id
  HAVING COUNT(*) > 1
) AS 'Staging holds one :id with two different contents.';

-- The readable natural keys in the cleaning view join values with '|' and
-- write NULL as '~', so a value containing either could give two different
-- members one key. None does today; stop rather than merge them. Every key
-- component is one of these raw columns, derived from them without adding
-- characters, or taken from a fixed list (age_range, coding_era), so
-- checking the raw columns covers every serialized part.
ASSERT NOT EXISTS (
  SELECT 1 FROM crashes.stg_crash_person
  WHERE REGEXP_CONTAINS(CONCAT(
    IFNULL(lightconditionsprimary, ''), IFNULL(roadconditionsprimary, ''),
    IFNULL(roadcontour, ''), IFNULL(roadsurface, ''), IFNULL(weather, ''),
    IFNULL(mannerofcrash, ''), IFNULL(crashseverity, ''),
    IFNULL(typeofperson, ''), IFNULL(unittype, ''), IFNULL(gender, ''), IFNULL(injuries, ''),
    IFNULL(address, ''), IFNULL(crashlocation, '')), r'[|~]')
) AS 'A natural-key value contains | or ~, which would make dimension keys ambiguous. Switch the keys to TO_JSON_STRING before loading.';

-- Completeness against what the fact already holds for the same window,
-- counted before anything changes, so a partial extract can't delete or
-- shrink the rest. People are counted as well as crashes: losing one person
-- from every crash would leave the crash count intact. Both sides count
-- only what this load owns: the cleaning view leaves out staged crashes
-- already in the history, and the fact side is the 7iz8-ecuw rows. Staged
-- people are counted before Section 5 drops repeated drivers, so they can
-- only run higher than the fact's.
SET (staged_crashes, staged_people) = (
  SELECT AS STRUCT COUNT(DISTINCT instanceid), COUNT(DISTINCT socrata_id)
  FROM crashes.vw_stg_crash_person_clean
);
SET (window_crashes, window_people) = (
  SELECT AS STRUCT COUNT(DISTINCT instanceid), COUNT(*)
  FROM crashes.fact_crash_person
  WHERE source_dataset = '7iz8-ecuw'
    AND (@window_start IS NULL OR crash_date >= @window_start)
);
IF staged_crashes < 0.9 * window_crashes OR staged_people < 0.9 * window_people THEN
  RAISE USING MESSAGE = FORMAT(
    'Staging holds %d crashes and %d people, but the fact has %d and %d in the load window. Refusing to load: a partial extract would delete the difference.',
    staged_crashes, staged_people, window_crashes, window_people);
END IF;


-- ============================================================
-- SECTION 4: DIMENSION MERGES (every load; parameter @reprocess)
-- The state-anchored pattern. Three parts to notice in each:
--   1. The USING subquery finds ONLY genuinely new natural keys
--      (NOT EXISTS against the dimension).
--   2. ROW_NUMBER() numbers just those new members 1..N.
--   3. Adding the current max key offsets them past existing keys.
--      GREATEST(..., 0) keeps the first real key at 1 rather than 0,
--      since MAX() over a dimension holding only the -1 member is -1.
-- Reruns are safe: NOT EXISTS finds nothing new and the merge is a no-op.
-- Insert-only is correct for new DATA: every attribute is derived from the
-- natural key, so a changed attribute is a new member, not an update. New
-- LOGIC is the exception: after the cleaning view or a derived column below
-- changes, --reprocess (@reprocess = TRUE) drops the NOT EXISTS filter and
-- rewrites the derived attributes of every staged member in place, keeping
-- its surrogate key. New members then take keys past the max with gaps,
-- because existing members are numbered too; the gaps are harmless.
-- The assertions at the end run before Section 5 uses these dimensions.
-- ============================================================

MERGE crashes.dim_location AS t
USING (
  SELECT
    (SELECT GREATEST(IFNULL(MAX(location_key), 0), 0) FROM crashes.dim_location)
      + ROW_NUMBER() OVER (ORDER BY location_nk)  AS location_key,
    s.*
  FROM (
    SELECT DISTINCT
      v.location_nk,
      v.address,
      v.zip,
      v.community_council_neighborhood, v.cpd_neighborhood, v.sna_neighborhood,
      v.road_class_code, v.road_class_desc,
      v.crashlocation AS crash_location_raw,
      v.crash_location,
      CASE
        WHEN v.crashloc_lbl IS NULL OR v.crashloc_lbl LIKE 'UNKNOWN%' THEN NULL
        WHEN v.crashloc_lbl LIKE 'NOT AN INTERSECTION%'               THEN FALSE
        ELSE REGEXP_CONTAINS(v.crashloc_lbl, r'INTERSECTION|FIVE-POINT|TRAFFIC CIRCLE')
      END AS is_intersection
    FROM crashes.vw_stg_crash_person_clean v
    WHERE @reprocess OR NOT EXISTS (
      SELECT 1 FROM crashes.dim_location d WHERE d.location_nk = v.location_nk
    )
  ) AS s
) AS src
ON t.location_nk = src.location_nk
WHEN MATCHED AND @reprocess THEN
  UPDATE SET address = src.address, zip = src.zip,
             community_council_neighborhood = src.community_council_neighborhood,
             cpd_neighborhood = src.cpd_neighborhood, sna_neighborhood = src.sna_neighborhood,
             road_class_code = src.road_class_code, road_class_desc = src.road_class_desc,
             crash_location_raw = src.crash_location_raw, crash_location = src.crash_location,
             is_intersection = src.is_intersection
WHEN NOT MATCHED THEN
  INSERT (location_key, location_nk, address, zip,
          community_council_neighborhood, cpd_neighborhood, sna_neighborhood,
          road_class_code, road_class_desc, crash_location_raw, crash_location, is_intersection)
  VALUES (src.location_key, src.location_nk, src.address, src.zip,
          src.community_council_neighborhood, src.cpd_neighborhood, src.sna_neighborhood,
          src.road_class_code, src.road_class_desc,
          src.crash_location_raw, src.crash_location, src.is_intersection);

MERGE crashes.dim_conditions AS t
USING (
  SELECT
    (SELECT GREATEST(IFNULL(MAX(conditions_key), 0), 0) FROM crashes.dim_conditions)
      + ROW_NUMBER() OVER (ORDER BY conditions_nk)  AS conditions_key,
    s.*
  FROM (
    SELECT DISTINCT
      v.conditions_nk,
      v.lightconditionsprimary  AS light_conditions_raw,
      v.light_conditions,
      STARTS_WITH(v.light_conditions, 'Dark')  AS is_dark,
      v.roadconditionsprimary   AS road_conditions_raw,
      v.road_conditions,
      v.road_conditions IN ('Wet', 'Snow', 'Ice', 'Slush', 'Standing/Moving Water') AS is_slick,
      v.roadcontour             AS road_contour_raw,
      v.road_contour,
      STARTS_WITH(v.road_contour, 'Curve')     AS is_curve,
      ENDS_WITH(v.road_contour, 'Grade')       AS is_grade,
      v.roadsurface             AS road_surface_raw,
      v.road_surface,
      v.weather                 AS weather_raw,
      v.weather_norm            AS weather,
      v.weather_norm NOT IN ('Clear', 'Cloudy', 'Other/Unknown', 'Unknown') AS is_adverse_weather
    FROM crashes.vw_stg_crash_person_clean v
    WHERE @reprocess OR NOT EXISTS (
      SELECT 1 FROM crashes.dim_conditions d WHERE d.conditions_nk = v.conditions_nk
    )
  ) AS s
) AS src
ON t.conditions_nk = src.conditions_nk
WHEN MATCHED AND @reprocess THEN
  UPDATE SET light_conditions_raw = src.light_conditions_raw,
             light_conditions = src.light_conditions, is_dark = src.is_dark,
             road_conditions_raw = src.road_conditions_raw,
             road_conditions = src.road_conditions, is_slick = src.is_slick,
             road_contour_raw = src.road_contour_raw, road_contour = src.road_contour,
             is_curve = src.is_curve, is_grade = src.is_grade,
             road_surface_raw = src.road_surface_raw, road_surface = src.road_surface,
             weather_raw = src.weather_raw, weather = src.weather,
             is_adverse_weather = src.is_adverse_weather
WHEN NOT MATCHED THEN
  INSERT (conditions_key, conditions_nk,
          light_conditions_raw, light_conditions, is_dark,
          road_conditions_raw, road_conditions, is_slick,
          road_contour_raw, road_contour, is_curve, is_grade,
          road_surface_raw, road_surface,
          weather_raw, weather, is_adverse_weather)
  VALUES (src.conditions_key, src.conditions_nk,
          src.light_conditions_raw, src.light_conditions, src.is_dark,
          src.road_conditions_raw, src.road_conditions, src.is_slick,
          src.road_contour_raw, src.road_contour, src.is_curve, src.is_grade,
          src.road_surface_raw, src.road_surface,
          src.weather_raw, src.weather, src.is_adverse_weather);

MERGE crashes.dim_crash_type AS t
USING (
  SELECT
    (SELECT GREATEST(IFNULL(MAX(crash_type_key), 0), 0) FROM crashes.dim_crash_type)
      + ROW_NUMBER() OVER (ORDER BY crash_type_nk)  AS crash_type_key,
    s.*
  FROM (
    SELECT DISTINCT
      v.crash_type_nk,
      v.mannerofcrash    AS manner_of_crash_raw,
      v.manner_of_crash,
      IF(v.manner_of_crash = 'Unknown', NULL,
         v.manner_of_crash != 'Not Collision Between Two Motor Vehicles')  AS is_collision,
      v.crashseverity    AS crash_severity_raw,
      v.crashseverityid  AS crash_severity_id_raw,
      v.crash_severity,
      v.crash_severity_rank,
      IF(v.crash_severity_rank = 0, NULL, v.crash_severity_rank >= 2)      AS is_injury_crash,
      IF(v.crash_severity_rank = 0, NULL, v.crash_severity_rank  = 5)      AS is_fatal_crash,
      v.coding_era
    FROM crashes.vw_stg_crash_person_clean v
    WHERE @reprocess OR NOT EXISTS (
      SELECT 1 FROM crashes.dim_crash_type d WHERE d.crash_type_nk = v.crash_type_nk
    )
  ) AS s
) AS src
ON t.crash_type_nk = src.crash_type_nk
WHEN MATCHED AND @reprocess THEN
  UPDATE SET manner_of_crash_raw = src.manner_of_crash_raw,
             manner_of_crash = src.manner_of_crash, is_collision = src.is_collision,
             crash_severity_raw = src.crash_severity_raw,
             crash_severity_id_raw = src.crash_severity_id_raw,
             crash_severity = src.crash_severity, crash_severity_rank = src.crash_severity_rank,
             is_injury_crash = src.is_injury_crash, is_fatal_crash = src.is_fatal_crash,
             coding_era = src.coding_era
WHEN NOT MATCHED THEN
  INSERT (crash_type_key, crash_type_nk, manner_of_crash_raw, manner_of_crash, is_collision,
          crash_severity_raw, crash_severity_id_raw, crash_severity, crash_severity_rank,
          is_injury_crash, is_fatal_crash, coding_era)
  VALUES (src.crash_type_key, src.crash_type_nk, src.manner_of_crash_raw, src.manner_of_crash,
          src.is_collision, src.crash_severity_raw, src.crash_severity_id_raw,
          src.crash_severity, src.crash_severity_rank,
          src.is_injury_crash, src.is_fatal_crash, src.coding_era);

MERGE crashes.dim_person_profile AS t
USING (
  SELECT
    (SELECT GREATEST(IFNULL(MAX(person_profile_key), 0), 0) FROM crashes.dim_person_profile)
      + ROW_NUMBER() OVER (ORDER BY person_profile_nk)  AS person_profile_key,
    s.*
  FROM (
    SELECT DISTINCT
      v.person_profile_nk,
      v.typeofperson  AS type_of_person_raw,
      v.type_of_person,
      IF(v.type_of_person = 'Unknown', NULL, v.type_of_person IN ('Driver', 'Occupant')) AS is_motorist,
      v.unittype      AS unit_type_raw,
      v.unit_lbl      AS unit_type,
      v.unit_category,
      v.gender        AS gender_raw,
      v.gender_norm   AS gender,
      v.age_band,
      v.age_band_sort,
      v.injuries      AS injury_severity_raw,
      v.injury_severity,
      v.injury_severity_code,
      v.injury_severity_rank
    FROM crashes.vw_stg_crash_person_clean v
    WHERE @reprocess OR NOT EXISTS (
      SELECT 1 FROM crashes.dim_person_profile d WHERE d.person_profile_nk = v.person_profile_nk
    )
  ) AS s
) AS src
ON t.person_profile_nk = src.person_profile_nk
WHEN MATCHED AND @reprocess THEN
  UPDATE SET type_of_person_raw = src.type_of_person_raw,
             type_of_person = src.type_of_person, is_motorist = src.is_motorist,
             unit_type_raw = src.unit_type_raw, unit_type = src.unit_type,
             unit_category = src.unit_category, gender_raw = src.gender_raw,
             gender = src.gender, age_band = src.age_band, age_band_sort = src.age_band_sort,
             injury_severity_raw = src.injury_severity_raw,
             injury_severity = src.injury_severity,
             injury_severity_code = src.injury_severity_code,
             injury_severity_rank = src.injury_severity_rank
WHEN NOT MATCHED THEN
  INSERT (person_profile_key, person_profile_nk, type_of_person_raw, type_of_person, is_motorist,
          unit_type_raw, unit_type, unit_category, gender_raw, gender, age_band, age_band_sort,
          injury_severity_raw, injury_severity, injury_severity_code, injury_severity_rank)
  VALUES (src.person_profile_key, src.person_profile_nk, src.type_of_person_raw,
          src.type_of_person, src.is_motorist,
          src.unit_type_raw, src.unit_type, src.unit_category, src.gender_raw, src.gender,
          src.age_band, src.age_band_sort,
          src.injury_severity_raw, src.injury_severity, src.injury_severity_code,
          src.injury_severity_rank);

-- Key integrity. BigQuery doesn't enforce the declared keys, and Section 5's
-- lookups need both kinds unique: a repeated natural key would fan a fact row
-- out to two members, a repeated surrogate key would make a fact row's
-- dimension ambiguous.
ASSERT NOT EXISTS (SELECT location_nk FROM crashes.dim_location GROUP BY location_nk HAVING COUNT(*) > 1)
   AND NOT EXISTS (SELECT location_key FROM crashes.dim_location GROUP BY location_key HAVING COUNT(*) > 1)
  AS 'dim_location has a duplicate natural or surrogate key.';
ASSERT NOT EXISTS (SELECT conditions_nk FROM crashes.dim_conditions GROUP BY conditions_nk HAVING COUNT(*) > 1)
   AND NOT EXISTS (SELECT conditions_key FROM crashes.dim_conditions GROUP BY conditions_key HAVING COUNT(*) > 1)
  AS 'dim_conditions has a duplicate natural or surrogate key.';
ASSERT NOT EXISTS (SELECT crash_type_nk FROM crashes.dim_crash_type GROUP BY crash_type_nk HAVING COUNT(*) > 1)
   AND NOT EXISTS (SELECT crash_type_key FROM crashes.dim_crash_type GROUP BY crash_type_key HAVING COUNT(*) > 1)
  AS 'dim_crash_type has a duplicate natural or surrogate key.';
ASSERT NOT EXISTS (SELECT person_profile_nk FROM crashes.dim_person_profile GROUP BY person_profile_nk HAVING COUNT(*) > 1)
   AND NOT EXISTS (SELECT person_profile_key FROM crashes.dim_person_profile GROUP BY person_profile_key HAVING COUNT(*) > 1)
  AS 'dim_person_profile has a duplicate natural or surrogate key.';


-- ============================================================
-- SECTION 5: FACT LOAD (every load) — crash-level replace on instanceid, with
-- delete reconciliation and the load-log row, in one transaction.
-- Parameters: @window_start, @reprocess, @allow_deletions, @load_id,
-- @load_mode, @started_at, @rows_staged (all from
-- Run_Pipeline.section5_params).
--
-- Everything below works on the crashes this load OWNS: source_dataset =
-- '7iz8-ecuw' in the fact, and the cleaning view's rows in staging (which
-- leave out crashes already in the history). The rvmt-pkmq history is never
-- compared, rewritten or deleted: every DELETE names the source, and a
-- check inside the transaction counts the history rows before and after.
-- The one write to history rows is filling `neighborhood`, once, from the
-- staged crash with the same report number; see history_neighborhood below.
--
-- Why not MERGE on :id: Socrata regenerates every :id and :version when it
-- republishes the dataset. On 2026-09-19 all 6,791 rows of a delta window
-- came back under new ids with unchanged content, and a MERGE on :id
-- inserted every one of them as a duplicate. instanceid survives republishes,
-- but nothing identifies a PERSON within a crash across publishes, so the unit
-- of change is the whole crash: when anything about a crash changes, all of
-- its rows are deleted and reinserted.
--
-- Change detection: crash_hash is an MD5 over the crash's raw staged rows
-- (row_json in the cleaning view), sorted so row order doesn't matter, leaving
-- out what the publisher regenerates: the Socrata system columns, and the
-- per-row fuzzed latitude/longitude (see the view for the measurements). A crash is
-- rewritten only when it's new, its hash differs, or its fact rows disagree
-- with staging (row count, or rows missing a hash). A rerun, or a republish
-- with no content changes, rewrites nothing. The hash covers RAW values only,
-- so a cleaning-view change doesn't make any crash look changed:
-- --reprocess (@reprocess = TRUE) rewrites every staged crash instead.
--
-- One read of staging: everything below comes from stg_clean, a snapshot of
-- the cleaning view taken once, so the stored hash and the inserted rows
-- always describe the same data. (The ETL lease already stops another run
-- from replacing staging mid-load; this makes the section safe on its own.)
--
-- Delete reconciliation (formerly Section 8): staging holds every current
-- crash in the loaded window, so a fact crash in that window missing from
-- staging was deleted upstream.
--   @window_start = NULL   full load: the window is the whole fact
--   @window_start = date   delta load: crashes whose fact rows all have
--                          crash_date >= @window_start
-- Crashes with a NULL crash_date sit outside every delta window and are only
-- reconciled on a full load.
--
-- Delta boundary: a delta sees only rows dated inside its window. A crash
-- whose existing fact rows lie partly or wholly before the window (a date
-- amended across the boundary, or person rows with different dates) can't be
-- judged from that: replacing it would drop the rows the delta can't see.
-- A delta leaves those crashes alone and counts them as crashes_deferred; the
-- next --full handles them. Known gaps, both repaired by the next --full:
-- a crash whose date is amended to before the window looks deleted and is
-- removed, and a crash whose upstream rows move partly before the window is
-- rewritten without them.
--
-- Checks inside the transaction, any of which rolls everything back:
--   * no inserted row fell through to an Unknown location, conditions, crash
--     type or person profile member (Section 4 just created every member);
--   * every staged crash the load could judge ends with exactly its staged
--     row count and hash, so a dimension fan-out, which adds rows, fails;
--   * every crash in the fact carries exactly one non-NULL hash;
--   * the history has exactly as many rows as before.
-- Staging's own checks ran in Section 3, before anything changed.
--
-- Natural keys are exchanged for surrogate keys here. LEFT JOIN + IFNULL
-- routes lookup failures to the Unknown members instead of silently dropping
-- rows (which an INNER JOIN would do); the first check above turns that into
-- a failure for the four non-date dimensions. The load-log row is inserted in
-- the same transaction, so a committed fact change always has its log row
-- (status 'fact_committed'; Section 9 marks it succeeded). The final SELECT
-- returns the counts Run_Pipeline.py prints.
-- ============================================================

DECLARE rows_inserted, rows_deleted, crashes_removed, history_rows_named INT64 DEFAULT 0;
DECLARE history_rows, crashes_in_history INT64;

-- Downtown anchor for distance_to_cbd_m: Fountain Square (the Tyler Davidson
-- Fountain at Fifth and Vine), Cincinnati's central public square and the
-- conventional centre of the Central Business District.
--
-- Checked against this dataset on 2026-10-01 by two robust estimates that
-- don't depend on each other, both of which land inside the published
-- coordinate fuzz (~106 m):
--   median of the 5XX VINE ST block (Fountain Square's own block, n=256)
--     = (39.101474, -84.513139),               70 m from the anchor
--   median of the 'C. B. D. / RIVERFRONT' neighborhood (n=30,766)
--     = (39.101556, -84.511170),              120 m from the anchor
--
-- ST_GEOGPOINT takes longitude first. ML_Crash_Panel.sql declares the same
-- point for its cell-level feature; change both together.
DECLARE cbd_lon FLOAT64 DEFAULT -84.5125;
DECLARE cbd_lat FLOAT64 DEFAULT  39.1011;

-- One row per staged person, read from staging once. Section 3 guarantees
-- a repeated :id is an exact repeat, so keeping any one copy is safe.
--
-- Then the one dedupe of people: a DRIVER row repeated exactly -- same
-- crash, same unit, every published value the same; only :id and the
-- fuzzed coordinates differ -- is kept once. A unit has one driver, and
-- 7iz8-ecuw repeats 2.6-4.5% of its rows in every year, against 0.4% in
-- rvmt-pkmq. Measured 2026-10-15 over each whole feed: dropping repeated
-- drivers brings drivers per crash from 1.801 to 1.759 (rvmt-pkmq: 1.739),
-- and 12,789 units published with two or more drivers fall to 4,341.
-- Occupants and pedestrians are kept as published: with no exact age, two
-- real passengers of one unit can look identical (unit type is the unit's,
-- so it doesn't tell them apart), and dropping their repeats would leave 7%
-- fewer occupants than rvmt-pkmq had.
CREATE TEMP TABLE stg_clean AS
WITH one_per_id AS (
  SELECT *
  FROM crashes.vw_stg_crash_person_clean
  QUALIFY ROW_NUMBER() OVER (PARTITION BY socrata_id ORDER BY socrata_version DESC) = 1
)
SELECT *
FROM one_per_id
QUALIFY type_of_person != 'Driver'
     OR ROW_NUMBER() OVER (PARTITION BY row_json ORDER BY socrata_id) = 1;

-- Staged crashes that are already history: the view leaves them out, so
-- they are counted, and their neighborhood read, from staging itself. A
-- crash whose rows disagree takes the larger name, as the panel would.
CREATE TEMP TABLE history_neighborhood AS
SELECT s.reportnumber AS localreportno,
       MAX(NULLIF(TRIM(s.snaneighborhood), '')) AS neighborhood
FROM crashes.stg_crash_person s
JOIN (
  SELECT DISTINCT localreportno FROM crashes.fact_crash_person
  WHERE source_dataset = 'rvmt-pkmq'
) h ON h.localreportno = s.reportnumber
GROUP BY s.reportnumber;
SET crashes_in_history = (SELECT COUNT(*) FROM history_neighborhood);
SET history_rows = (SELECT COUNT(*) FROM crashes.fact_crash_person
                    WHERE source_dataset = 'rvmt-pkmq');

-- One row per staged crash: content hash and person-row count
CREATE TEMP TABLE stg_crash AS
SELECT
  instanceid,
  TO_HEX(MD5(STRING_AGG(row_json, '\n' ORDER BY row_json))) AS crash_hash,
  COUNT(*)                                                  AS person_rows
FROM stg_clean
GROUP BY instanceid;

-- One row per fact crash this load owns, as it stands before this load. A
-- crash whose rows don't agree on a single non-NULL hash gets a NULL hash,
-- so it compares as changed. before_window marks what a delta can't judge
-- (see above). History crashes are not here, so nothing below can find
-- them changed or missing.
CREATE TEMP TABLE fact_crash AS
SELECT
  instanceid,
  IF(COUNT(DISTINCT crash_hash) = 1 AND COUNTIF(crash_hash IS NULL) = 0,
     ANY_VALUE(crash_hash), NULL)                                      AS crash_hash,
  COUNT(*)                                                             AS person_rows,
  @window_start IS NOT NULL
    AND COUNTIF(crash_date IS NULL OR crash_date < @window_start) > 0  AS before_window,
  @window_start IS NULL
    OR COUNTIF(crash_date >= @window_start) > 0                        AS in_window
FROM crashes.fact_crash_person
WHERE source_dataset = '7iz8-ecuw'
GROUP BY instanceid;

-- Staged crashes that differ from the fact (every one on --reprocess) ...
CREATE TEMP TABLE differing_crash AS
SELECT s.instanceid, s.crash_hash,
       f.instanceid IS NULL           AS is_new,
       IFNULL(f.before_window, FALSE) AS deferred
FROM stg_crash s
LEFT JOIN fact_crash f ON f.instanceid = s.instanceid
WHERE @reprocess
   OR f.instanceid IS NULL
   OR f.crash_hash IS DISTINCT FROM s.crash_hash
   OR f.person_rows != s.person_rows;

-- ... of which this load rewrites the ones it can judge
CREATE TEMP TABLE changed_crash AS
SELECT instanceid, crash_hash, is_new
FROM differing_crash
WHERE NOT deferred;

-- Crashes deleted upstream: in the window, wholly, and missing from staging
CREATE TEMP TABLE removed_crash AS
SELECT f.instanceid
FROM fact_crash f
WHERE f.in_window
  AND NOT f.before_window
  AND NOT EXISTS (SELECT 1 FROM stg_crash s WHERE s.instanceid = f.instanceid);

-- Deletion cap: a feed that suddenly lacks many crashes is more likely an
-- upstream accident than real deletions (a normal full load removes about
-- 20). Past max(100, 1% of the crashes this load could delete), the operator
-- decides. The denominator is that deletion-eligible population, not every
-- crash touching the window: a crash straddling the window start is deferred
-- and never deleted here, so counting it would raise the cap above what this
-- load can actually reach.
IF (SELECT COUNT(*) FROM removed_crash)
     > GREATEST(100, 0.01 * (SELECT COUNTIF(in_window AND NOT before_window) FROM fact_crash))
   AND NOT @allow_deletions THEN
  RAISE USING MESSAGE = FORMAT(
    'This load would delete %d crashes the feed no longer has, over the cap of max(100, 1%% of the crashes it could delete). Check the source, and rerun with --allow-deletions only if the deletions are real.',
    (SELECT COUNT(*) FROM removed_crash));
END IF;

BEGIN
  BEGIN TRANSACTION;

  -- Fence: write this load's lease row inside the transaction. If another
  -- run holds the lease, this matches nothing and the load rolls back; if
  -- an operator clears it while the transaction is open, the two writes to the
  -- row conflict and this commit fails.
  UPDATE crashes.etl_lease
  SET heartbeat_at = CURRENT_TIMESTAMP()
  WHERE lease_name = 'pipeline' AND holder = @load_id;
  ASSERT @@row_count = 1 AS 'This load no longer holds the ETL lease.';

  -- Replace: drop every row of a changed crash (a new crash has none) ...
  DELETE FROM crashes.fact_crash_person
  WHERE source_dataset = '7iz8-ecuw'
    AND instanceid IN (SELECT instanceid FROM changed_crash);
  SET rows_deleted = @@row_count;

  -- ... and insert its current rows
  INSERT INTO crashes.fact_crash_person
    (crash_date_key, reported_date_key, crash_time_key, location_key, conditions_key,
     crash_type_key, person_profile_key, instanceid, localreportno, source_dataset, socrata_id,
     crash_date, crash_datetime, reporting_lag_hours, latitude, longitude,
     distance_to_cbd_m,
     person_count, is_injured, is_fatal, age, age_range, neighborhood,
     socrata_version, socrata_updated_at, loaded_at, crash_hash)
  SELECT
    IFNULL(dd_c.date_key,  19000101)        AS crash_date_key,
    IFNULL(dd_r.date_key,  19000101)        AS reported_date_key,
    IFNULL(dt.time_key,          -1)        AS crash_time_key,
    IFNULL(dl.location_key,      -1)        AS location_key,
    IFNULL(dc.conditions_key,    -1)        AS conditions_key,
    IFNULL(dct.crash_type_key,   -1)        AS crash_type_key,
    IFNULL(dpp.person_profile_key, -1)      AS person_profile_key,
    v.instanceid,
    v.localreportno,
    v.source_dataset,
    v.socrata_id,
    DATE(v.crash_datetime)                  AS crash_date,
    v.crash_datetime,
    -- Signed on purpose: negative lags are bad data that Section 6 counts
    DATETIME_DIFF(v.reported_datetime, v.crash_datetime, MINUTE) / 60.0 AS reporting_lag_hours,
    v.latitude,
    v.longitude,
    -- Geodesic metres on the WGS84 spheroid. NULL in, NULL out: a crash with
    -- no usable coordinate gets no distance rather than a distance from (0,0).
    -- One decimal place; the coordinates are fuzzed to ~106 m, so anything
    -- finer would be invented precision.
    ROUND(ST_DISTANCE(ST_GEOGPOINT(v.longitude, v.latitude),
                      ST_GEOGPOINT(cbd_lon, cbd_lat)), 1) AS distance_to_cbd_m,
    1                                       AS person_count,
    IF(v.injury_severity_rank >= 2, 1, 0)   AS is_injured,
    IF(v.injury_severity_rank  = 5, 1, 0)   AS is_fatal,
    v.age,
    v.age_range,
    v.neighborhood,
    v.socrata_version,
    v.socrata_updated_at,
    CURRENT_TIMESTAMP()                     AS loaded_at,
    c.crash_hash
  FROM stg_clean v
  JOIN changed_crash c ON c.instanceid = v.instanceid
  LEFT JOIN crashes.dim_date           dd_c ON dd_c.full_date = DATE(v.crash_datetime)
  LEFT JOIN crashes.dim_date           dd_r ON dd_r.full_date = DATE(v.reported_datetime)
  LEFT JOIN crashes.dim_time           dt   ON dt.time_key = EXTRACT(HOUR FROM v.crash_datetime) * 100
                                                           + EXTRACT(MINUTE FROM v.crash_datetime)
  LEFT JOIN crashes.dim_location       dl   ON dl.location_nk        = v.location_nk
  LEFT JOIN crashes.dim_conditions     dc   ON dc.conditions_nk      = v.conditions_nk
  LEFT JOIN crashes.dim_crash_type     dct  ON dct.crash_type_nk     = v.crash_type_nk
  LEFT JOIN crashes.dim_person_profile dpp  ON dpp.person_profile_nk = v.person_profile_nk;
  SET rows_inserted = @@row_count;

  -- Reconcile upstream deletes
  DELETE FROM crashes.fact_crash_person
  WHERE source_dataset = '7iz8-ecuw'
    AND instanceid IN (SELECT instanceid FROM removed_crash);
  SET rows_deleted = rows_deleted + @@row_count;
  SET crashes_removed = (SELECT COUNT(*) FROM removed_crash);

  -- Name the history's neighborhoods in the new feed's scheme, once: only
  -- rows still NULL, so a later load never changes a name already set. A
  -- full load names all 220,957 history crashes the feed has; a delta, the
  -- ones in its window. This is what lets the ML panel use one neighborhood
  -- scheme across both sources.
  UPDATE crashes.fact_crash_person f
  SET neighborhood = n.neighborhood
  FROM history_neighborhood n
  WHERE f.source_dataset = 'rvmt-pkmq'
    AND f.localreportno = n.localreportno
    AND f.neighborhood IS NULL
    AND n.neighborhood IS NOT NULL;
  SET history_rows_named = @@row_count;

  ASSERT (SELECT COUNT(*) FROM crashes.fact_crash_person WHERE source_dataset = 'rvmt-pkmq')
         = history_rows
    AS 'The load changed the number of rvmt-pkmq history rows. History is frozen; this is a bug in Section 5.';

  ASSERT NOT EXISTS (
    SELECT 1 FROM crashes.fact_crash_person
    WHERE instanceid IN (SELECT instanceid FROM changed_crash)
      AND -1 IN (location_key, conditions_key, crash_type_key, person_profile_key)
  ) AS 'A new fact row fell through to an Unknown location, conditions, crash type or person profile member: a natural key is computed differently in Sections 4 and 5.';

  ASSERT NOT EXISTS (
    SELECT 1
    FROM stg_crash s
    LEFT JOIN (
      SELECT
        instanceid,
        IF(COUNT(DISTINCT crash_hash) = 1 AND COUNTIF(crash_hash IS NULL) = 0,
           ANY_VALUE(crash_hash), NULL) AS crash_hash,
        COUNT(*)                        AS person_rows
      FROM crashes.fact_crash_person
      WHERE source_dataset = '7iz8-ecuw'
      GROUP BY instanceid
    ) f ON f.instanceid = s.instanceid
    WHERE s.instanceid NOT IN (SELECT instanceid FROM differing_crash WHERE deferred)
      AND (f.crash_hash IS DISTINCT FROM s.crash_hash
           OR f.person_rows IS DISTINCT FROM s.person_rows)
  ) AS 'Post-load check failed: a staged crash does not have exactly its staged row count and hash.';

  ASSERT NOT EXISTS (
    SELECT instanceid
    FROM crashes.fact_crash_person
    GROUP BY instanceid
    HAVING COUNT(DISTINCT crash_hash) != 1 OR COUNTIF(crash_hash IS NULL) > 0
  ) AS 'A fact crash has no crash_hash or more than one.';

  ASSERT NOT EXISTS (SELECT 1 FROM crashes.etl_load_log WHERE load_id = @load_id)
    AS 'This load ID already has an audit record; use a new run ID';

  INSERT INTO crashes.etl_load_log
    (load_id, load_mode, window_start, started_at, finished_at, rows_staged,
     fact_inserted, fact_updated, fact_deleted, socrata_updated_at,
     crashes_new, crashes_changed, crashes_removed, crashes_deferred,
     status, fact_committed_at)
  SELECT
    @load_id, @load_mode, @window_start, @started_at, CURRENT_TIMESTAMP(), @rows_staged,
    rows_inserted, NULL, rows_deleted,
    (SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E3SZ', MAX(socrata_updated_at)) FROM stg_clean),
    (SELECT COUNTIF(is_new)     FROM changed_crash),
    (SELECT COUNTIF(NOT is_new) FROM changed_crash),
    crashes_removed,
    (SELECT COUNTIF(deferred)   FROM differing_crash),
    'fact_committed', CURRENT_TIMESTAMP();

  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = FORMAT('Fact load rolled back: %s', @@error.message);
END;

SELECT
  (SELECT COUNTIF(is_new)     FROM changed_crash)   AS crashes_new,
  (SELECT COUNTIF(NOT is_new) FROM changed_crash)   AS crashes_changed,
  crashes_removed,
  (SELECT COUNTIF(deferred)   FROM differing_crash) AS crashes_deferred,
  rows_inserted,
  rows_deleted,
  crashes_in_history,     -- staged crashes left alone because the history has them
  history_rows_named;     -- history rows whose neighborhood this load filled


-- ============================================================
-- SECTION 6: POST-LOAD SANITY CHECKS (run after each load)
-- Printed, not enforced: the invariants a load depends on are asserted in
-- Sections 3, 4 and 5 before anything commits. These describe the feed and
-- the whole fact, so watch them for jumps.
-- ============================================================

-- Rows that fell through to Unknown members. Expected from the rvmt-pkmq
-- history: crash dates 7 (5 NULL crashdate + 2 dated 1900-02-06), reported
-- dates 7 (NULL datecrashreported), times 5 (NULL crashdate). The four junk
-- and location dimensions must be 0 (Section 5 fails a load that adds one).
SELECT COUNTIF(crash_date_key     = 19000101) AS unknown_crash_dates,
       COUNTIF(reported_date_key  = 19000101) AS unknown_reported_dates,
       COUNTIF(crash_time_key     = -1)       AS unknown_times,
       COUNTIF(location_key       = -1)       AS unknown_locations,
       COUNTIF(conditions_key     = -1)       AS unknown_conditions,
       COUNTIF(crash_type_key     = -1)       AS unknown_crash_types,
       COUNTIF(person_profile_key = -1)       AS unknown_person_profiles
FROM crashes.fact_crash_person;

-- Grain, per source. persons_per_crash follows the year more than the feed:
-- rvmt-pkmq's 1.957 averages ~1.92 a year through 2021 and ~2.03 from 2023
-- on. 7iz8-ecuw's crashes are nearly all from late 2026, so expect 2.0-2.1
-- (2.052 on 2026-11-28; the same feed's 2024-2026 crashes from the old
-- system run 2.041 after the same dedupe, months ranging 1.94-2.11). Near
-- 1.0 means staging was deduped on the crash key upstream.
-- multi_date_crashes counts crashes whose person rows carry different
-- crash dates: deltas defer them to full loads (Section 5) and the
-- ML panel places them by their latest date. repeated_socrata_ids should be
-- 0, though :id alone proves little here, since each republish regenerates
-- it. For the history, crashes_without_neighborhood should be 332 (the
-- crashes 7iz8-ecuw doesn't have) once a full load has named the rest.
WITH crash AS (
  SELECT source_dataset, instanceid, COUNT(DISTINCT crash_date) > 1 AS multi_date
  FROM crashes.fact_crash_person
  GROUP BY source_dataset, instanceid
)
SELECT
  f.source_dataset,
  COUNT(*)                                         AS fact_rows,
  COUNT(DISTINCT f.instanceid)                     AS distinct_crashes,
  ROUND(SAFE_DIVIDE(COUNT(*), COUNT(DISTINCT f.instanceid)), 3) AS persons_per_crash,
  COUNT(DISTINCT IF(c.multi_date, f.instanceid, NULL))          AS multi_date_crashes,
  COUNT(*) - COUNT(DISTINCT f.socrata_id)          AS repeated_socrata_ids,
  COUNT(DISTINCT IF(f.neighborhood IS NULL, f.instanceid, NULL)) AS crashes_without_neighborhood,
  MAX(f.crash_date)                                AS newest_crash_date
FROM crashes.fact_crash_person f
JOIN crash c USING (source_dataset, instanceid)
GROUP BY f.source_dataset
ORDER BY f.source_dataset;

-- Source data quality. Expected to be nonzero — these measure the feed,
-- not a bug — but a sudden jump means the feed changed. Every 7iz8-ecuw age
-- is NULL by design (it publishes age_range).
SELECT source_dataset,
       COUNTIF(age IS NULL)                   AS null_or_invalid_age,
       COUNTIF(age_range = 'Unknown')         AS unknown_age_range,
       COUNTIF(crash_datetime IS NULL)        AS unparseable_crash_datetime,
       COUNTIF(reporting_lag_hours < 0)       AS reported_before_crash,
       COUNTIF(reporting_lag_hours > 24 * 30) AS reported_over_30_days_later
FROM crashes.fact_crash_person
GROUP BY source_dataset
ORDER BY source_dataset;

-- Canonicalization coverage: labels the cleaning view's CASE ladders don't
-- recognize. Healthy is no rows. A row means the feed introduced a label;
-- add it to the ladder and --reprocess. The last four list the raw label
-- itself, skipping labels that say Unknown or Other in their own words.
-- Before the manner and light checks, CPD's new reporting system put 54.9%
-- of its rows in manner Unknown for weeks unnoticed (fixed 2026-11-28).
SELECT 'injury_severity' AS attribute, p.injury_severity AS value, COUNT(*) AS n
FROM crashes.fact_crash_person f JOIN crashes.dim_person_profile p USING (person_profile_key)
WHERE p.injury_severity = 'Unknown' AND p.injury_severity_raw IS NOT NULL
GROUP BY p.injury_severity
UNION ALL
SELECT 'crash_severity', ct.crash_severity, COUNT(*)
FROM crashes.fact_crash_person f JOIN crashes.dim_crash_type ct USING (crash_type_key)
WHERE ct.crash_severity = 'Unknown' AND ct.crash_severity_raw IS NOT NULL
GROUP BY ct.crash_severity
UNION ALL
-- Manner's ladder falls through to Unknown.
SELECT 'manner_of_crash', ct.manner_of_crash_raw, COUNT(*)
FROM crashes.fact_crash_person f JOIN crashes.dim_crash_type ct USING (crash_type_key)
WHERE ct.manner_of_crash = 'Unknown'
  AND NOT REGEXP_CONTAINS(UPPER(ct.manner_of_crash_raw), r'UNKNOWN')
GROUP BY ct.manner_of_crash_raw
UNION ALL
-- Light's falls through to Other.
SELECT 'light_conditions', dc.light_conditions_raw, COUNT(*)
FROM crashes.fact_crash_person f JOIN crashes.dim_conditions dc USING (conditions_key)
WHERE dc.light_conditions = 'Other'
  AND NOT REGEXP_CONTAINS(UPPER(dc.light_conditions_raw), r'OTHER')
GROUP BY dc.light_conditions_raw
UNION ALL
-- Unit type's falls through to Other, where the vehicles the ladder files
-- as Other on purpose also land; those are skipped by name.
SELECT 'unit_category', p.unit_type_raw, COUNT(*)
FROM crashes.fact_crash_person f JOIN crashes.dim_person_profile p USING (person_profile_key)
WHERE p.unit_category = 'Other'
  AND NOT REGEXP_CONTAINS(p.unit_type, r'^(OTHER|TRAIN|MOTORHOME|ATV|ALL TERRAIN|GOLF CART|SNOWMOBILE|LIMO|FARM|ANIMAL)')
GROUP BY p.unit_type_raw
UNION ALL
-- The raw label isn't kept past staging, so unrecognized age ranges are
-- listed from the extract this load staged.
SELECT 'agerange', agerange, COUNT(*)
FROM crashes.stg_crash_person
WHERE UPPER(TRIM(agerange)) NOT IN ('15 OR UNDER', '16-19', '20-24', '25-34', '35-44',
                                    '45-54', '55-64', '65-74', '75+', 'UNKNOWN')
   OR agerange IS NULL
GROUP BY agerange;

-- Coding-era split. Both eras should be present, with comparable fatality
-- rates — a large gap means the two scales aren't being reconciled.
SELECT ct.coding_era,
       COUNT(*)                                                   AS person_rows,
       SUM(f.is_fatal)                                            AS fatalities,
       ROUND(100 * SAFE_DIVIDE(SUM(f.is_injured), COUNT(*)), 2)   AS pct_injured
FROM crashes.fact_crash_person f
JOIN crashes.dim_crash_type ct USING (crash_type_key)
GROUP BY ct.coding_era
ORDER BY person_rows DESC;


-- ============================================================
-- SECTION 7: ROLE-PLAYING VIEWS (run once, after Section 1)
-- One physical dim_date, two logical roles. Each view renames the columns
-- so a query joining both dates never has an ambiguous `year`.
-- ============================================================

CREATE OR REPLACE VIEW crashes.dim_crash_date AS
SELECT date_key         AS crash_date_key,
       full_date        AS crash_full_date,   -- not crash_date: that name is on the fact
       day_of_week_name AS crash_day_name,
       is_weekend       AS crash_is_weekend,
       month_name       AS crash_month_name,
       year_month       AS crash_year_month,
       quarter          AS crash_quarter,
       year             AS crash_year
FROM crashes.dim_date;

CREATE OR REPLACE VIEW crashes.dim_reported_date AS
SELECT date_key         AS reported_date_key,
       full_date        AS reported_full_date,
       day_of_week_name AS reported_day_name,
       is_weekend       AS reported_is_weekend,
       month_name       AS reported_month_name,
       year_month       AS reported_year_month,
       quarter          AS reported_quarter,
       year             AS reported_year
FROM crashes.dim_date;


-- ============================================================
-- SECTION 8: RETIRED — delete reconciliation belongs inside Section 5's
-- transaction, so a load can't leave replaced crashes without their
-- matching deletes (or the reverse). The number is kept, and left empty, so
-- the remaining section numbers don't shift.
-- ============================================================


-- ============================================================
-- SECTION 9: ETL LOAD LOG — SUCCESS (every load, last; parameter @load_id)
-- Section 5 inserted this load's row inside the fact transaction. It's
-- marked succeeded only here, after the ML panel is published, so
-- status = 'succeeded' means the fact AND the panel are current: that is
-- what a freshness alert should watch.
-- ============================================================

UPDATE crashes.etl_load_log
SET status = 'succeeded', finished_at = CURRENT_TIMESTAMP()
WHERE load_id = @load_id AND status = 'fact_committed';


-- ============================================================
-- SECTION 10: ETL LEASE (--setup, before anything else; safe to rerun)
-- One row naming the run allowed to write. Run_Pipeline.py takes it with a
-- conditional UPDATE before its first write and updates its heartbeat before
-- each write job, recording that job's id. Concurrent UPDATEs of one row conflict in
-- BigQuery, and the one retried re-reads the row, so only one run can hold
-- it. Ownership never expires: a paused process might still submit its reserved
-- job. Recovery requires stopping that owner process and checking its jobs first.
-- ============================================================

-- Creation and singleton seeding are one atomic statement. Separate concurrent
-- INSERT-if-not-exists statements can both insert and break the singleton.
CREATE TABLE IF NOT EXISTS crashes.etl_lease AS
SELECT 'pipeline' AS lease_name, CAST(NULL AS STRING) AS holder,
       CAST(NULL AS TIMESTAMP) AS acquired_at, CAST(NULL AS TIMESTAMP) AS heartbeat_at,
       CAST(NULL AS STRING) AS current_job_id;

ASSERT (SELECT COUNT(*) FROM crashes.etl_lease) = 1
   AND (SELECT COUNTIF(lease_name = 'pipeline') FROM crashes.etl_lease) = 1
  AS 'etl_lease must contain exactly one pipeline row; inspect before recovery';


-- ============================================================
-- SECTION 11: ETL LOAD LOG — FAILURE (only when a load fails; best effort)
-- Marks this load's row failed and keeps its fact_committed_at, so the log
-- still shows whether the fact had changed. Inserts a failed row instead if
-- the load died before Section 5 committed. Parameters: @load_id,
-- @load_mode, @window_start, @started_at, @error_message.
-- ============================================================

MERGE crashes.etl_load_log AS t
USING (SELECT @load_id AS load_id) AS s
ON t.load_id = s.load_id
-- Never downgrade a load Section 9 already marked succeeded: if that UPDATE
-- committed and only its response was lost, the load did finish. A matched row
-- failing this condition is skipped, not routed to NOT MATCHED, so no second
-- row appears; the process still exits non-zero.
WHEN MATCHED AND t.status IS DISTINCT FROM 'succeeded' THEN
  UPDATE SET status = 'failed', error_message = @error_message,
             finished_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
  INSERT (load_id, load_mode, window_start, started_at, finished_at, status, error_message)
  VALUES (@load_id, @load_mode, @window_start, @started_at, CURRENT_TIMESTAMP(),
          'failed', @error_message);
