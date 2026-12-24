# Cincinnati Traffic Crash Data Platform

By Brandon Ytuarte, founder of [BMY Analytics](https://bmyanalytics.com),
which builds data pipelines and warehouses for small businesses in Hamilton,
Ohio, and across the U.S. [Read the case study](https://bmyanalytics.com/work).

## Project summary

Cincinnati publishes every police traffic-crash report as open data  in a
shape that resists analysis. One row per person rather than per crash, every
value a raw string, two incompatible coding eras sitting side by side, and no
reliable way to ask what changed since last time.

**This project turns that feed into a warehouse you can query and a panel you
can model, and then runs itself.** A delta load Monday to Saturday, a full
rebuild on Sunday, unattended on Google Cloud.

Most of the engineering here is a response to three specific properties of
the source, each discovered the expensive way:

- **No usable change stamp.** Every row carries the same `:updated_at`, so
  there is no cheap "what is new" question to ask. The pipeline uses a date
  window and content hashing instead.
- **The primary key is regenerated on every republish.** A `MERGE` keyed on
  Socrata's `:id` looked correct and duplicated 6,791 rows. The fact is now
  keyed on `instanceid` and replaced one crash at a time.
- **Coordinates are re-randomized on every republish**, deliberately, for
  privacy. Including them in the change hash made every republish rewrite the
  entire dataset. They are excluded from it.

**What exists today:** 221,600 crashes and 433,815 person-rows in a Kimball
star schema, plus a complete neighborhood × day panel with
leakage-safe lag features and a forecast label. It runs as a container on
Cloud Run under a single-writer lease, writes an audit row for every run, and
has two independent alerts — both of which have been deliberately made to fire
and deliver. No long-lived credential exists anywhere in the system.

**What is not done:** the external features (weather, traffic volume,
population) are schema-ready but empty, and the crash-likelihood model itself
is not trained. See [Roadmap](#roadmap).

---

## What it is

An end-to-end data engineering project built on the Cincinnati Police
traffic-crash open-data feed: Socrata dataset `7iz8-ecuw` since 2026-10-15,
with the history before that loaded from `rvmt-pkmq` (see
[The source switch](#the-source-switch-2026-10-15)). It has three layers:

1. **Extract and load.** A Python pipeline pages the Socrata API and stages
   the raw feed in BigQuery.
2. **Star schema.** A Kimball dimensional model with one fact table at
   person-per-crash grain, six dimensions and two role-playing views.
3. **ML panel.** A complete neighborhood × day grid of crash counts with
   leakage-safe lag features, for training crash-likelihood count models.

The whole thing runs from one command (`Run_Pipeline.py`). Loads use a delta
watermark and replace the fact one crash at a time, so they are safe to rerun
and survive Socrata republishing the dataset. Every extract is checked
against the source's own row count before it's used, the fact load is one
transaction, only one run can write at a time, and every run is recorded in
an audit log with its outcome.

**It is deployed.** Since 2026-10-02 it runs on Google Cloud without anyone
present: Cloud Scheduler triggers a Cloud Run Job, GitHub Actions builds and
ships the image through Workload Identity Federation, and a daily BigQuery
watchdog plus a Cloud Monitoring policy e-mail a person when something is
wrong. [OPERATIONS.md](OPERATIONS.md) is how it behaves;
[DEPLOY.md](DEPLOY.md) is how it was built.

---

## Contents

- [Project summary](#project-summary)
- [The data](#the-data)
- [Current state](#current-state)
- [Architecture](#architecture)
- [Setup](#setup)
- [Running the pipeline](#running-the-pipeline)
- [Deployment](#deployment)
- [How it runs in the cloud](OPERATIONS.md)
- [Load strategy: delta vs full](#load-strategy-delta-vs-full)
- [Data model (star schema)](#data-model-star-schema)
- [ML panel](#ml-panel)
- [Data quality checks](#data-quality-checks)
- [Source data gotchas](#source-data-gotchas)
- [Design decisions](#design-decisions)
- [Files](#files)
- [Operational notes](#operational-notes)
- [Roadmap](#roadmap)
- [Links](#links)

---

## The data

### Where it comes from

Everything in the warehouse derives from **one** public source. There is no
private data, no scraped data and no manual entry anywhere in the pipeline.

|              |                                                                                                                                  |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------- |
| Dataset      | **Cincinnati Police Department Reported Traffic Crashes** (until 2026-10-15: **Traffic Crash Reports (CPD)**)              |
| Publisher    | Cincinnati Police Department, via the City of Cincinnati open data portal                                                        |
| Portal       | [data.cincinnati-oh.gov](https://data.cincinnati-oh.gov/)                                                                         |
| Identifier   | Socrata dataset `7iz8-ecuw` (until 2026-10-15: `rvmt-pkmq`, now private)                                                       |
| Access       | Socrata**v3** API, `POST` query body, 50,000-row pages ordered by `:id`                                                |
| Credential   | A free Socrata app token — rate limiting only. The data itself is public and needs no authentication                            |
| Full extract | `rvmt-pkmq`: ~435 MB, 433,160 person-rows, 221,289 crashes. `7iz8-ecuw`: 449,817 person-rows, 221,268 crashes (2026-10-15) |
| Crash dates  | 1900-02-06 to 2026-08-24. Only **2** rows predate 2010, and both are data-entry errors; the usable history starts in 2010 |
| Columns      | `rvmt-pkmq` 31, `7iz8-ecuw` 20, all delivered as strings                                                                         |

The feed is a police **report** extract, not a sensor or telematics feed.
Every row originates in an officer-completed crash report, which is why it
carries severity and injury coding, and why it arrives well over a month
after the event.

### The source switch (2026-10-15)

On 2026-10-15 the city made `rvmt-pkmq` private: every request returns
`403 authentication_required`, with or without an app token. Its replacement,
`7iz8-ecuw`, republishes the same history with fewer columns, and says the
police department has moved to a new reporting system: no crash after
2026-08-24 is published yet, and daily updates are expected to resume on
2026-10-31.

**The history stays; only new crashes come from the new feed.** Every fact
row carries `source_dataset`:

- `rvmt-pkmq` — the 221,289 crashes loaded before the switch. **Frozen.** No
  load rewrites, re-hashes or deletes them, and `--full --reprocess` can no
  longer rebuild them, so these tables are now the only copy of that feed
  (`crashes_archive_rvmt` holds a backup taken 2026-10-15). The integration
  suite fingerprints every history row and checks it after each load.
- `7iz8-ecuw` — every crash whose report number the history doesn't have.
  The new `reportnumber` is the old `localreportno`: 220,957 of the 221,289
  history crashes match one in the new feed. The rest don't match each other
  on time and block address either (332 and 311), so they are different
  crashes, not renumbered ones, and the 311 load as new.

How each column carries over, measured on the 220,957 crashes in both feeds:

| Star schema column | `rvmt-pkmq` | `7iz8-ecuw` | What new crashes get |
| --- | --- | --- | --- |
| `instanceid` | GUID crash key | — | `reportnumber` (GUIDs and report numbers can't collide). The new reporting system versioned its numbers (`265013198-1`, then `-2` for a revision published alongside) until the 2026-12-08 publish dropped the suffix; only the highest version of each is loaded |
| `localreportno` | `localreportno` | `reportnumber` | the same value; 99.85% of crashes match |
| `crash_datetime` | `crashdate` | `eventdate` | direct; 99.98% identical |
| reported date | `datecrashreported` | `reportdate` | direct; same day 99.9%, same minute 87% |
| `address` | block, `16XX JOSEPH ST` | **exact house number**, `1610 Joseph St` | masked back to the block; reproduces the old value for 99.94% |
| `latitude` / `longitude` | `latitude_x` / `longitude_x` | `latitude` / `longitude` | direct; both fuzzed, a median 79 m apart |
| conditions, manner of crash | five coded columns | same columns, title case | direct; Unknown/Other renumbered, which the cleaning view already ignores. The new reporting system drops the codes and punctuation (`Rear End`, `Sideswipe Same`), matched the same way, and has one `Dawn Dusk` light label, split by crash time: before noon is *Dawn* |
| `crash_severity` | `5 - PROPERTY DAMAGE ONLY` | `Property Damage Only` (no code) | direct, plus one rule: `Nonfatal Injury` → *Injury (Severity Unspecified)* |
| `coding_era` | from `crashseverityid` | — | from the crash date (the 2019 switch was a clean cutover) |
| type of person, gender, injuries | coded | same codes, title case | direct |
| unit type, `unit_category` | `unittype`, coded | `unittype`, added after the switch: title case for the history, `PASSENGER_CAR`, `SUV` from the new reporting system | the same category ladder, underscores read as spaces (loaded since 2026-11-28; until then every new crash was *Unknown*) |
| `age` | exact | `agerange` | NULL; `age_range` from the published range |
| `age_range` (new) | from exact age | `agerange` | the one age band both share: `00-15`, `16-19`, `20-24`, `25-34` … `75+` |
| `neighborhood` (new) | — | `snaneighborhood` | the city's current SNA names, filled for the history by report number |
| `zip`, `community_council_neighborhood`, `cpd_neighborhood`, `sna_neighborhood`, road class, `crashseverityid` | published | — | NULL |

Two differences in grain. The new feed repeats 2.6–4.5% of its rows exactly
in every year (0.4% in the old one), including 12,789 vehicles with two or
more identical drivers. A repeated **driver** row is loaded once — a vehicle
has one driver — which brings drivers per crash to 1.759 against the old
feed's 1.739. Repeated occupants and pedestrians are kept, since without an
exact age two real passengers of one vehicle can look identical, and
dropping them would leave 7% fewer occupants than the old feed had.
People per crash follows the year more than the feed: the history averages
1.957, but ran about 1.92 a year through 2021 and 2.03 from 2023, and the
new reporting system's 2.049 sits with the recent years.

Its values are title case where the old feed's were upper case, so new
crashes get dimension members of their own; the canonical columns line up
across both.

### What one row is

**A row is a person, not a crash.** Each person or unit involved — drivers,
passengers, pedestrians, cyclists — gets its own row, repeating the crash's
details. A two-car collision with three occupants is three rows sharing one
`instanceid`.

This is the single most common way to get an answer wrong from this feed.
Counting rows counts people; counting crashes needs
`COUNT(DISTINCT instanceid)`. The warehouse keeps the person grain in
`fact_crash_person` rather than flattening it, because collapsing to one row
per crash throws away every passenger and pedestrian.

`rvmt-pkmq`'s 31 columns fall into five groups (`7iz8-ecuw` keeps the subset
mapped in [The source switch](#the-source-switch-2026-10-15), and adds
`unitno`):

| Group                | Columns                                                                                                                                             |
| -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| Identity and time    | `instanceid`, `localreportno`, `crashdate`, `datecrashreported`, plus Socrata's own `:id`, `:version`, `:created_at`, `:updated_at` |
| Location             | `address`, `latitude`, `longitude`, `zip`, three competing neighborhood schemes, `roadclass`, `roadclassdesc`, `crashlocation`        |
| Conditions           | `lightconditionsprimary`, `roadconditionsprimary`, `roadcontour`, `roadsurface`, `weather`                                                |
| Crash classification | `mannerofcrash`, `crashseverity`, `crashseverityid`                                                                                           |
| Person               | `typeofperson`, `unittype`, `gender`, `age`, `injuries`                                                                                   |

**There are no direct identifiers.** No names, no license or VIN numbers and
no report narrative. `rvmt-pkmq` also masked addresses to the block;
`7iz8-ecuw` publishes the house number, and the pipeline masks it back to the
block before it reaches the warehouse. The person attributes present are
demographic and injury coding only.

### How it updates, and how far behind it runs

The feed is **republished as a whole file**. There is no incremental
endpoint, no changelog, and no per-row modification time: every row shares
one `:updated_at`, which is the publish stamp rather than a change stamp.
This is why the pipeline cannot simply ask for new rows, and why
[Load strategy](#load-strategy-delta-vs-full) exists.

Two different lags matter, and conflating them produces a wrong answer:

- **Reporting lag** — crash date to reported date, internal to one
  publication. Small: p99 of 3.7 days.
- **Publication lag** — crash date to the data appearing at all. **Measured
  at 39 days on 2026-10-02**, and it behaves as a cliff rather than a
  trickle: daily volume runs at full strength through 2026-08-23 and then
  stops dead.

The publication lag is the binding one. It is also not what a republish
fixes — the 2026-10-02 republish changed the stamp and re-randomized
coordinates without adding a single new crash day. Any forecasting work has
to lag its features to roughly **t−40**, not to the reporting lag.

### What the publisher deliberately alters

Two privacy treatments are applied before release, and both have
consequences for anything built on top:

- **Addresses are masked to the block** — `2XX W MITCHELL AV`. (`rvmt-pkmq`
  only; `7iz8-ecuw` publishes `249 E Mitchell Av`, which the cleaning view
  masks the same way.)
- **Each row's latitude and longitude are independently randomized** around
  the true location, and **redrawn on every publish**. The rows of a single
  crash sit a median 113 m apart. Typical offset from the row's own
  address-block centre is 106 m (p50) and 396 m (p90), but 3.7% of rows land
  over 2 km away and the worst is 36 km.

So exact coordinates are not reproducible between publishes and not
trustworthy within one. Categorical location — neighborhood, road class,
intersection flag — *is* perfectly stable, which is why `ml_crash_panel` is
built on neighborhoods (`neighborhood` since the source switch,
`cpd_neighborhood` before) and why coordinates are excluded from the change
hash. [Source data gotchas](#source-data-gotchas) has the full list of
quirks, including the two coding eras and the junk values.

### External data: planned, not loaded

Two tables exist with schemas and no rows. They are the intended second and
third sources, and nothing depends on them yet:

| Table                  | Intended source                                                                              |
| ---------------------- | -------------------------------------------------------------------------------------------- |
| `ml_weather_daily`   | NOAA, Cincinnati/Northern Kentucky airport (CVG) station                                     |
| `ml_cell_attributes` | OpenStreetMap road miles and intersection counts, ODOT traffic volume (AADT), ACS population |

Until they arrive, the panel's `exposure` denominator falls back to hours
alone, and `exposure_source` records which form each row received.

A third source has started: `ohgo_snapshot` holds snapshots of live road
conditions from ODOT's OHGO API, saved by `--ohgo`. Three `vw_ohgo_*` views make
it chart-ready. It is not joined to the crash data yet;
[ohgo_plan.md](ohgo_plan.md) has the plan.

### Terms of use

The dataset is published openly by the City of Cincinnati; reuse is governed
by the portal's own terms, which is the authoritative source and is worth
reading before redistributing anything derived from it. This project reads
the public endpoint and keeps a derived copy in a private BigQuery dataset.

---

## Current state

**The pipeline is deployed and running unattended.** As of 2026-10-19,
BigQuery dataset `crashes` in `us-east1`:

| Object                                       | Type   |    Rows | Notes                                                                                                                                                     |
| -------------------------------------------- | ------ | ------: | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `stg_crash_person`                         | table  |   7,015 | Raw feed, all STRING; replaced every load, so it holds whatever the **last** load fetched — currently a 90-day delta window, not the full history |
| `vw_stg_crash_person_clean`                | view   |         | The one place cleaning happens                                                                                                                            |
| `fact_crash_person`                        | table  | 433,815 | One row per person/unit per crash; 221,600 crashes, 1900-02-06 to 2026-08-24, of which 433,160 rows and 221,289 crashes are the frozen `rvmt-pkmq` history |
| `dim_date`                                 | table  |   9,497 | 2010-01-01 to 2035-12-31, plus the unknown member                                                                                                         |
| `dim_time`                                 | table  |   1,441 | Minute grain, plus the unknown member                                                                                                                     |
| `dim_location`                             | table  |  63,332 | Insert-only, so it grows as amended addresses arrive                                                                                                      |
| `dim_conditions`                           | table  |   2,049 | Junk dimension                                                                                                                                            |
| `dim_crash_type`                           | table  |     106 |                                                                                                                                                           |
| `dim_person_profile`                       | table  |   4,037 | Junk dimension                                                                                                                                            |
| `dim_crash_date`, `dim_reported_date`    | views  |         | Role-playing views over`dim_date`                                                                                                                       |
| `etl_load_log`                             | table  |      29 | One row per load, with its status, counts and timings                                                                                                     |
| `etl_lease`                                | table  |       1 | Which run may write; created by`--setup`                                                                                                                |
| `ml_crash_panel`                           | table  | 194,100 | 50 neighborhoods × 3,882 days                                                                                                                            |
| `ml_weather_daily`, `ml_cell_attributes` | tables |       0 | Schema ready; external data not loaded yet                                                                                                                |

**Where things stand:**

- **Pipeline:** complete. It no longer needs a person — Cloud Scheduler runs
  `--delta` Monday to Saturday and `--full` on Sunday, both 06:00
  America/New_York.
- **Deployment: done, all eleven steps.** Cloud Run Jobs pinned by image
  digest, the Socrata token in Secret Manager, keyless auth through an
  attached service account, GitHub Actions deploying through Workload
  Identity Federation, and two alerts that have each been forced to fire and
  confirmed to deliver. There is no long-lived credential anywhere: the last
  service-account key was destroyed 2026-10-02 and local runs use
  application-default credentials.
  [OPERATIONS.md](OPERATIONS.md) is the working description.
- **Production matches the repository.** The last migration was the source
  switch (`--setup`, then `--full`) on 2026-10-15: 311 crashes the history
  lacked loaded from `7iz8-ecuw` (655 rows), 220,957 history crashes given
  their neighborhood, and every history row checked identical to the
  `crashes_archive_rvmt` backup afterwards. Loads then found nothing new
  until the police department's new reporting system first published, and
  the 2026-11-10 delta loaded 3,310 crashes. That system's new labels,
  versioned report numbers and unit types were mapped on 2026-11-28 and
  every new-feed crash reprocessed: [OPERATIONS.md](OPERATIONS.md), *The
  new reporting system*. The feed paused from 2026-11-19 to 12-08, and
  that publish dropped the version suffix from every report number. The
  deletion cap stopped the 12-09 load, and one `--allow-deletions` load
  re-keyed the 3,805 crashes the same day: [OPERATIONS.md](OPERATIONS.md),
  *The report-number rename*.
- **ML:** the panel is built and validated, and carries its forecast label.
  External features (weather, AADT, population) and model training are not
  started. The measured 39-day publication lag makes this harder than first
  planned: the model has to lean on weather and static attributes, because
  the crash history available at forecast time ends 40 days back.

**What has not happened yet.** Worth stating plainly, because a green
checklist hides it. The write path has now run in the cloud: the 2026-10-11
full load added 13 crashes, rewrote 81 and removed 13, the 2026-10-15
switch inserted 655 rows, and on 2026-12-09 the deletion cap tripped for
real, on a publisher rename of the report numbers. But **a stuck lease has
never been recovered for real**.

**Verified behavior.** The whole suite runs against a fresh clone of
production (`tests/integration_bigquery.py`, 70 checks; last fully green
2026-11-28), so these are observed,
not intended:

- **Rerun:** a second `--delta` or `--full` over unchanged data is a no-op --
  0 crashes new, changed or removed.
- **Republish:** Socrata regenerates every `:id` on each publish, so the fact
  is keyed on `instanceid` instead; a republish that only re-randomizes the
  privacy fuzz on coordinates rewrites nothing.
- **Repair:** after one row is dropped, one duplicated, one crash's hash
  corrupted and a fake crash added, a load rewrites exactly the damaged
  crashes and removes the fake one.
- **Guards:** a half-empty staging table, and one spanning two publishes,
  each fail the load before anything changes. A failure after the delete and
  insert rolls the whole transaction back.
- **Locking:** three simultaneous acquires leave exactly one winner; an old
  heartbeat and a finished job never authorize a takeover; recovery aimed at
  another owner does not release the lock.
- **ML panel:** every build assertion passes, including the leakage and
  target-recomputation checks.

Two episodes worth keeping, because both shaped the design:

- **2026-09-19 — `:id` is not a stable key.** A Socrata republish regenerated
  every `:id`, and the `MERGE` keyed on it duplicated 6,791 rows. The fact
  moved to crash-level replacement on `instanceid` gated by a content hash.
  The same day, an audit (`AUDIT.md`) added extract verification,
  staging validation, the writer lock, a deletion cap, run status, and
  `--reprocess`.
- **2026-10-01 — coordinates are re-randomized per publish.** Including them
  in that content hash made every republish rewrite the entire window. They
  were removed from the hash and every crash re-stamped. See
  [Source data gotchas](#source-data-gotchas).

---

## Architecture

Three files do the work:

| File                  | Job                                                                                                                                                               |
| --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Run_Pipeline.py`     | Orchestration and CLI. Takes the writer lease, calls the extractor, runs the SQL section by section, records the outcome.                                         |
| `Star_Schema_ETL.sql` | Everything in BigQuery except the panel: DDL and migrations, the cleaning view, staging validation, dimension merges, the fact load, the audit log and the lease. |
| `ML_Crash_Panel.sql`  | The neighborhood × day panel built on top of the star schema.                                                                                                     |

**How to read the section numbers.** Both SQL files are split on their
`-- SECTION n:` marker lines, and `Run_Pipeline.py` runs them by number rather
than top to bottom. The numbers are therefore slots in a file, not an order of
operations, and three things follow that trip up a first reading:

- **The two files number independently.** "Section 5" always means
  `Star_Schema_ETL.sql`. The panel's sections are always named as the panel's.
- **Sections 1, 2, 7 and 10 run only under `--setup`.** That is why the load
  path below steps from 6 to 9: those sections are not missing, they ran once,
  earlier.
- **Section 8 is retired and deliberately left empty.** Delete reconciliation
  lived there once. It now runs inside Section 5's transaction, so a load
  cannot leave crashes replaced without their matching deletes, or the
  reverse. The number was left vacant rather than reused, so the sections
  after it kept their numbers.

Section 11 is the other number absent from both diagrams: it runs only when a
load fails.

### Setup path: `--setup`

```
 python Run_Pipeline.py --setup
        │
        ▼
 create the dataset if it is not there
        │
        ▼
 Section 10   etl_lease table and its one row — run before the lease is
        │     taken, since it creates the table the lease lives in
        ▼
 take the ETL lease ─ one writer at a time ──────────────────────────────┐
        │                                                                │
        ├──► Section 1   table DDL, ALTER migrations, cleaning view      │
        ├──► Section 2   calendar, dim_time and unknown members (guarded)│
        └──► Section 7   role-playing views: dim_crash_date and          │
                         dim_reported_date                               │
                                                            lease released
```

`--setup` is safe to rerun, and that is the point. Section 1 carries the
`ALTER TABLE ... ADD COLUMN IF NOT EXISTS` migrations, so this is also how a
schema change reaches an existing dataset. `--full --reprocess` runs it first,
to install the changed cleaning view before rewriting anything.

### Load path: `--delta` or `--full`

```
 Run_Pipeline.py takes the ETL lease (etl_lease) ─ one writer at a time ─┐
                                                                         │
 Socrata v3 API (7iz8-ecuw)                                              │
        │  POST query, 50K-row pages, ORDER BY :id                       │
        ▼                                                                │
 Get_Data.fetch(since)            raw strings, person-level grain;       │
        │                         source count + publish stamp checked   │
        │                         before and after, schema checked       │
        ▼                                                                │
 Load_to_GBQ.load_staging()       WRITE_TRUNCATE -> crashes.stg_crash_person
        │                                                                │
        ▼                                                                │
 Section 3  staging validation    exact extract, one publish, no NULL    │
        │                         ids, no partial window — before any    │
        │                         change                                 │
        ▼                                                                │
 vw_stg_crash_person_clean        typing, validation, canonical labels,  │
        │                         natural keys, raw row_json for hashing │
        ├──► Section 4  dimension MERGEs + key assertions                │
        └──► Section 5  fact load, one transaction: replace crashes whose│
                 │          content hash changed, delete crashes removed │
                 │          upstream (capped), write the log row, assert,│
                 │          commit only while holding the lease          │
                 ├──► Section 6  sanity checks (printed)                 │
                 ▼                                                       │
 ML_Crash_Panel.sql               its own Sections 1-3: feature-table    │
        │                         DDL, the ASSERT-gated neighborhood ×   │
        │                         day build, then the panel report       │
        ├──► Section 9  mark the load 'succeeded'  (Section 11 on failure)
        ▼                                                                │
 crashes.ml_crash_panel  ──►  count models (NB GLM / LightGBM Poisson)   │
                                                            lease released
```

`--panel` runs the `ML_Crash_Panel.sql` block on its own, under the same lease,
and touches nothing else.

### SQL section map

`Star_Schema_ETL.sql`:

| Section | Runs              | Contents                                                                                                                          |
| ------- | ----------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| 1       | `--setup`         | Staging, dimension, fact and `etl_load_log` DDL; `ALTER` migrations; cleaning view                                                |
| 2       | `--setup`         | Generated calendar, `dim_time` and unknown members (guarded)                                                                      |
| 3       | Every load        | Staging validation, before any change; the watermark explanation (`@window_start`, `@expected_rows`, `@publish_stamp`)            |
| 4       | Every load        | Dimension `MERGE`s and key assertions (`@reprocess`)                                                                              |
| 5       | Every load        | Fact load: crash-level replace, delete reconciliation and the log row, in one transaction fenced by the lease                     |
| 6       | Every load        | Sanity checks (printed)                                                                                                           |
| 7       | `--setup`         | Role-playing date views                                                                                                           |
| 8       | Never             | **Retired**, and left empty so the sections after it kept their numbers. Delete reconciliation moved into Section 5's transaction |
| 9       | Every load, last  | Mark the load `succeeded`                                                                                                         |
| 10      | `--setup`, first  | `etl_lease` table and its one row. Runs before the lease is taken, since it creates the table the lease lives in                  |
| 11      | When a load fails | Mark the load `failed` (inserts the row if the fact never committed)                                                              |

`ML_Crash_Panel.sql`:

| Section | Contents                                                                                                                                                                                     |
| ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1       | `ml_weather_daily` and `ml_cell_attributes` DDL (idempotent)                                                                                                                                 |
| 2       | Settings, crash-level rollup, cell threshold, per-cell distance to downtown, holidays, spine, features, the `crashes_next_7` target, `ASSERT`s, publish                                      |
| 3       | Panel report: size, zero fraction, dispersion, target coverage, nearest and farthest cells, split sizes, crashes whose rows disagree on day or cell, neighborhoods held out by the threshold |

Where all of this runs in production — Cloud Scheduler, a Cloud Run Job,
Artifact Registry — is [Architecture as deployed](#architecture-as-deployed);
[OPERATIONS.md](OPERATIONS.md) describes how the deployed system behaves.

---

## Setup

Create the virtual environment **outside OneDrive**. A venv holds thousands of
files, and OneDrive would sync every one of them.

```powershell
python -m venv $HOME\.venvs\cinci-crash
& $HOME\.venvs\cinci-crash\Scripts\Activate.ps1
pip install -r requirements-dev.txt
```

`requirements.txt` pins the pipeline's direct dependencies (tested with
Python 3.13), and `constraints.txt` pins every transitive package to the
tested versions; the Docker image installs the first with the second as
constraints. `requirements-dev.txt` adds the ER-diagram tools on top.

`.env` settings (git-ignored):

| Key                                | Value                                                                                                                                                                                                                                                                                                                    |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `SOCRATA_APP_TOKEN`              | Required. App token from the developer settings link below                                                                                                                                                                                                                                                               |
| `OHGO_API_KEY` | Required for `--ohgo` only. Free key from https://publicapi.ohgo.com |
| `GCP_PROJECT_ID`                 | Required. BigQuery project                                                                                                                                                                                                                                                                                               |
| `GCP_DATASET`                    | Optional, default`crashes`. Moves every table the pipeline reads or writes: the SQL files say `crashes.` and the runner substitutes this name, so a scratch dataset is fully isolated.                                                                                                                               |
| `GCP_LOCATION`                   | Optional, default`us-east1`                                                                                                                                                                                                                                                                                            |
| `GOOGLE_APPLICATION_CREDENTIALS` | Optional, and now normally unset. Path to a service-account key JSON. Unset,`get_client()` uses application-default credentials — yours locally, the job's attached service account on Cloud Run. It must point at a *service-account* key if set at all; an ADC user file is a different format and will not load. |
| `SQL_FILE`                       | Optional, default`Star_Schema_ETL.sql`                                                                                                                                                                                                                                                                                 |
| `PANEL_SQL_FILE`                 | Optional, default`ML_Crash_Panel.sql`                                                                                                                                                                                                                                                                                  |
| `DELTA_LOOKBACK_DAYS`            | Optional, default`90`                                                                                                                                                                                                                                                                                                  |

The staging table is always `stg_crash_person`: the SQL names it, so it
isn't a setting.

The service account needs to create datasets and tables and run query jobs,
for example with the BigQuery Data Editor and BigQuery Job User roles.

To run the pipeline in a container instead, see [Docker](#docker).

---

## Running the pipeline

```powershell
python Run_Pipeline.py --setup --full       # first time: build schema + load all history
python Run_Pipeline.py --delta              # routine: new and amended recent crashes
python Run_Pipeline.py --full               # regularly: amendments older than the window
python Run_Pipeline.py --full --reprocess   # after changing cleaning logic
python Run_Pipeline.py --panel              # rebuild only the ML panel
python Run_Pipeline.py --ohgo               # save a snapshot of current road conditions
```

| Flag                  | What runs                                                                                                                                                                                                                                             |
| --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--setup`           | Creates the dataset and the lease table (Section 10), then star-schema Sections 1 (DDL, migrations, cleaning view), 2 (seed calendar, time and unknown members) and 7 (role-playing views). Safe to rerun; run it after pulling schema changes.       |
| `--delta`           | Fetches only the watermark window, then runs the load sequence below.                                                                                                                                                                                 |
| `--full`            | Fetches the whole history (about 9 pages), then runs the load sequence below.                                                                                                                                                                         |
| `--reprocess`       | With`--full` only. Runs `--setup` first (to install the changed view), updates the derived attributes of existing dimension members in place, and rewrites every crash. Use it after changing the cleaning view or a derived column in Section 4. |
| `--allow-deletions` | Lets a load delete more crashes than the cap (100, or 1% of the crashes it could delete, whichever is larger). Use it only after confirming the feed really dropped them.                                                                             |
| `--panel`           | Rebuilds`ml_crash_panel` without loading.                                                                                                                                                                                                           |
| `--ohgo` | Appends a snapshot of current southwest Ohio road conditions to `ohgo_snapshot`. Runs alone and never takes the ETL lease. |

`--delta` and `--full` can't be combined. `--setup` combines with either.

**Load sequence (every `--delta` / `--full`):**

1. Take the ETL lease. It fails fast if another run holds it.
2. `Get_Data.fetch()`: page the API. It reads the dataset's metadata and the
   source's row count and publish stamp before and after paging. It restarts
   if the publish changed (up to 3 times), and fails unless it got exactly
   the source's rows, each `:id` once.
3. `Load_to_GBQ.load_staging()`: replace staging (`WRITE_TRUNCATE`).
4. Section 3: staging validation. Fails before anything changes.
5. Section 4: dimension merges, then key-uniqueness assertions.
6. Section 5: fact load. Replaces changed crashes, deletes crashes removed
   upstream and inserts the audit row, in one transaction.
7. Section 6: sanity checks, printed to the console.
8. `ML_Crash_Panel.sql`: rebuild the panel and label it with the load id.
9. Section 9: mark the load `succeeded`, then release the lease.

If any step fails, Section 11 marks the load `failed` with the error. The
process exits non-zero either way.

`Run_Pipeline.py` runs the SQL files section by section, splitting them on
the `-- SECTION n:` marker lines, and substitutes `GCP_DATASET` for
`crashes.` as it reads them.

---

## Deployment

An unattended load on Google Cloud: `--delta` Monday–Saturday and `--full`
on Sunday, both at 06:00 America/New_York. **This is live** — every step in
[Status](#status) is done, and [OPERATIONS.md](OPERATIONS.md) describes how
the deployed system actually behaves.

**[DEPLOY.md](DEPLOY.md) is the step-by-step procedure** — every command, in
order, each with something to verify before moving on. This section is the
design behind it: what each piece is for and why it is shaped this way.

### Architecture as deployed

```
 GitHub (push to main)
        │  GitHub Actions: build image, push, update the job
        │  (authenticates with Workload Identity Federation, no stored key)
        ▼
 Artifact Registry ──► Cloud Run Job  (us-east1)
                            ▲   runs as the runtime service account
                            │   SOCRATA_APP_TOKEN from Secret Manager
 Cloud Scheduler ───────────┘
   Mon-Sat:  --delta
   Sunday:   --full
                            │
                            ▼
                  BigQuery dataset `crashes`
```

| Decision                                                             | Why                                                                                                                                                                                                             |
| -------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Cloud Scheduler runs the job; GitHub Actions only builds and deploys | GitHub's`schedule:` cron is best effort. Runs are often 10–60+ minutes late, and it's disabled after 60 days without commits on a public repo.                                                               |
| Cloud Run**Job**, not a service                                | The pipeline runs to completion and exits; it has no HTTP endpoint.                                                                                                                                             |
| Region`us-east1`                                                   | Same region as the dataset.                                                                                                                                                                                     |
| No key file on Cloud Run                                             | `Load_to_GBQ.get_client()` uses a key file only when `GOOGLE_APPLICATION_CREDENTIALS` is set. Otherwise it uses the job's attached service account.                                                         |
| Workload Identity Federation for GitHub                              | No long-lived JSON key stored in GitHub secrets.                                                                                                                                                                |
| Two service accounts                                                 | **Runtime:** BigQuery Data Editor, BigQuery Job User, Secret Manager Secret Accessor. **Deployer:** Artifact Registry Writer, Cloud Run Developer, and Service Account User on the runtime account. |

### Job sizing

Measured in the container on 2026-09-19:

| Run         | Rows fetched |                        Peak memory | Wall time |
| ----------- | -----------: | ---------------------------------: | --------: |
| `--delta` |        6,791 |                             183 MB |     ~90 s |
| `--full`  |      433,160 | 1.76 GB before the BigQuery upload |    ~155 s |

Job settings, as deployed:

- **Memory and CPU:** 1 GiB and 1 CPU for the delta; 4 GiB and 2 CPUs for
  the full load, which leaves headroom over its 1.76 GB peak.
- **Task timeout:** 30 minutes for the delta, 1 hour for the full load. The
  10-minute default is too tight given the 600-second page timeouts.
  BigQuery's 30-minute job timeout is best effort; it does not establish
  that a writer has stopped. Writer ownership never expires.
- **Retries:** 1. A load that fails cleanly — a source error, a failed
  BigQuery job — releases the writer lock on its way out, so the retry is a
  full second attempt and needs nobody. Only an unresolved outcome (SIGKILL, a
  lost response) keeps the lock, and then the retry fails within seconds on the
  held lock instead of writing anything. That fast, loud failure is the point:
  recover that owner before rerunning.
- **Environment:** `GCP_PROJECT_ID` (required) and `SOCRATA_APP_TOKEN` from
  Secret Manager. `GCP_DATASET` and `GCP_LOCATION` default to `crashes` and
  `us-east1`.
- **Alerts.** Four of the five are one daily BigQuery scheduled query,
  [deploy/watchdog.sql](deploy/watchdog.sql). A tripped guard raises, the
  failed run sends the mail, and there is no extra state to keep: the failure
  *is* the alert.
  - **Required before scheduling:** `etl_lease` held for more than 2 hours.
    An abandoned owner blocks every later load until recovery; see
    [Operational notes](#operational-notes). Nothing else will ever report it,
    because ownership deliberately never expires.
  - No `etl_load_log` row with `status = 'succeeded'` in 24 hours. A delta
    runs six days a week and a full load on the seventh, so a healthy pipeline
    records a success every day. The check runs a few hours after the load, so
    the newest success is normally ~4 hours old and a single failed load puts
    it at ~28 — caught the same morning. A 36-hour threshold would miss it
    until the next day.
  - `socrata_updated_at` unchanged for 7 days, which means the city stopped
    publishing. Deltas keep succeeding against an unchanged publication, so
    the other guards stay quiet while the data ages. `7iz8-ecuw` publishes
    most days: from 2026-10-16 to 11-19, 19 of 24 gaps were about a day and
    the longest was 5.0 days. (It was 21 days while `rvmt-pkmq` published
    9, 12 and 1 days apart.)
  - Newest `crash_date` more than 60 days old, which means the feed is
    republishing without adding crash days. Not redundant with the guard
    above: on 2026-10-02 a fresh publish arrived, changed the stamp,
    re-randomized the coordinates and added nothing — `MAX(crash_date)` stayed
    at 2026-08-24, a 39-day publication lag. Measuring the stamp is not
    measuring the data.
  - Job execution failures, as a Cloud Monitoring policy. Redundant with the
    24-hour guard, but minutes instead of a day.

### Docker

The image is based on `python:3.13-slim`, pinned by digest. It installs
`requirements.txt` under `constraints.txt`, runs as a non-root user, and
defaults to `--delta`. Pass other flags as arguments. `.dockerignore` keeps
`.env` and the key JSON out of the image.

To test locally, mount your application-default credentials where the
container's user will find them. The image runs as `etl`, so that is
`/home/etl/.config/gcloud`:

```powershell
docker build -t cinci-crash-etl .
docker run --rm --env-file .env `
  -v "$env:APPDATA\gcloud:/home/etl/.config/gcloud:ro" `
  cinci-crash-etl --delta
```

Before the key was retired this mounted the key JSON and set
`GOOGLE_APPLICATION_CREDENTIALS=/secrets/key.json` instead. Either works; the
difference is that nothing long-lived now sits on disk.

On Windows, Docker Desktop needs WSL 2. If its engine won't start, run
`wsl --install --no-distribution` in an administrator PowerShell and restart.

### Status

- [X] `Dockerfile` and `.dockerignore`, with secrets kept out of the image
- [X] Key-file-or-attached-account auth in `get_client()`
- [X] Runtime and dev requirements split
- [X] Container verified against production (`--setup`, `--full`, `--delta`)
- [X] Fact load made safe for unattended runs (republish-proof, one
  transaction, fails loudly)
- [X] Audit hardening: verified extracts, staging validation, single-writer
  lease, deletion cap, run status, `--reprocess`, configurable dataset,
  locked dependencies and base image, BigQuery integration test
- [X] Production migrated to the current schema (`--setup`, then
  `--full --reprocess`, 2026-10-01): `distance_to_cbd_m` populated and
  coordinates nulled in pairs
- [X] Full-load cadence decided: weekly, Sunday 06:00 America/New_York
- [X] Deployment runbook written and the supporting files with it:
  [DEPLOY.md](DEPLOY.md), [deploy/watchdog.sql](deploy/watchdog.sql),
  `deploy/create_watchdog.py`, `.github/workflows/deploy.yml`
- [X] Watchdog SQL validated against production: the healthy path returns
  `ok`, and all four guards were made to fire against simulated data
- [X] Enabled APIs, Artifact Registry repo, both service accounts, Secret
  Manager secret ([DEPLOY.md](DEPLOY.md) steps 1–4)
- [X] Built, pushed and created both Cloud Run Jobs, pinned by image digest
  (steps 5–6). The `--delta` smoke test ran against production and
  released its lease (step 7)
- [X] Watchdog scheduled query installed and its email proven: created in
  the BigQuery console so a person owns it, daily at 14:00 UTC, and a
  forced failure delivered mail (2026-10-02)
- [X] Cloud Scheduler triggers live: `--delta` Mon–Sat, `--full` Sun, 06:00
  America/New_York. End-to-end verified 2026-10-02 by firing one by hand
  — trigger to execution in one second, finishing `succeeded` with the
  lease released.
- [X] Cloud Monitoring policy for failed executions (step 10), installed
  from [deploy/alert_job_failed.json](deploy/alert_job_failed.json) so
  the filter and aggregation live in the repo rather than in a console
  form. **Proven**: a forced failure on 2026-10-02 exited in `argparse`
  without touching the lease or the audit log, and the mail arrived
- [X] Local service-account key retired (step 11). The only user-managed key
  in the project is deleted and the JSON is off the disk; local runs use
  your application-default credentials, the same `get_client()` branch
  Cloud Run takes
- [X] Workload Identity Federation (Appendix A): pool, provider restricted
  to `Brandon-m-Y/Data_Eng_Cinci_API` by attribute condition, deployer
  account, and the three repository variables. The deploy job has run
  end to end — built, pushed, and repointed both jobs at
  `sha256:fb7fbf44…` with no stored credential anywhere

---

## Load strategy: delta vs full

**There is no usable change stamp in the feed.** Both were measured on the
live API:

- `:updated_at` and `:created_at` each have one distinct value across all
  433,160 rows, because Socrata restamps the dataset on every publish.
- `:version` is unique per row but random (`rv-ei6x_bj7f_buq7`), so it
  can't be ordered.

The delta therefore windows on **crash date**:

- **Watermark:** `MAX(crash_date) − DELTA_LOOKBACK_DAYS` (90), read from the
  fact itself and capped at today. A failed run leaves no state to reset. If
  the fact is empty, a delta runs as a full load.
- **Why 90 days:** 99% of reports are filed within 3.7 days of the crash, and
  only 0.08% take more than 90. A delta pulls about 7,000 rows instead of
  450K.
- **No stable row key.** Socrata regenerates every `:id` and `:version` when
  it republishes the dataset, so neither can key the fact. `instanceid`
  survives republishes, but nothing identifies a person within a crash, so
  Section 5 replaces the fact **one whole crash at a time**.
- **Change detection:** `crash_hash` is an MD5 of the crash's raw staged rows,
  sorted and without the Socrata system columns. The view builds each row's
  JSON (`row_json`) from the raw staging columns, and Section 5 reads staging
  once into a snapshot. The hash and the inserted rows therefore always
  describe the same data. A crash is deleted and reinserted only when it's
  new, its hash changed, or its fact rows disagree with staging. Unchanged
  crashes aren't touched, so a republish with no real changes rewrites
  nothing.
- **Deletes:** fact crashes lying wholly in the loaded window that are
  missing from staging are deleted (`@window_start`; NULL means the whole
  fact on a full load). More than 100 deletions, or 1% of the crashes the
  load could delete if larger, fails it unless `--allow-deletions` is passed.
  The denominator is that deletion-eligible set rather than every crash
  touching the window, since a crash straddling the window start is deferred
  and can never be deleted here. A normal full load removes about 20–25.
- **Delta boundary:** a delta sees only rows dated inside its window. A
  crash whose fact rows lie partly or wholly before the window can't be
  judged from that, so the delta leaves it alone and counts it as
  `crashes_deferred`, and the next `--full` handles it. Two known gaps, both
  repaired by the next `--full`:

  - a crash whose date is amended to before the window looks deleted;
  - a crash whose upstream rows move partly before the window is rewritten
    without them.
- **Checks, before anything commits:**

  - `fetch()`: exactly the source's row count, each `:id` once, one publish
    stamp, and unchanged metadata from start to finish. The expected columns
    must exist.
  - Section 3, before any change:
    - staging is exactly the extract `fetch()` verified;
    - no NULL ids or stamps;
    - one `:id` never carries two different contents;
    - no `|` or `~` in natural-key values (see [Design decisions](#design-decisions));
    - at least 90% of the window's crashes and people.
  - Section 4: every dimension's natural and surrogate keys are unique.
  - Section 5, inside the transaction:
    - the load still holds the lease;
    - no new fact row falls through to an Unknown location, conditions,
      crash type or person profile;
    - every staged crash ends with exactly its staged row count and hash;
    - every crash in the fact has one hash.

  Any failure rolls the transaction back.
- **Audit:** `etl_load_log` records each load's mode, window start, times,
  rows staged, fact rows inserted and deleted, and crashes new, changed,
  removed and deferred. It also records which Socrata publish was read
  (`socrata_updated_at`) and the load's `status`: `fact_committed`, then
  `succeeded` once the panel is built, or `failed` with `error_message`.
  `fact_committed_at` is set only if the fact changed. The log row is
  written inside the fact transaction, so a fact change always has one.

A delta only catches amendments to crashes inside the window. Run `--full`
regularly (the schedule runs one every Sunday) to catch older ones and
anything a delta deferred.

---

## Data model (star schema)

### Grain

`fact_crash_person` has **one row per person/unit involved in one crash**.
The source is at that grain:

| Column            | Distinct values | Role                                                      |
| ----------------- | --------------: | --------------------------------------------------------- |
| `:id`           |         433,160 | Unique per row, but regenerated on every republish        |
| `instanceid`    |         221,289 | Crash level; degenerate dimension and the load's key      |
| `localreportno` |         221,289 | Crash level, 1:1 with`instanceid`; degenerate dimension |

That works out to about 1.96 people per crash. These are the `rvmt-pkmq`
history's figures. `7iz8-ecuw` has no `instanceid`, so its crashes carry
the report number in both columns (see
[The source switch](#the-source-switch-2026-10-15)).

### Fact table: `fact_crash_person`

| Group                 | Columns                                                                                                                                                                       |
| --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Foreign keys          | `crash_date_key`, `reported_date_key` (both role-play `dim_date`), `crash_time_key`, `location_key`, `conditions_key`, `crash_type_key`, `person_profile_key` |
| Degenerate dimensions | `instanceid`, `localreportno`                                                                                                                                             |
| Source                | `source_dataset`: `rvmt-pkmq` (the frozen history) or `7iz8-ecuw`                                                                                                         |
| Source row id         | `socrata_id` (`:id`); informational only, since it changes on every republish                                                                                             |
| Measures              | `person_count` (always 1), `is_injured`, `is_fatal`                                                                                                                     |
| Other                 | `age`, `age_range`, `neighborhood`, `latitude`, `longitude`, `distance_to_cbd_m`, `crash_date`, `crash_datetime`, `reporting_lag_hours`                          |
| Audit                 | `socrata_version`, `socrata_updated_at`, `loaded_at`, `crash_hash` (change detection)                                                                                 |

- **Measures** are INT64 0/1 rather than BOOL, so they add up: `SUM(is_fatal)`
  counts fatalities and `AVG(is_injured)` gives an injury rate.
- **`is_injured`** means "possible injury" or worse. **`is_fatal`** means
  fatal.
- **Raw age** stays on the fact for the history (`7iz8-ecuw` publishes only
  a range, which goes in `age_range` for both sources). It's validated to
  0–110; values like `BB`, `NN` and `913` become NULL.
- **Lat/long** is per unit and lives on the fact, not the dimension. Values
  outside Hamilton County's bounds become NULL, **as a pair**: half a
  coordinate is not a location, and leaving one axis behind makes a row read
  as located to anything that checks a single axis. 176 rows of 433K had one
  axis and not the other; pairing cost no usable point, leaving 432,855 rows
  with coordinates and 305 without. Keeping exact coordinates off
  `dim_location` shrank it from about 1:1 with the fact to about 63,000 rows.
- **`distance_to_cbd_m`** is the geodesic distance in metres from Fountain
  Square (39.1011, −84.5125), Cincinnati's central square at Fifth and Vine
  and the conventional centre of the CBD. Computed in Section 5 with
  `ST_DISTANCE`, rounded to 0.1 m, and NULL wherever the coordinates are.
  Because it is derived from the published coordinates it inherits their
  fuzz, so **it is sound in aggregate and meaningless for one crash** — see
  [Source data gotchas](#source-data-gotchas). It is not part of
  `crash_hash`, so a republish never rewrites rows just to update it, and
  the stored distance always matches the row's own stored coordinates.
- **Storage:** partitioned monthly on `crash_date` (daily would create about
  5,000 tiny partitions). Clustered on `crash_type_key`, `person_profile_key`
  and `location_key`.

### Dimensions

| Dimension              | Type                             | Contents                                                                                                                                                                    |
| ---------------------- | -------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `dim_date`           | Generated calendar, role-playing | Smart key`YYYYMMDD`; day, week, month, quarter, year and weekend attributes. The source `dayofweek` column is dropped because this derives it.                          |
| `dim_time`           | Generated, minute grain          | Key`HHMM`; 12- and 24-hour forms, time-of-day band, `is_rush_hour` (07–09, 15–18), `is_overnight`                                                                   |
| `dim_location`       | Conformed                        | Block address, zip, three neighborhood schemes (community council, CPD, SNA), road class, crash location and`is_intersection`. Natural key is an MD5 of the 8 attributes. |
| `dim_conditions`     | Junk                             | Light, road condition, contour, surface and weather, raw and canonical. Flags`is_dark`, `is_slick`, `is_curve`, `is_grade`, `is_adverse_weather`.                 |
| `dim_crash_type`     |                                  | Manner of crash and crash severity, raw and canonical, with severity rank,`is_injury_crash`, `is_fatal_crash`, `coding_era`                                           |
| `dim_person_profile` | Junk                             | Person type, unit type and category, gender, age band, injury severity (canonical, KABCO code, rank)                                                                        |

`dim_crash_date` and `dim_reported_date` are views over `dim_date` with
prefixed column names, so a query joining both dates never has an ambiguous
`year`.

### Modeling patterns

- **One cleaning view.** `vw_stg_crash_person_clean` feeds both the dimension
  merges and the fact lookup. Each natural key is computed once, so a fact
  can't silently fail to match its dimension.
- **Surrogate keys anchored to existing state.** New members get
  `GREATEST(IFNULL(MAX(key), 0), 0) + ROW_NUMBER()`, filtered to genuinely new
  natural keys with `NOT EXISTS`. Reruns are no-ops.
- **Insert-only dimensions.** Every attribute is derived from the natural
  key, so a changed attribute is a new member, not an update. New *logic* is
  the exception: `--full --reprocess` updates existing members' derived
  attributes in place, keeping their surrogate keys. Members nothing points
  at any more (93 locations today, from amended addresses) are harmless and
  kept.
- **Unknown members** (`-1`, or `19000101` for dates). The fact uses
  `LEFT JOIN` plus `IFNULL`, so a failed lookup is counted, never dropped.
- **Two coding eras.** Ohio re-coded crash reports around 2019, and both
  vintages share the same columns. Every coded dimension keeps the raw string
  and a canonical attribute that reconciles the two. Reconciled, injury rates
  line up across the boundary: 15.35% for 2019+ and 14.39% before 2019.
- **Constraints are metadata.** BigQuery doesn't enforce primary or foreign
  keys (`NOT ENFORCED`), so the load asserts them: unique natural and
  surrogate keys after the merges (Section 4), and no unexpected Unknown
  lookups before the fact commits (Section 5).

---

## ML panel

`ML_Crash_Panel.sql` builds `crashes.ml_crash_panel` following
[crash-panel-spec.md](crash-panel-spec.md).

**Why a panel:** the fact only contains crashes, so every row is a positive
event and can't answer "how likely is a crash." A complete grid of
cell × day rows adds the negatives: days with no crash appear as `crashes = 0`.

### Grain and coverage

| Setting     | Value                                 | Reason                                                                                                                                                                                                                                                    |
| ----------- | ------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Cell        | `neighborhood` (50; `Unknown or Outside of City Limits` dropped) | The SNA neighborhoods as `7iz8-ecuw` names them, filled for the history by report number: the only scheme that spans both sources. CPD (53, the v1 cell until the source switch), `rvmt-pkmq`'s SNA (51) and community council (71) can be switched in for the history alone. |
| Time        | Day                                   | Spec v1                                                                                                                                                                                                                                                   |
| Start       | 2016-01-01                            | The feed starts Nov 2012. Mid-2013 to mid-2014 runs about 800 crashes a month against 1,300+ either side, which is a reporting shift, and 2015 is still ramping up. From 2016 volume is stable. The Mar–May 2020 COVID dip is real and stays in.         |
| End         | Newest crash date − 7 days           | The newest day in the feed is partial (2026-08-24 had 1 crash against about 38 a day).                                                                                                                                                                    |
| Crash count | Distinct`instanceid`                | Counting person rows would inflate multi-occupant crashes. Neighborhood and date never differ within a crash (0 of 221,289); the panel report prints the current count for each scheme, and a crash that disagrees is placed by its latest date and cell. |

Cell scheme, dates and split boundaries are `DECLARE` settings at the top of
Section 2, so changing the grain doesn't mean rewriting the SQL.

### Columns

| Group           | Columns                                                                                                                                                                                                              |
| --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Keys            | `cell_scheme`, `cell_id`, `day`                                                                                                                                                                                |
| Target          | `crashes_next_7`: crashes in this cell over days d+1…d+7. NULL for the last 7 days of the panel, where the window would run past the end and return a short sum — train on `WHERE crashes_next_7 IS NOT NULL`. |
| Same-day count  | `crashes`: how many happened on `day` itself. This is history, a feature, **not** the label.                                                                                                               |
| Lags            | `lag_7`, `lag_364` (same weekday last year), `roll_28` (at least 14 days of history), `roll_91` (at least 30). All come from earlier days of the same cell.                                                  |
| Calendar        | `dow` (1 = Sunday), `month`, `is_weekend`, `is_holiday` (US federal, actual and observed dates), `doy_sin`, `doy_cos`                                                                                    |
| Weather         | `tmax_f`, `tmin_f`, `prcp_in`, `snow_in`, `snwd_in`, `awnd_mph`, joined on `day` from `ml_weather_daily`                                                                                             |
| Cell attributes | `road_miles`, `intersection_count`, `aadt`, `population`, joined on cell from `ml_cell_attributes`; `distance_to_cbd_km`, derived in the build                                                           |
| Exposure        | `exposure`, `log_exposure` (pass as the model offset), `exposure_source`                                                                                                                                       |
| Split           | `split`: train before 2024, valid 2024, test 2025 onward                                                                                                                                                           |

The rolling windows end at the previous day (`ROWS BETWEEN n PRECEDING AND 1 PRECEDING`), which is the SQL version of the spec's `shift(1)` before
`rolling()`.

### Build checks

The panel is built into a temp table, and `crashes.ml_crash_panel` is
replaced only if every `ASSERT` passes:

- **Sum:** the panel's crash total equals the number of crashes with a cell.
- **Row count:** rows = cells × days, with no duplicate cell-day.
- **Leakage:** every lag is recomputed from strictly earlier days of the same
  cell by self-join and must match exactly. A deliberately leaky version
  (window including the current day) got flagged on 110,822 rows.
- **Exposure:** one exposure form across all rows, always positive.
- **Zero fraction:** below 95%, the spec's "grain too fine" limit.
- **Feature tables:** `ml_weather_daily` has at most one row per day and
  `ml_cell_attributes` one row per scheme and cell, checked before the joins.

**Scope:** the lags are event-time history. They use counts as eventually
reported, not what was known on the day a forecast would be made, and the
feed runs 39 days behind (measured 2026-10-02). That's fine for the
retrospective panel, but a deployed forecast needs a defined prediction
time and horizon first (see [Roadmap](#roadmap)). Observed weather for the
target day is likewise not a forecast.

Holiday flags were checked against pandas' `USFederalHolidayCalendar`. All 111
observed holidays match, plus the 14 actual dates that fell on weekends.

### Current results

On the `neighborhood` scheme, as built 2026-10-19:

| Metric                                         |                     Value | Spec expected                          |
| ---------------------------------------------- | ------------------------: | -------------------------------------- |
| Rows                                           |                   194,100 | ~180K                                  |
| Cells × days                                  |               50 × 3,882 |                                        |
| Mean crashes per cell-day                      |                      0.89 | ~0.8                                   |
| Zero fraction                                  |                     52.5% | 50–70%                                |
| Dispersion (variance ÷ mean)                  |                      1.85 | Overdispersed, so Poisson is the floor |
| Rows by split (train / valid / test)           | 146,100 / 18,300 / 29,700 |                                        |
| Labelled rows (`crashes_next_7` not NULL)    |                   193,750 | 350 unlabelled = 50 cells × 7 days    |
| Mean`crashes_next_7`                         |                      6.22 | ~6, the reason for the weekly horizon  |
| Zero fraction of`crashes_next_7`             |                     10.5% | Far below the 52.5% of the daily count |
| Distance to downtown, nearest → farthest cell |          0.06 → 15.75 km | Downtown → Sayler Park                 |

### Not loaded yet

- **`ml_cell_attributes`** (road miles, AADT, population) is empty, so
  `exposure_source = 'hours_only'`. That's a constant offset, and the model
  learns counts, not traffic-adjusted rates.
- **`ml_weather_daily`** is empty, so the weather columns are NULL. Load
  exactly one station (CVG `GHCND:USW00093814` or Lunken
  `GHCND:USW00093812`): a second row per day fails the row-count check.

Once these tables are loaded, the panel picks them up on the next build.

---

## Data quality checks

The checks a load depends on are assertions that stop it before anything
commits (see [Load strategy](#load-strategy-delta-vs-full)). Section 6 of
`Star_Schema_ETL.sql` then prints these after every load, for watching the
feed:

| Check                          | Expected                                                                                                                                                                                                            |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Rows routed to unknown members | Crash dates 7 (5 NULL`crashdate` + 2 dated 1900), reported dates 7, times 5. **Location, conditions, crash type and person profile must be 0**; Section 5 fails a load that would add one.                  |
| Grain                          | Per source. `persons_per_crash` about 1.96 for the history (near 1.0 means staging was deduped on the crash key); `crashes_without_neighborhood` 332 for the history. `multi_date_crashes` 0: crashes whose person rows carry different dates, which deltas defer. `repeated_socrata_ids` 0. |
| Source quality                 | Per source. NULL or invalid ages (about 55K in the history, and every `7iz8-ecuw` row, which publishes `age_range` instead), reported-before-crash (16), reported more than 30 days later (796). These measure the feed, not a bug; watch for jumps.                                                           |
| Canonicalization coverage      | Values falling into`Unknown` / `Other` while the raw value is present. A growing count means the feed introduced a new label.                                                                                   |
| Coding-era split               | Both eras present, with comparable injury rates.                                                                                                                                                                    |

---

## Source data gotchas

- **Two coding eras.** `1 - FATAL` (old) and `5 - FATAL` (new) are the same
  injury on opposite scales. Crash severity IDs `1`–`3` and `201901`–`201905`
  coexist. Unit type `03` means different vehicles in each era. Group by the
  canonical columns, never by the numeric prefix.
- **Person-level grain.** Don't dedupe on `instanceid`; it throws away every
  passenger and pedestrian. Count crashes with `COUNT(DISTINCT instanceid)`.
- **No usable change stamp.** See [Load strategy](#load-strategy-delta-vs-full).
- **`:id` and `:version` are regenerated on every republish.** Don't key
  anything on them across loads. `instanceid` is stable for almost every
  crash, but between the 2026-09-10 and 2026-09-19 publishes, 20 old crashes
  got new `instanceid`s with the same `localreportno`. The load handles this
  as one crash removed and one added.
- **Coordinates and addresses are deliberately blurred for privacy, and the
  blur is redrawn on every publish.** Addresses are masked to the block
  (`2XX W MITCHELL AV`) and each row's lat/long is independently randomized
  around its true location — the rows of a single crash sit a median 113 m
  apart, and the same row moves between publishes. Measured 2026-10-01:

  - typical offset from the row's own address-block centre: **106 m** (p50),
    396 m (p90)
  - but **3.7% of rows sit over 2 km** from it, and the worst is 36 km, so
    there is a long tail of plainly bad geocodes on top of the fuzz
  - categorical location (neighborhood, road class, intersection flag) is
    perfectly stable across publishes; only the numbers move

  Consequences: exact coordinates are not reproducible, so they are excluded
  from `crash_hash` (otherwise every republish rewrites every crash — see
  [Load strategy](#load-strategy-delta-vs-full)); any per-crash distance or
  point-in-polygon result is unreliable; and anything location-based should
  use the categorical fields or an aggregate over many rows. `ml_crash_panel`
  is unaffected because it is built on neighborhoods (`neighborhood`).
- **The v3 API ignores `$limit` / `$offset` on GET** and returns the full
  ~435 MB. Paging only works through a POSTed query body.
- **Socrata omits NULL fields** from JSON rows, so `fetch()` reindexes to a
  fixed column list.
- **`:` and `_x` in column names.** System fields (`:id`, `:version`, ...) are
  illegal in BigQuery and are renamed to `socrata_*`. `rvmt-pkmq`'s
  `address_x` / `latitude_x` / `longitude_x` suffixes were merge leftovers
  and were dropped; `7iz8-ecuw` has none.
- **Junk values:**

  - ages like `BB`, `NN` and `913`
  - zips like `454229`
  - a mis-encoded dash and the misspelling `LIGHTIED` in light conditions
  - doubled spaces in CPD neighborhoods (`MOUNT  AUBURN`)
  - `N/A` as a neighborhood
  - two rows with a 1900 crash date

  The cleaning view nulls or repairs all of these.
- **The feed runs about 39 days behind,** measured 2026-10-02, and the
  cutoff is a cliff rather than a trickle — full-strength daily volume
  through 2026-08-23, then nothing. An earlier estimate of two weeks came
  from adding the publish cadence to the *reporting* lag, which are
  different quantities. See [The data](#the-data).

---

## Design decisions

| Decision                                                                    | Why                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| --------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| All-STRING staging                                                          | A malformed value lands in staging instead of failing the load.`SAFE_CAST` in the view quarantines it where Section 6 can count it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Fact replaced one crash at a time on`instanceid`, gated by a content hash | `:id` is regenerated on every republish, and a `MERGE` on it duplicated every row in the window. The hash keeps reruns and no-change republishes as no-ops, and amendments land wherever they are.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Watermark read from the fact, not a state table                             | Self-healing: no stored state can drift out of sync with the fact after a failed run.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Delete reconciliation limited to the load window                            | Deltas can remove upstream deletions without treating every row outside the window as deleted.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| One writer at a time through a non-expiring owner lock                      | Every writer (staging load, merges, fact, panel) is serialized by one row in`etl_lease`. A timestamp never permits takeover: an old process could be paused before submitting its recorded job. Unknown submissions and interrupted jobs retain ownership. Recovery requires stopping the process, confirming its jobs are terminal, then clearing only that owner. The fact transaction also checks ownership before committing.                                                                                                                                                                                                                                                                                                                  |
| `--reprocess` for logic changes, not a transformation version             | The hash covers raw source values, so logic changes don't trigger rewrites by themselves. An explicit, supervised full reprocess keeps the load simple; a version column would add state for an event that happens rarely and by hand.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `\|` / `~` in natural keys rejected, not migrated                        | The readable natural keys join values with`\|` and write NULL as `~`, so a value containing either could merge two members. None does in the whole history, so Section 3 fails a load that would introduce one rather than migrating every dimension key now.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| Extract verified against the source, not only against the fact              | The fact-window guards can't tell a partial extract from real deletions. Matching the source's own row count and publish stamp before and after paging can.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Lat/long on the fact                                                        | Exact coordinates are almost unique per row. In the dimension they would make it as big as the fact.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Downtown anchored at Fountain Square, verified against the data             | Fountain Square (39.1011, −84.5125) is Cincinnati's central public square and the conventional centre of the CBD, so it needs no arbitrary choice to defend. It was checked against this dataset rather than taken on trust: the median coordinate of the 5XX VINE ST block (Fountain Square's own block, n=256) is 70 m away, and the median of the whole`C. B. D. / RIVERFRONT` neighborhood (n=30,766) is 120 m away. Both independent estimates land inside the published coordinate fuzz, which is as close as this data can resolve.                                                                                                                                                                                                        |
| Distance kept raw per row, aggregated to a median per cell                  | The two uses need different treatment. On the fact the honest thing is the row's own distance, left noisy and documented as such. In the panel a feature has to be stable, so the cell's centre is the marginal median of its crash coordinates — the fuzz (~106 m) and the ~3.7% of rows that sit over 2 km from their own address block both wash out of a median over hundreds of crashes, where a mean would chase them.                                                                                                                                                                                                                                                                                                                        |
| Panel is a table, not a view                                                | Training reads a stable snapshot, reads are cheap, and publishing waits for the assertions to pass.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| Forecast target is the next 7 days per neighborhood                         | Daily counts at neighborhood grain are too sparse to model: 0.89 per cell-day with 52% zeros, so a next-day model predicts 0 or 1 and shows no skill over a seasonal baseline. Weekly totals average ~6 per cell.`cpd_neighborhood` is the reporting agency's own geography and the least sparse of the three schemes. Since the 2026-10-15 source switch the default cell is `neighborhood` instead: `7iz8-ecuw` has no CPD neighborhood, and `neighborhood` (its SNA names, filled for the history by report number) is the only scheme that spans both sources. The panel carries the label as `crashes_next_7` (NULL for the last 7 days, where the window would return a short sum), checked on every build against a recomputation from the following seven days. The panel stays event-time, so lagging the features to the forecast issue time and swapping observed weather for a forecast belong in the training code, where the issue time is known. See `crash-panel-spec.md`. |
| A neighborhood joins the panel after 100 crashes, not on first sight        | One misspelling, or one crash geocoded into a place the city doesn't use, would otherwise add a cell that is almost entirely zeros and drag down every pooled model. The threshold is self-maintaining, where a fixed list would need editing whenever the city changes its geography, and the panel report prints every held-out neighborhood with its count so a real one sitting just under the line stays visible.                                                                                                                                                                                                                                                                                                                               |
| Panel is fully rebuilt each load, not incrementally                         | Rolling features and zero-filled cells depend on neighboring days. A late or amended crash changes`lag_7`, `roll_28`, `roll_91` and `lag_364` for up to a year of later rows in its cell. At about 200K rows a rebuild takes seconds, while an incremental version would need to recompute a trailing window anyway.                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Holidays flag both actual and observed dates                                | July 4 traffic happens on the 4th even when the day off is the 3rd.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |

---

## Files

| File                              | Role                                                                                                                                                                                                                                                     |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Get_Data.py`                   | Extract.`fetch(since=None)` pages the Socrata v3 API via POST, verifies the extract against the source's count, publish stamp and schema, and returns raw strings.                                                                                     |
| `Get_OHGO.py` | Extract and load for ODOT's OHGO API: appends one snapshot per run to `crashes.ohgo_snapshot`. |
| `ohgo_plan.md` | What we found about OHGO and the state crash data, and the plan for the views, dashboard and model. |
| `Load_to_GBQ.py`                | Load. Renames columns, forces STRING and`WRITE_TRUNCATE`s `crashes.stg_crash_person` (import only; loads run through `Run_Pipeline.py`).                                                                                                           |
| `Pipeline_Config.py`            | Validated project, dataset and location; rewrites`crashes.` in the SQL to the configured dataset; best-effort job time limit.                                                                                                                          |
| `Star_Schema_ETL.sql`           | Transform: DDL, cleaning view, staging validation, merges, fact load, checks, views, audit log, lease.                                                                                                                                                   |
| `ML_Crash_Panel.sql`            | ML panel: external feature tables, the ASSERT-gated panel build, and a report.                                                                                                                                                                           |
| `Build_ERD.py`                  | Draws the star schema from the DDL in Section 1 of `Star_Schema_ETL.sql` (`--scope all` adds staging and the ETL tables). Needs the dev requirements and a Graphviz install.                                                                         |
| `docs/ERD_*`                    | The generated diagrams: `.svg`, eralchemy's `.er`, and a mermaid `.md` GitHub renders. Rerun `Build_ERD.py` after changing the DDL.                                                                                                                     |
| `Run_Pipeline.py`               | Orchestration and CLI. Holds the lease, runs the SQL section by section, passes query parameters and records the outcome.                                                                                                                                |
| `tests/test_regressions.py`     | Offline tests (no credentials or network): extraction checks, staging schema, config and rendering, label grammar, CLI rules.`python -m unittest discover -s tests`                                                                                    |
| `tests/test_lock_safety.py`     | Offline tests for the writer lock: acquisition, outcome tracking, and the takeover attempts that must fail. Same runner.                                                                                                                                 |
| `tests/integration_bigquery.py` | End-to-end test on a throwaway clone of the dataset: 70 checks, about 35 minutes, needs credentials. Run command in its docstring.                                                                                                                       |
| `DEPLOY.md`                     | Step-by-step Cloud Run deployment: every command in order, each with a verification. The design behind it is in[Deployment](#deployment).                                                                                                                 |
| `OPERATIONS.md`                 | How the deployed pipeline behaves: what triggers it (Cloud Scheduler, not GitHub), what happens inside a run, the resource inventory, what is verified vs assumed, and the gotchas found while deploying it.                                             |
| `deploy/watchdog.sql`           | Daily health check (14:00 UTC) run as a BigQuery scheduled query. Four guards: a stuck lease, a stalled pipeline, a stale feed, and a feed that republishes without advancing. A tripped guard fails the run, and the failed run is what sends the mail. |
| `deploy/ohgo_views.sql` | The three views over `ohgo_snapshot`: current conditions, incidents, weather readings. Run by hand in the BigQuery console after a change. |
| `deploy/create_watchdog.py`     | Updates and reports on that scheduled query. It cannot*create* one owned by a person — that needs an OAuth consent flow only the BigQuery console runs — and a service-account-owned config can never send mail.                                     |
| `deploy/alert_job_failed.json`  | The Cloud Monitoring policy for a failed Cloud Run execution, kept as a file so the filter and aggregation are reviewable rather than buried in a console form.                                                                                          |
| `.github/workflows/deploy.yml`  | On push to`main` touching anything that reaches the image: offline suite, then build, push and point both jobs at the new digest, authenticating through Workload Identity Federation. **Live** — a non-docs push now changes production.       |
| `crash-panel-spec.md`           | Spec for the ML panel and the modeling plan (written as a pandas plan; the panel is built in BigQuery instead).                                                                                                                                          |
| `AUDIT.md`                      | Audits of the project (2026-09-19 and 2026-10-01) and what each one changed.                                                                                                                                                                             |
| `TODO.md`                       | Open tasks.                                                                                                                                                                                                                                              |
| `requirements.txt`              | Pinned direct runtime dependencies.                                                                                                                                                                                                                      |
| `constraints.txt`               | Every transitive package pinned to the tested versions; the image installs under it.                                                                                                                                                                     |
| `requirements-dev.txt`          | Runtime dependencies plus the ER-diagram tools for `Build_ERD.py`.                                                                                                                                                                                       |
| `Dockerfile`, `.dockerignore` | Batch image for the Cloud Run Job, base pinned by digest.                                                                                                                                                                                                |

The two SQL files are run section by section; what is in each one is the
[SQL section map](#sql-section-map) under [Architecture](#architecture).

---

## Operational notes

- **After changing the cleaning view** (or a derived column in Section 4),
  run `--full --reprocess`. The hash is built from raw values, so an ordinary
  load leaves unchanged crashes and existing dimension members on the old
  logic. Only `7iz8-ecuw` crashes are rewritten: the `rvmt-pkmq` history keeps
  the logic it was loaded with, since its feed is gone. The fact stays
  queryable throughout, since every rewrite happens inside one
  transaction. Rules that feed a natural key (age bands, location cleanup)
  create new members instead, and the old ones stay behind unused.
  The dimension updates commit before the fact transaction, so if a
  reprocess fails, rerun it.
- **After pulling a schema change,** run `--setup` once. Section 1 carries
  `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` migrations for existing tables,
  and Section 10 creates the lease table. A load against a dataset without
  `etl_lease` stops and says to run `--setup`.
- **Two loads can't run at once.** The second one stops with "Load … holds
  the ETL lease". That's expected if two runs overlap; rerun it later.
- **A stuck writer lock.** `etl_lease` is named for a lease, but ownership
  does not expire. `acquired_at` and `heartbeat_at` are diagnostic only.
  First stop the owning local process or terminate its Cloud Run execution,
  and disable any supervisor that could resume it. Only then inspect every
  BigQuery job named `etl_<holder>_…` (or carrying that `load_id` label), including
  control jobs, and confirm all are `DONE`. A missing job ID does not prove a
  delayed submission is safe while its process is alive. If submission status
  cannot be established, keep the lock and investigate; do not force takeover.
  Inspect the fact job and `etl_load_log` to determine whether it committed.
  When recovery is verified, clear exactly the recorded owner in the configured
  project and dataset, replacing the sample value below:

  ```sql
  UPDATE `your-project.crashes.etl_lease`
  SET holder = NULL, acquired_at = NULL, heartbeat_at = NULL, current_job_id = NULL
  WHERE lease_name = 'pipeline' AND holder = 'the-verified-stopped-load-id';
  ```

  Confirm exactly one row changed. Never use an unconditional unlock.

  Then finish the recovered load's audit row. A run whose outcome was never
  resolved deliberately wrote nothing to `etl_load_log`, so its row can sit at
  `fact_committed` forever and keep the no-recent-load alert quiet about a pipeline
  that is not actually current. Run `--delta` first: it rebuilds the panel and,
  if that owner's fact work had committed, changes no fact rows. Then close the
  old row by hand:

  ```sql
  UPDATE `your-project.crashes.etl_load_log`
  SET status = 'failed',
      error_message = 'owner lost before completion; recovered manually',
      finished_at = CURRENT_TIMESTAMP()
  WHERE load_id = 'the-verified-stopped-load-id' AND status = 'fact_committed';
  ```
- **What a failed load leaves behind.**

  - A failure before Section 5 commits changes nothing in the fact. Staging
    and any brand-new dimension members may have changed, which is harmless.
  - A confirmed failure after fact commit leaves the fact updated. The panel
    may be old or newly published depending on the failing stage. The log says
    `failed`, with `fact_committed_at` preserved.
  - An unknown server outcome deliberately skips failure-log mutation and keeps
    the writer lock. This prevents a failure MERGE racing the fact transaction's
    audit INSERT. The server may still commit successfully; inspect its job and
    audit row before recovery.

  The process exits non-zero. Once ownership is safely released, rerun: the
  watermark is read from the fact, and a rerun of a committed load is a
  no-op.
- **Mass deletions.** If a load stops with "would delete N crashes", check
  whether the city really removed them. The feed may have been truncated or
  republished partially, or it may have renamed its report numbers: on
  2026-12-08 every new-system number lost its `-N` suffix, so 3,805 crashes
  looked deleted and came back as new. To tell a rename from a loss, match
  the removed keys to staging on the numeric part of the report number.
  Rerun with `--allow-deletions` only if the deletions are real, or the same
  load adds every renamed crash back.
- **The panel's target column `crashes` has the same name as the dataset.**
  In a query that joins after scanning the panel, write
  `` `crashes.dim_date` `` in backticks. Otherwise BigQuery reads it as a field
  of the column.
- **The panel changes with every load.** For a reproducible training run,
  copy it first, e.g.
  `CREATE TABLE crashes.ml_crash_panel_20260910 COPY crashes.ml_crash_panel`.
- **There is no service-account key any more.** One used to sit in this
  OneDrive-synced folder; DEPLOY.md step 11 retired it, and local runs use
  your own application-default credentials. If `gcloud auth application-default login` has expired, a local run fails at
  `DefaultCredentialsError` rather than anything pipeline-shaped.
- **Testing.** Run `python -m unittest discover -s tests` after any change.
  The offline suite needs no credentials. Run `tests/integration_bigquery.py`
  before deploying a change to the SQL or the runner: it clones the dataset
  and exercises a real load, the lease, every staging check, the fact
  repairs, a rollback, a post-commit failure and `--reprocess`, then deletes
  the clone. Production is only read.
- **`FutureWarning` about `pandas-gbq`** is printed during the staging load.
  The BigQuery client says future versions will need `pandas-gbq` for
  DataFrame loads. It's harmless for now; add the package if a
  `google-cloud-bigquery` upgrade starts requiring it.

---

## Roadmap

In rough priority order, from `TODO.md` and the panel spec:

- [X] **Scheduled cloud refresh.** Running since 2026-10-02: `--delta`
  Mon–Sat and `--full` Sun, both 06:00 America/New_York, with a daily
  watchdog. Hardened since with a failed-execution alert, keyless auth and
  CI deploys through Workload Identity Federation; see
  [Deployment status](#status).
- [ ] Load `ml_cell_attributes` (OSM road miles, ODOT AADT, ACS) so exposure
  becomes a real rate denominator
- [ ] Load `ml_weather_daily` (NOAA, one station)
- [ ] Before training for forecasting, in the training code rather than the
  panel:
  - lag the features to the forecast issue time — the panel is event-time by
    design, and the binding constraint is the **publication** lag, measured at
    39 days on 2026-10-02 (the newest crash day stops dead at 2026-08-24 and a
    republish does not move it). Lag to roughly **t−40**, not the t−13 this
    plan carried, which wrongly added the publish cadence to the 3.7-day p99
    *reporting* lag — a quantity internal to one publication;
  - use forecast weather for the target week, not the observed weather the
    panel carries.
- [ ] `train.py`:
  - [ ] time-based split
  - [ ] negative binomial GLM baseline
  - [ ] LightGBM Poisson with a `log_exposure` offset
  - [ ] must beat the `roll_28` baseline on Poisson deviance
  - [ ] PAI on the test year
- [ ] Choose a user interface for ML predictions and crash analytics
- [ ] Later grains once neighborhood × day is validated: hex grid, sub-daily
  bins, road segments, severity modeling

---

## Links

- The dataset: [data.cincinnati-oh.gov/d/7iz8-ecuw](https://data.cincinnati-oh.gov/d/7iz8-ecuw) — Cincinnati Police Department Reported Traffic Crashes
- The retired dataset the history came from: `rvmt-pkmq` — Traffic Crash Reports (CPD), private since 2026-10-15
- The portal: [data.cincinnati-oh.gov](https://data.cincinnati-oh.gov/)
- Login / app token: [data.cincinnati-oh.gov/profile/edit/developer_settings](https://data.cincinnati-oh.gov/profile/edit/developer_settings)
- Pagination: [support.socrata.com/hc/en-us/articles/202949268-How-to-query-more-than-1000-rows-of-a-dataset](https://support.socrata.com/hc/en-us/articles/202949268-How-to-query-more-than-1000-rows-of-a-dataset)
