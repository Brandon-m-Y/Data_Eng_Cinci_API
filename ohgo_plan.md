# OHGO plan: live road data for southwest Ohio

What we learned about ODOT's OHGO API, what is built, and what comes next.
Everything measured here was measured on 2026-12-23 unless it says otherwise.

## Where it stands

| Phase | What | Status |
|---|---|---|
| 0 | Collector: `python Run_Pipeline.py --ohgo` | **Built.** First snapshot (106 rows) saved 2026-12-23 |
| 1 | Run it every 15 minutes in Google Cloud | **Live** since 2026-12-23 (job `crash-etl-ohgo`, trigger `crash-etl-ohgo-15min`) |
| 2 | Views that turn snapshots into chart-ready tables | Next. SQL written and tested below, not created |
| 3 | State crash data for Butler, Warren, Clermont and Hamilton | Tested, not loaded |
| 4 | A screen to see it on | Not started; decide after a week of data |
| 5 | Features for the crash model | Needs months of data |

**The goal:** live conditions first, while the same snapshots build up the
history the model needs later. OHGO keeps no history, so any time we are not
collecting is lost for good. That is why phase 1 came before everything else.

## What we found

### OHGO (live)

- Free with a key. ODOT calls the data public domain, but it can change limits
  or end access without notice.
- One snapshot is 5 requests, about 480 a day at 15 minutes. The terms give 25
  *per second* as an example limit.
- We use the `sw-ohio` region. It covers Butler, Warren, Clermont, Hamilton,
  Preble and Montgomery, but also counties as far out as Shelby and Scioto, so
  charts should filter by location. The `cincinnati` region missed two of
  Butler's three weather stations.

| Resource | Rows in the first snapshot | Useful for |
|---|---:|---|
| `incidents` | 0 (5 statewide, all labeled `Crash`) | Live crashes and closures |
| `construction` | 75 | Work zones, with start and end dates; includes city streets |
| `weather-sensor-sites` | 31 | Air and pavement temperature, precipitation |
| `dangerous-slowdowns` | 0 statewide | Unknown until we see a rush hour |
| `travel-delays` | 0 statewide | Unknown until we see a rush hour |

Traps in the data:

- **One crash can be two incidents**, one per direction. Count carefully.
- **Incidents have no start time.** We know when we first and last saw one, so
  durations are only as fine as the schedule.
- **Incident ids look like month, day and a counter**, so they may repeat each
  year. Group by id *and* year.
- **Missing readings are fake numbers**, `-1` or `-9999999`. Only 11 of 31
  stations gave a usable pavement temperature.
- **Two clocks:** OHGO's own stamp is UTC. Sensor times are Ohio local time with
  no label.

### State crash data (history)

The current police feed covers Cincinnati only. The state publishes the rest.

| County | 2021 | 2022 | 2023 | 2024 | 2025 |
|---|---:|---:|---:|---:|---:|
| Hamilton (includes Cincinnati) | 29,399 | 28,517 | 27,552 | 28,494 | 28,990 |
| Butler | 8,191 | 8,062 | 7,868 | 8,170 | 8,295 |
| Warren | 4,645 | 4,523 | 4,492 | 4,705 | 5,247 |
| Clermont | 4,571 | 4,509 | 4,452 | 4,248 | 4,674 |

| Source | Gives | Limit |
|---|---|---|
| [ODOT crash map service](https://tims.dot.state.oh.us/ags/rest/services/Safety) | Location, severity, crash type, road class, lanes; downloads automatically | One layer per year, no 2026 yet, **no exact date** (month, weekday, hour) |
| [State crash request form](https://ohtrafficdata.dps.ohio.gov/CrashStatistics/Home) | Five years plus the current year, as CSV | Manual: captcha and an emailed link. Columns not seen yet |

**It joins to the Cincinnati crashes.** Matching 2025 on month, weekday, hour
and distance (within 500 m):

- 11,534 of 15,120 crashes (76%) matched one-to-one.
- The two sources agreed on whether anyone was hurt in 99.9% of those, and
  injury was not used to match. Matching on a deliberately wrong hour found a
  partner for only 4.7%.
- 5,416 of the matched crashes have no road class here. The state has one for
  5,344 of them.

Northern Kentucky is out for now: OHGO is Ohio only, and we found no public
Kentucky crash download.

## How the data fits together

Sources stay in their own tables. Views join them. Nothing new writes to
`fact_crash_person`: its older history came from a feed that no longer exists.

```mermaid
flowchart LR
  A[OHGO API] -->|every 15 min| B[ohgo_snapshot]
  C[ODOT crash layers] -->|yearly| D[state_crash]
  E[Cincinnati police feed] -->|daily, already running| F[fact_crash_person]
  B --> G[vw_ohgo_current]
  B --> H[vw_ohgo_incident]
  B --> I[vw_ohgo_weather]
  D --> J[vw_crash_enriched]
  F --> J
  B --> J
  G --> K[Live map]
  H --> L[Trends]
  I --> L
  J --> M[Crash context]
```

`ohgo_snapshot` has one row per item per run: `fetched_at`, `resource`, `id`,
`last_updated` and `payload` (the item exactly as published, as JSON). It is
partitioned by day. One snapshot is about 60 KB, or roughly 2 GB a year at 15
minutes.

## Phase 1: collect on a schedule

Done 2026-12-23; these are the commands that set it up, kept for a rebuild. The
variables are the ones set in [DEPLOY.md](DEPLOY.md). Every push to `main` that
rebuilds the image now updates this job too.

Store the key (same method as DEPLOY.md step 3, so no stray newline gets in):

```powershell
$key = ((Get-Content .env | Select-String '^OHGO_API_KEY=') -replace '^OHGO_API_KEY=','').Trim()
[IO.File]::WriteAllText("$env:TEMP\ohgo.txt", $key)
gcloud secrets create ohgo-api-key --data-file="$env:TEMP\ohgo.txt" --replication-policy=automatic
Remove-Item "$env:TEMP\ohgo.txt"
gcloud secrets add-iam-policy-binding ohgo-api-key --member="serviceAccount:$RUNTIME_SA" --role="roles/secretmanager.secretAccessor"
```

Create the job on the image the crash loads already use, and run it once:

```powershell
$DIGEST = (gcloud run jobs describe crash-etl-delta --region=$REGION --format="value(spec.template.spec.template.spec.containers[0].image)")
gcloud run jobs create crash-etl-ohgo --image=$DIGEST --region=$REGION --service-account=$RUNTIME_SA --args=--ohgo --memory=512Mi --cpu=1 --task-timeout=5m --max-retries=1 --set-env-vars="GCP_PROJECT_ID=$PROJECT,GCP_DATASET=crashes,GCP_LOCATION=$REGION" --set-secrets="OHGO_API_KEY=ohgo-api-key:latest"
gcloud run jobs execute crash-etl-ohgo --region=$REGION --wait
```

Only once that succeeds, schedule it:

```powershell
gcloud run jobs add-iam-policy-binding crash-etl-ohgo --region=$REGION --member="serviceAccount:$SCHEDULER_SA" --role="roles/run.invoker"
gcloud scheduler jobs create http crash-etl-ohgo-15min --location=$REGION --schedule="*/15 * * * *" --time-zone="America/New_York" --uri="https://run.googleapis.com/v2/projects/$PROJECT/locations/$REGION/jobs/crash-etl-ohgo:run" --http-method=POST --oauth-service-account-email=$SCHEDULER_SA
```

**Verify:** an hour later there should be about four new snapshots:

```sql
SELECT fetched_at, COUNT(*) AS items FROM crashes.ohgo_snapshot GROUP BY 1 ORDER BY 1 DESC LIMIT 5
```

**Stop it:** `gcloud scheduler jobs pause crash-etl-ohgo-15min --location=$REGION`

- **Cost:** inside the free tier. Cloud Run bills each run at least a minute, so
  15 minutes uses about 179,000 of the 240,000 free vCPU-seconds a month. Every
  10 minutes would go over. This is the third and last free scheduler trigger.
- **Alerts:** the existing failure alert covers every Cloud Run job, so it will
  mail about this one too. Its advice to check the writer lease does not apply:
  this job never takes it.
- **Gap to close:** nothing notices if the schedule silently stops. Add a guard
  to `deploy/watchdog.sql`.

## Phase 2: views

All three queries ran against the first snapshot. The incident one has had no
rows to work on yet, so check it again once an incident is captured.

```sql
-- What is on the roads now: the newest snapshot
CREATE OR REPLACE VIEW crashes.vw_ohgo_current AS
SELECT resource, id, fetched_at,
  JSON_VALUE(payload.location) AS location, JSON_VALUE(payload.description) AS description,
  JSON_VALUE(payload.category) AS category, JSON_VALUE(payload.routeName) AS route,
  COALESCE(JSON_VALUE(payload.roadStatus), JSON_VALUE(payload.status)) AS road_status,
  FLOAT64(payload.latitude) AS latitude, FLOAT64(payload.longitude) AS longitude
FROM crashes.ohgo_snapshot
WHERE fetched_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
QUALIFY fetched_at = MAX(fetched_at) OVER ();

-- One row per incident, with how long we saw it
CREATE OR REPLACE VIEW crashes.vw_ohgo_incident AS
SELECT id, EXTRACT(YEAR FROM fetched_at) AS year,
  MIN(fetched_at) AS first_seen, MAX(fetched_at) AS last_seen,
  ANY_VALUE(payload HAVING MAX fetched_at) AS latest
FROM crashes.ohgo_snapshot
WHERE resource = 'incidents'
GROUP BY id, year;

-- One row per station reading, fake numbers removed, times in UTC
CREATE OR REPLACE VIEW crashes.vw_ohgo_weather AS
SELECT DISTINCT id AS station_id, JSON_VALUE(payload.location) AS station,
  FLOAT64(payload.latitude) AS latitude, FLOAT64(payload.longitude) AS longitude,
  TIMESTAMP(SAFE_CAST(JSON_VALUE(air.lastUpdate) AS DATETIME), 'America/New_York') AS read_at,
  IF(FLOAT64(air.airTemperature) > -100, FLOAT64(air.airTemperature), NULL) AS air_f,
  JSON_VALUE(air.precipitation) AS precipitation,
  IF(FLOAT64(air.visibility) >= 0, FLOAT64(air.visibility), NULL) AS visibility_mi,
  IF(FLOAT64(payload.surfaceSensors[0].surfaceTemperature) > -100,
     FLOAT64(payload.surfaceSensors[0].surfaceTemperature), NULL) AS pavement_f,
  JSON_VALUE(payload.surfaceSensors[0].status) AS pavement_status
FROM crashes.ohgo_snapshot, UNNEST(JSON_QUERY_ARRAY(payload.atmosphericSensors)) AS air
WHERE resource = 'weather-sensor-sites';
```

## Phase 3: state crashes and the enriched view

1. **Load ODOT's 2021 to 2025 layers into `state_crash`**, one row per crash,
   for the four counties. Do this before ODOT publishes 2026: only five years
   are listed, 2020 is already gone, and 2021 is probably next.
2. **Request one Butler County CSV** from the state form and check whether it
   has exact dates. The model works by day, so this decides whether it can ever
   cover other counties.
3. **Build `vw_crash_enriched`**: each Cincinnati crash plus the state's road
   class and lane count (the match above), the nearest OHGO weather reading, and
   whether an active work zone was close by.

Rules:

- **Do not count Cincinnati twice.** The state's Hamilton County rows should
  include it. Use the police feed for the city and state data elsewhere.
- **Keep precise locations away from people.** The city blurs coordinates on
  purpose. Bring over road class and lanes, not the state's coordinates.
- **A match is an estimate.** Show the match rate beside anything built on it.

The state's 2026 layer isn't out, so road class for crashes from the new police
system (since 2026-08-25) has to wait for it.

## Phase 4: the screen

Start with a **Looker Studio** dashboard. It reads BigQuery directly and needs
no code, so it is the cheapest way to learn which charts matter. Build a
**public map page** only once we know. That page should load a small file our
job exports, never OHGO itself, which keeps the key private and our usage flat
however many people visit.

| Visual | Reads from | Ready when |
|---|---|---|
| Live map: incidents, work zones, stations | `vw_ohgo_current` | Phase 2 |
| Pavement temperature and rain by station | `vw_ohgo_weather` | Phase 2, a few days of data |
| Incidents by hour and weekday, time to clear | `vw_ohgo_incident` | Phase 2, a few weeks of data |
| Crashes by county, year and severity | `state_crash` | Phase 3 |
| Crashes by road class | `vw_crash_enriched` | Phase 3 |
| Crashes near work zones | `vw_crash_enriched` | Phase 3 |

The work-zone join already runs: 942 of 7,782 Cincinnati crashes since
2026-06-01 fell within 500 m of a listed work zone's marker, during its
scheduled dates. That says "nearby", not "caused by", and it undercounts,
because work zones that ended before we started collecting are not in our data.

Every live view needs two things: a "last updated" time, and a sensible look
when there are no incidents, which will be common.

## Phase 5: the model

- **Weather comes from NOAA first.** It goes back to 2016 and has a table
  waiting (`ml_weather_daily`). OHGO weather starts in December 2026.
- **OHGO features are optional extras.** The panel trains on data before 2024,
  so OHGO columns would be empty for all of it. Revisit after a year of data,
  and never let a prediction depend on ODOT keeping our access open.
- **Other counties need their own areas.** The model uses Cincinnati
  neighborhoods, and the pipeline treats coordinates outside Hamilton County as
  errors. Townships or census tracts are the likely replacement.

## Decisions still open

- Is the dashboard private, or something to show publicly?
- After a week of data: are slowdowns and delays ever populated? If not, drop
  them.
- After the Butler CSV: does the crash model grow past Cincinnati?
