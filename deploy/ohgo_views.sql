-- Chart-ready views over crashes.ohgo_snapshot. ohgo_plan.md has the findings
-- behind them.
--
-- Run the whole file in the BigQuery console after changing it. Views hold no
-- data, so rerunning is safe. Like watchdog.sql it is not passed through
-- Pipeline_Config.render(): edit the dataset name here if GCP_DATASET changes.
--
-- Numbers are read with LAX_FLOAT64 because FLOAT64 fails the whole query on
-- one null or quoted value. Timestamps are UTC.

-- What is on the roads now: the newest snapshot. fetched_at is the "last
-- updated" time. Empty if nothing was collected in the last day.
CREATE OR REPLACE VIEW crashes.vw_ohgo_current AS
SELECT resource, id, fetched_at,
  JSON_VALUE(payload.location) AS location, JSON_VALUE(payload.description) AS description,
  JSON_VALUE(payload.category) AS category, JSON_VALUE(payload.routeName) AS route,
  COALESCE(JSON_VALUE(payload.roadStatus), JSON_VALUE(payload.status)) AS road_status,
  LAX_FLOAT64(payload.currentMPH) AS current_mph, LAX_FLOAT64(payload.normalMPH) AS normal_mph,
  LAX_FLOAT64(payload.latitude) AS latitude, LAX_FLOAT64(payload.longitude) AS longitude
FROM crashes.ohgo_snapshot
WHERE fetched_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
QUALIFY fetched_at = MAX(fetched_at) OVER ();

-- One row per incident, described as last seen. One crash can be two
-- incidents, one per direction. Seen in a single snapshot, first_seen equals
-- last_seen: it lasted under two collection intervals, not zero minutes.
-- shortcut: ids may repeat yearly, so an incident open across New Year is two
-- rows. Join them on id if that ever matters.
CREATE OR REPLACE VIEW crashes.vw_ohgo_incident AS
SELECT id, year, first_seen, last_seen,
  JSON_VALUE(latest.location) AS location, JSON_VALUE(latest.description) AS description,
  JSON_VALUE(latest.category) AS category, JSON_VALUE(latest.routeName) AS route,
  JSON_VALUE(latest.roadStatus) AS road_status,
  LAX_FLOAT64(latest.latitude) AS latitude, LAX_FLOAT64(latest.longitude) AS longitude
FROM (
  SELECT id, EXTRACT(YEAR FROM fetched_at AT TIME ZONE 'America/New_York') AS year,
    MIN(fetched_at) AS first_seen, MAX(fetched_at) AS last_seen,
    ANY_VALUE(payload HAVING MAX fetched_at) AS latest
  FROM crashes.ohgo_snapshot
  WHERE resource = 'incidents'
  GROUP BY id, year
);

-- One row per station reading. Missing readings arrive as fake numbers (-1,
-- -148, -9999999) and a sensor has reported 186.8 F pavement in December, so
-- anything outside a possible range becomes NULL. Sensor times are Ohio local.
CREATE OR REPLACE VIEW crashes.vw_ohgo_weather AS
SELECT DISTINCT id AS station_id, JSON_VALUE(payload.location) AS station,
  LAX_FLOAT64(payload.latitude) AS latitude, LAX_FLOAT64(payload.longitude) AS longitude,
  TIMESTAMP(SAFE_CAST(JSON_VALUE(air.lastUpdate) AS DATETIME), 'America/New_York') AS read_at,
  IF(LAX_FLOAT64(air.airTemperature) BETWEEN -60 AND 130,
     LAX_FLOAT64(air.airTemperature), NULL) AS air_f,
  JSON_VALUE(air.precipitation) AS precipitation,
  IF(LAX_FLOAT64(air.visibility) >= 0, LAX_FLOAT64(air.visibility), NULL) AS visibility_mi,
  IF(LAX_FLOAT64(payload.surfaceSensors[0].surfaceTemperature) BETWEEN -60 AND 160,
     LAX_FLOAT64(payload.surfaceSensors[0].surfaceTemperature), NULL) AS pavement_f,
  JSON_VALUE(payload.surfaceSensors[0].status) AS pavement_status
FROM crashes.ohgo_snapshot, UNNEST(JSON_QUERY_ARRAY(payload.atmosphericSensors)) AS air
WHERE resource = 'weather-sensor-sites';

-- A chart that counts rows is only right while these hold.
ASSERT NOT EXISTS (
  SELECT 1 FROM crashes.vw_ohgo_current GROUP BY resource, id HAVING COUNT(*) > 1
) AS 'vw_ohgo_current has more than one row for an item';
ASSERT NOT EXISTS (
  SELECT 1 FROM crashes.vw_ohgo_incident GROUP BY id, year HAVING COUNT(*) > 1
) AS 'vw_ohgo_incident has more than one row for an incident';
ASSERT NOT EXISTS (
  SELECT 1 FROM crashes.vw_ohgo_weather GROUP BY station_id, read_at HAVING COUNT(*) > 1
) AS 'vw_ohgo_weather has more than one row for a station reading';
