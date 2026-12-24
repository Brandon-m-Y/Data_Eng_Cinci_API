"""Append a snapshot of southwest Ohio road conditions from ODOT's OHGO API.

OHGO publishes only the current state: an incident disappears once it clears,
and there is no history to go back for. So each run appends one snapshot to
crashes.ohgo_snapshot, one row per item with the item as published in
`payload`, and the history is whatever the runs collected. ohgo_plan.md has
the findings behind this and what gets built on it.

Nothing else writes that table and nothing in it is replaced, so a snapshot
does not take the ETL lease. It must not: a daily load that found the lease
held would fail.

Run it with: python Run_Pipeline.py --ohgo
"""

import os
from datetime import datetime, timezone

import requests
from google.cloud import bigquery
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from Pipeline_Config import JOB_TIMEOUT_MINUTES

ENDPOINT = 'https://publicapi.ohgo.com/api/v1/'
TABLE = 'ohgo_snapshot'

# Butler, Warren, Clermont, Hamilton, Preble, Montgomery and beyond. OHGO's
# 'cincinnati' region returned only one of Butler's three weather stations.
REGION = 'sw-ohio'

# Resource -> filters beyond the region.
# shortcut: closure and detour polylines are left out of construction, drop
# exclude-work-zone when a map needs to draw them.
RESOURCES = {
    'incidents': {},
    'construction': {'exclude-work-zone': 'true'},
    'dangerous-slowdowns': {},
    'travel-delays': {},
    'weather-sensor-sites': {},
}

SCHEMA = [
    bigquery.SchemaField('fetched_at', 'TIMESTAMP', 'REQUIRED'),   # one value per run
    bigquery.SchemaField('resource', 'STRING', 'REQUIRED'),
    bigquery.SchemaField('id', 'STRING', 'REQUIRED'),              # unique within a resource
    bigquery.SchemaField('last_updated', 'STRING'),                # OHGO's own stamp, as published
    bigquery.SchemaField('payload', 'JSON', 'REQUIRED'),
]


def fetch():
    """Return one row per item OHGO currently publishes for the region."""
    rows = []
    fetched_at = datetime.now(timezone.utc).isoformat()
    with requests.Session() as session:
        # In the header, not the URL: failed-request errors print the URL
        session.headers['Authorization'] = f"APIKEY {os.environ['OHGO_API_KEY']}"
        session.mount('https://', HTTPAdapter(max_retries=Retry(
            total=2, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504),
            raise_on_status=False)))
        for resource, filters in RESOURCES.items():
            response = session.get(ENDPOINT + resource, timeout=(30, 60), params={
                'region': REGION, 'page-all': 'true', **filters})
            response.raise_for_status()
            body = response.json()
            # A filter OHGO rejects is reported here and not applied, so a
            # rejected region would return all of Ohio
            if body.get('rejectedFilters'):
                raise ValueError(f"OHGO rejected {resource} filters: {body['rejectedFilters']}")
            items = body['results']
            if len(items) != body['totalResultCount']:
                raise ValueError(f"OHGO {resource}: received {len(items)} of "
                                 f"{body['totalResultCount']} items")
            print(f'  {resource}: {len(items):,}')
            rows += [{'fetched_at': fetched_at, 'resource': resource, 'id': item['id'],
                      'last_updated': body.get('lastUpdated'), 'payload': item}
                     for item in items]
    if not rows:
        # Quiet roads still have construction and weather stations
        raise ValueError('OHGO returned nothing for any resource; refusing an empty snapshot')
    return rows


def snapshot(client, config):
    """Fetch every resource, then append them in one job: a run lands whole or not at all."""
    rows = fetch()
    table = config.table(TABLE)
    client.load_table_from_json(rows, table, job_config=bigquery.LoadJobConfig(
        schema=SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,   # creates the table on first run
        time_partitioning=bigquery.TimePartitioning(field='fetched_at'),
        clustering_fields=['resource', 'id'],
        job_timeout_ms=JOB_TIMEOUT_MINUTES * 60 * 1000,
    )).result()
    print(f'Appended {len(rows):,} rows to {table}.')
