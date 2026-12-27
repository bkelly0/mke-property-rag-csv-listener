# MPROP Data Ingestion Listener

This service automates MPROP property data ingestion into Google BigQuery.

When a CSV file is uploaded to a Google Cloud Storage bucket, an Eventarc event invokes this Cloud Run service. The service uses the uploaded filename to determine the destination table, then loads the CSV data into the `mke_rag_demo` BigQuery dataset using the schema already defined on that table.

# Related Repos

Terraform
https://github.com/bkelly0/gcp-mke-rag-terraform

CSV Ingestion Service
https://github.com/bkelly0/mke-property-rag-csv-listener

PDF Vector Embedding Ingestion Service
https://github.com/bkelly0/mke-demo-rag-event-handler

Property Geocoding Service
https://github.com/bkelly0/mke-property-rag-geocode

## Ingestion flow

1. A CSV file is uploaded to Google Cloud Storage.
2. Eventarc sends the finalized-object event to the Cloud Run service.
3. The service derives the BigQuery table name from the CSV filename.
4. BigQuery loads the CSV into `mke_rag_demo`, using the target table's schema.
5. Most tables are replaced by the newly uploaded data. `mprop_master.csv` is instead merged on `taxkey` and `yr_assmt`.
6. After `mprop_master.csv` is merged, the service publishes a notification to Pub/Sub for downstream RAG processing.

Files named `parcel-tax-mprop-YYYY.csv` are loaded into a temporary staging table
and merged into `parcel_tax_mprop` on `Assessment_Year` and `Taxkey`. The year
comes from the filename. Before loading, the service checks the complete CSV
header against the current format (as in 2024 and 2025) or the legacy format
(as in 2022 and 2023), in destination schema order. Unknown or reordered headers
are rejected. Legacy abbreviated headers are mapped to the current columns;
`Unit`, `NumberOfBuildings`, `BuildingOldestYear`, and `BuildingNewestYear`
are null for legacy files, including when updating existing rows. The final
`SHAPE`/`Shape` and `GDB_GEOMATTR_DATA` fields are ignored. Literal `NULL`
values are treated as null, and
quoted fields may contain newlines. Timestamps may use either ISO format or
`MM/DD/YYYY`. The destination's
`FK_Zoning` column must be `STRING` to preserve zoning codes such as `IL1`.
Empty or whitespace-only values in non-string columns are merged as null,
including overwriting existing values. String values are preserved. Time-only
timestamp fragments such as `51:00.0` are also merged as null; the service logs
a warning for these fragments with the number of
affected values per column; other invalid timestamp values still fail the load.
Integer fields accept decimal representations with only zeros after the decimal
point (for example, `5180.00000000`); fractional or out-of-range values fail.
Geometry-only records with a hexadecimal `OBJECTID` and no other parcel fields
are skipped and logged; the returned row count excludes them.

For example:

```text
gs://bucket-name/mprop_master.csv
    -> mke_rag_demo.mprop_master
```

## Endpoints

- `GET /` returns a health-check response.
- `POST /` handles Cloud Storage finalization events.

## Configuration

- `PROJECT_ID`: Google Cloud project ID. If omitted, the project is read from the BigQuery client.
- `TOPIC_ID`: Pub/Sub topic used after `mprop_master.csv` ingestion. Defaults to `mke-rag-data-ingested`.
- `LOCK_BUCKET`: Required Cloud Storage bucket for event lock objects. Set the
  Cloud Build substitution `_LOCK_BUCKET` to this bucket's name. The Cloud Run
  service account needs permission to create, read, update, and delete objects
  in it. Use a bucket that does not trigger this listener.

The Cloud Run service account also needs permission to read source CSV objects
so it can validate parcel headers before starting a BigQuery load.

The listener atomically creates a lock per source bucket, object name, and
generation. Completed locks are retained under `event-locks/` to skip duplicate
deliveries; concurrent deliveries receive a retryable response. A processing
failure removes its lock for retry. If the process terminates unexpectedly, or
cannot record completion, a `processing` lock may remain and require manual
investigation and removal. Retain completed locks for at least the event retry
period; deleting them permits those events to run again. A failure after a
BigQuery or Pub/Sub operation has succeeded can still cause that operation to
be repeated on retry.

## Development

Install dependencies:

```bash
pip install -r requirements.txt
```

Run the tests:

```bash
python -m pytest -q tests/test_main.py
```

## Deployment

Cloud Build builds the Docker image, pushes it to Artifact Registry, and deploys the service to Cloud Run. The build and deployment configuration is defined in `cloudbuild.yaml`.
