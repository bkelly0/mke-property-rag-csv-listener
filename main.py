import csv
import hashlib
import json
import logging
import os
import re
import uuid
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from google.api_core.exceptions import PreconditionFailed
from google.cloud import bigquery
from google.cloud import pubsub_v1
from google.cloud import storage
from google.cloud.logging_v2.handlers import StructuredLogHandler

PROJECT_ID = os.environ.get("PROJECT_ID", None)
TOPIC_ID = os.environ.get("TOPIC_ID", "mke-rag-data-ingested")
LOCK_BUCKET = os.environ.get("LOCK_BUCKET")

MERGE_CONFIG = {
    "mprop_master": {
        "match_columns": ("taxkey", "yr_assmt"),
        "update_columns": None,
    },
    "parcel_tax_mprop": {
        "match_columns": ("Assessment_Year", "Taxkey"),
        "update_columns": None,
    },
}

LEGACY_PARCEL_COLUMNS = {
    "OBJECTID": "OBJECTID_1",
    "ObjectId_1": "ObjectId",
    "FK_Historical": "FK_Histori",
    "CondoUnitType": "CondoUnitT",
    "UpdatedDate": "UpdatedDat",
    "ActivatedDate": "ActivatedD",
    "InactiveFlag": "InactiveFl",
    "DistrictName": "DistrictNa",
    "Neighborhood": "Neighborho",
    "StreetNumber": "StreetNumb",
    "AlternateStreetNumber": "AlternateS",
    "StreetNumberSuffix": "StreetNu_1",
    "StreetDirection": "StreetDire",
    "PropertyStatus": "PropertySt",
    "PrimaryJurisdiction": "PrimaryJur",
    "PreviousYearPropertyStatus": "PreviousYe",
    "PreviousYearExemptionType": "Previous_1",
    "CurrentYearExemptionType": "CurrentYea",
    "TotalLandValue": "TotalLandV",
    "TotalYardItemValue": "TotalYardI",
    "TotalAssessedValue": "AssessValu",
    "TotalLandExemptValue": "TotalLandE",
    "TotalYardItemExemptValue": "TotalYar_1",
    "TotalAssessedExemptValue": "AssessExem",
    "PrevNonExemptClass": "PrevNonExe",
    "PreviousExemptAccountType": "PreviousEx",
    "TotalPrevNonExemptLandValue": "TotalPrevN",
    "TotalPrevNonExemptYardValue": "TotalPre_1",
    "TotaPrevNonExemptValue": "TotaPrevNo",
    "TotalPrevLandExemptValue": "TotalPrevL",
    "TotalPrevYardExemptValue": "TotalPrevY",
    "TotalPrevExemptValue": "TotalPrevE",
    "AsmtChangeDate": "AsmtChange",
    "AsmtChangeReason": "AsmtChan_1",
    "OwnerBillingAddress": "OwnerBilli",
    "OwnerZipCode": "OwnerZipCo",
    "OwnerNameChangeDate": "OwnerNameC",
    "BuildingType": "BuildingTy",
    "CommercialUnits": "Commercial",
    "ResidentialUnits": "Residentia",
    "NumberOfFireplaces": "NumberOfFi",
    "PercentAirConditioned": "PercentAir",
    "NumberOfFullBaths": "NumberOfFu",
    "NumberOfHalfBaths": "NumberOfHa",
    "NumberOfRooms": "NumberOfRo",
    "NumberOfBedrooms": "NumberOfBe",
    "ParkingType": "ParkingTyp",
    "CalculatedTotalAC": "Calculated",
    "CalculatedTotalSF": "Calculat_1",
    "LegalDescription": "LegalDescr",
    "IsOwnerOccupied": "IsOwnerOcc",
    "ParcelActivatedDate": "ParcelActi",
}
LEGACY_PARCEL_MISSING_COLUMNS = frozenset({
    "Unit", "NumberOfBuildings", "BuildingOldestYear", "BuildingNewestYear",
})


def get_project_id() -> str:
    if PROJECT_ID:
        return PROJECT_ID
    return get_bq_client().project


# Cache the client after the first ingestion request to reuse it across requests.
bq_client: Optional[bigquery.Client] = None
app = FastAPI()


def build_logger() -> logging.Logger:
    logger = logging.getLogger("rag-event-handler")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if not logger.handlers:
        # Structured JSON to stdout; Cloud Run/GCP ingests this automatically.
        handler = StructuredLogHandler()
        logger.addHandler(handler)

    return logger


logger = build_logger()


def get_bq_client() -> bigquery.Client:
    global bq_client
    if bq_client is None:
        bq_client = bigquery.Client()
    return bq_client


def read_gcs_csv_header(bucket: str, file_name: str) -> list[str]:
    blob = storage.Client().bucket(bucket).blob(file_name)
    with blob.open("rt", chunk_size=256 * 1024, encoding="utf-8-sig", newline="") as stream:
        return next(csv.reader(stream), [])


def parcel_load_schema(bucket: str, file_name: str, schema) -> tuple[list, frozenset[str]]:
    header = read_gcs_csv_header(bucket, file_name)
    fields = [field for field in schema if field.name != "Assessment_Year"]
    modern_header = [field.name for field in fields] + ["SHAPE", "GDB_GEOMATTR_DATA"]
    legacy_fields = [field for field in fields if field.name not in LEGACY_PARCEL_MISSING_COLUMNS]
    legacy_header = [
        LEGACY_PARCEL_COLUMNS.get(field.name, field.name) for field in legacy_fields
    ] + ["Shape", "GDB_GEOMATTR_DATA"]

    if header == modern_header:
        selected_fields = fields
        missing_columns = frozenset()
        logger.info(f"Detected current parcel CSV format for gs://{bucket}/{file_name}")
    elif (
        LEGACY_PARCEL_MISSING_COLUMNS.issubset({field.name for field in fields})
        and header == legacy_header
    ):
        selected_fields = legacy_fields
        missing_columns = LEGACY_PARCEL_MISSING_COLUMNS
        logger.info(f"Detected legacy parcel CSV format for gs://{bucket}/{file_name}")
    else:
        raise ValueError(
            f"Unsupported parcel CSV header in gs://{bucket}/{file_name}; "
            "expected the current or legacy columns in destination schema order"
        )

    return [bigquery.SchemaField(field.name, "STRING") for field in selected_fields], missing_columns


def load_gcs_file_into_bigquery(bucket: str, file_name: str) -> tuple[int, str]:
    client = get_bq_client()
    uri = f"gs://{bucket}/{file_name}"

    logger.info(f"Eventarc triggered by new file: {uri}")

    # Use filename as table name.
    raw_filename = file_name.split("/")[-1]
    table_name = re.sub(r"\.[^.]+$", "", raw_filename)
    parcel_match = re.fullmatch(r"parcel-tax-mprop-([0-9]{4})", table_name)
    assessment_year = parcel_match.group(1) if parcel_match else None
    if assessment_year is not None:
        table_name = "parcel_tax_mprop"

    project_id = client.project
    dataset_id = "mke_rag_demo"
    table_id = f"{project_id}.{dataset_id}.{table_name}"
    staging_table_id = None

    try:
        logger.info(f"Fetching active infrastructure schema for target table: {table_id}")
        target_table = client.get_table(table_id)
        schema = target_table.schema

        merge_config = (
            None if table_name == "parcel_tax_mprop" and assessment_year is None
            else MERGE_CONFIG.get(table_name)
        )
        destination_table_id = table_id

        if assessment_year is not None:
            fields = {field.name: field for field in schema}
            for name in ("Assessment_Year", "Taxkey", "FK_Zoning"):
                if name not in fields or fields[name].field_type != "STRING":
                    raise ValueError(f"{table_id} must have a STRING column named {name}")
            load_schema, missing_columns = parcel_load_schema(bucket, file_name, schema)
        else:
            load_schema = schema
            missing_columns = frozenset()

        if merge_config:
            staging_table_id = (
                f"{project_id}.{dataset_id}.{table_name}__staging_{uuid.uuid4().hex}"
            )
            destination_table_id = staging_table_id

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE_DATA,
            schema=load_schema,
            autodetect=False,
        )
        if assessment_year is not None:
            job_config.ignore_unknown_values = True
            job_config.allow_quoted_newlines = True
            job_config.null_marker = "NULL"

        logger.info(f"Loading data from {uri} into {destination_table_id}...")
        load_job = client.load_table_from_uri(uri, destination_table_id, job_config=job_config)
        load_job.result()

        output_rows = load_job.output_rows

        if merge_config and staging_table_id:
            match_columns = merge_config["match_columns"]
            missing_match_columns = [
                column for column in match_columns
                if column not in {field.name for field in schema}
            ]
            if missing_match_columns:
                raise ValueError(
                    f"Merge columns missing from {table_name} schema: {', '.join(missing_match_columns)}"
                )

            if assessment_year is not None:
                staged_schema = [field for field in schema if field.name not in missing_columns]
                output_rows -= report_parcel_issues(client, staging_table_id, staged_schema, uri)

            merge_sql = build_merge_sql(
                table_id, staging_table_id, schema, match_columns,
                parcel_tax=assessment_year is not None,
                missing_columns=missing_columns,
            )
            logger.info(f"Merging staged data into {table_id}...")
            if assessment_year is not None:
                query_config = bigquery.QueryJobConfig(query_parameters=[
                    bigquery.ScalarQueryParameter("assessment_year", "STRING", assessment_year)
                ])
                merge_job = client.query(merge_sql, job_config=query_config)
            else:
                merge_job = client.query(merge_sql)
            merge_job.result()
            logger.info(f"Successfully merged {output_rows} rows into {table_id}!")

            client.delete_table(staging_table_id, not_found_ok=True)
            staging_table_id = None
        else:
            logger.info(f"Successfully loaded {output_rows} rows into {table_id}!")

        return output_rows, table_name

    except Exception as error:
        logger.error(f"Error executing pipeline for {file_name}: {error}")
        raise

    finally:
        if staging_table_id:
            client.delete_table(staging_table_id, not_found_ok=True)


@app.get("/")
def health_check() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/")
async def gcs_to_bigquery_trigger(request: Request) -> dict[str, int | str]:
    # Handle an Eventarc GCS storage.objects.v1.finalized CloudEvent.
    try:
        data = await request.json()
        bucket = data["bucket"]
        file_name = data["name"]
        generation = data["generation"]
        if not isinstance(bucket, str) or not bucket or not isinstance(file_name, str) or not file_name:
            raise ValueError("Invalid bucket or object name")
        if not isinstance(generation, (str, int)) or isinstance(generation, bool) or not str(generation):
            raise ValueError("Invalid object generation")
    except (KeyError, TypeError, ValueError) as error:
        raise HTTPException(
            status_code=400,
            detail="Expected a CloudEvent body containing 'bucket', 'name', and 'generation'.",
        ) from error

    if not LOCK_BUCKET:
        raise RuntimeError("LOCK_BUCKET must be configured")

    event_key = json.dumps([bucket, file_name, str(generation)], ensure_ascii=True)
    lock_name = f"event-locks/{hashlib.sha256(event_key.encode('utf-8')).hexdigest()}"
    lock = storage.Client().bucket(LOCK_BUCKET).blob(lock_name)
    try:
        lock.upload_from_string("processing", if_generation_match=0)
    except PreconditionFailed:
        if lock.download_as_text() == "completed":
            logger.info(f"Skipping already processed object generation: {event_key}")
            return {"status": "duplicate"}
        raise HTTPException(status_code=503, detail="Event is already being processed.")

    lock_generation = lock.generation
    if lock_generation is None:
        raise RuntimeError(f"Lock creation did not return a generation: {lock_name}")
    try:
        output_rows, table_name = load_gcs_file_into_bigquery(bucket, file_name)

        if (table_name == 'mprop_master'):
            publisher = pubsub_v1.PublisherClient()
            topic_path = publisher.topic_path(get_project_id(), TOPIC_ID)
            payload = {
                "bucket": bucket,
                "file_name": file_name,
                "table_name": table_name,
                "output_rows": output_rows,
            }
            future = publisher.publish(topic_path, data=json.dumps(payload).encode("utf-8"))
            message_id = future.result()
            logger.info(f"Published message {message_id} to {topic_path}")
    except Exception:
        lock.delete(if_generation_match=lock_generation)
        raise

    lock.upload_from_string("completed", if_generation_match=lock_generation)
    return {"status": "success", "output_rows": output_rows}


def quote_identifier(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"


def timestamp_fragment_predicate(column: str) -> str:
    return (
        f"REGEXP_CONTAINS({quote_identifier(column)}, "
        r"r'^[0-5]?[0-9]:[0-5][0-9](\.[0-9]+)?$')"
    )


def geometry_fragment_predicate(schema) -> str:
    object_id = quote_identifier("OBJECTID")
    checks = [
        f"REGEXP_CONTAINS(COALESCE({object_id}, ''), r'^[0-9A-Fa-f]{{16,}}$')",
        f"REGEXP_CONTAINS(COALESCE({object_id}, ''), r'[A-Fa-f]')",
    ]
    checks.extend(
        f"COALESCE({quote_identifier(field.name)}, '') = ''"
        for field in schema if field.name not in ("OBJECTID", "Assessment_Year")
    )
    return " AND ".join(checks)


def report_parcel_issues(client, staging_table_id: str, schema, uri: str) -> int:
    columns = [field.name for field in schema if field.field_type == "TIMESTAMP"]
    has_object_id = any(field.name == "OBJECTID" for field in schema)
    counts = [
        f"COUNTIF({timestamp_fragment_predicate(name)}) AS {quote_identifier(name)}"
        for name in columns
    ]
    if has_object_id:
        counts.append(
            f"COUNTIF({geometry_fragment_predicate(schema)}) AS `_geometry_fragment_count`"
        )
    if not counts:
        return 0
    query = f"SELECT {', '.join(counts)} FROM {quote_identifier(staging_table_id)}"
    row = next(iter(client.query(query).result()))
    fragments = [f"{name}: {row[name]}" for name in columns if row[name]]
    if fragments:
        logger.warning(
            f"Time-only timestamp fragments in {uri} will be merged as NULL "
            f"(including overwriting existing values): {', '.join(fragments)}"
        )
    ignored = row["_geometry_fragment_count"] if has_object_id else 0
    if ignored:
        logger.warning(f"Skipping {ignored} geometry-only records in {uri}")
    return ignored


def build_merge_sql(
    table_id: str, staging_table_id: str, schema, match_columns: tuple[str, ...],
    *, parcel_tax: bool = False, missing_columns: frozenset[str] = frozenset(),
) -> str:
    column_names = [field.name for field in schema]
    match_set = set(match_columns)
    update_columns = [name for name in column_names if name not in match_set]

    if not update_columns:
        raise ValueError("Merge configuration must leave at least one column to update")

    target_alias = "target"
    staging_alias = "source"
    match_clause = " AND ".join(
        f"{target_alias}.{quote_identifier(column)} = {staging_alias}.{quote_identifier(column)}"
        for column in match_columns
    )
    update_clause = ", ".join(
        f"{quote_identifier(column)} = {staging_alias}.{quote_identifier(column)}"
        for column in update_columns
    )
    insert_columns = ", ".join(quote_identifier(column) for column in column_names)
    insert_values = ", ".join(f"{staging_alias}.{quote_identifier(column)}" for column in column_names)

    source = quote_identifier(staging_table_id)
    if parcel_tax:
        expressions = []
        for field in schema:
            column = quote_identifier(field.name)
            if field.name == "Assessment_Year":
                value = "@assessment_year"
            elif field.name in missing_columns:
                sql_type = "FLOAT64" if field.field_type == "FLOAT" else field.field_type
                value = f"CAST(NULL AS {sql_type})"
            elif field.field_type == "STRING":
                value = column
            elif field.field_type in ("INTEGER", "INT64"):
                value = (
                    f"CAST(REGEXP_REPLACE(NULLIF({column}, ''), r'\\.0+$', '') "
                    f"AS {field.field_type})"
                )
            elif field.field_type == "TIMESTAMP":
                text = f"IF(TRIM({column}) = '', NULL, {column})"
                trimmed = f"REGEXP_REPLACE({text}, r'(\\.\\d{{6}})\\d+', r'\\1')"
                value = (
                    f"IF({timestamp_fragment_predicate(field.name)}, NULL, "
                    f"IF(STRPOS({text}, '/') > 0, "
                    f"PARSE_TIMESTAMP('%m/%d/%Y', {text}, 'UTC'), "
                    f"CAST({trimmed} AS TIMESTAMP)))"
                )
            else:
                sql_type = "FLOAT64" if field.field_type == "FLOAT" else field.field_type
                value = f"CAST(NULLIF({column}, '') AS {sql_type})"
            expressions.append(f"{value} AS {column}")
        where = ""
        if "OBJECTID" in column_names:
            staged_schema = [field for field in schema if field.name not in missing_columns]
            where = f" WHERE NOT ({geometry_fragment_predicate(staged_schema)})"
        source = f"(SELECT {', '.join(expressions)} FROM {source}{where})"

    return f"""
MERGE {quote_identifier(table_id)} AS {target_alias}
USING {source} AS {staging_alias}
ON {match_clause}
WHEN MATCHED THEN
  UPDATE SET {update_clause}
WHEN NOT MATCHED THEN
  INSERT ({insert_columns})
  VALUES ({insert_values})
"""
