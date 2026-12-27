import asyncio
import csv
import io
from pathlib import Path

import main
import pytest
from fastapi import HTTPException
from google.api_core.exceptions import PreconditionFailed
from google.cloud import bigquery


class FakeFuture:
    def __init__(self, value):
        self.value = value

    def result(self):
        return self.value


class FakePublisher:
    def __init__(self, project_id):
        self.project_id = project_id
        self.published = []

    def topic_path(self, project, topic):
        self.published.append((project, topic))
        return f"projects/{project}/topics/{topic}"

    def publish(self, topic_path, data=b""):
        self.published.append((topic_path, data))
        return FakeFuture("fake-message-id")


class FakeLockStore:
    def __init__(self):
        self.objects = {}
        self.next_generation = 1

    def bucket(self, name):
        assert name == "lock-bucket"
        return self

    def blob(self, name):
        store = self

        class FakeBlob:
            generation = None

            def upload_from_string(self, content, if_generation_match):
                current = store.objects.get(name)
                generation = current[1] if current else 0
                if generation != if_generation_match:
                    raise PreconditionFailed("generation mismatch")
                self.generation = store.next_generation
                store.next_generation += 1
                store.objects[name] = (content, self.generation)

            def download_as_text(self):
                return store.objects[name][0]

            def delete(self, if_generation_match):
                if store.objects[name][1] != if_generation_match:
                    raise PreconditionFailed("generation mismatch")
                del store.objects[name]

        return FakeBlob()


@pytest.fixture
def lock_store(monkeypatch):
    store = FakeLockStore()
    monkeypatch.setattr(main, "LOCK_BUCKET", "lock-bucket")
    monkeypatch.setattr(main.storage, "Client", lambda: store)
    return store


class FakeRequest:
    def __init__(self, generation="123", name="other_table.csv", bucket="bucket-name"):
        self.data = {"bucket": bucket, "name": name, "generation": generation}

    async def json(self):
        return self.data


def test_get_project_id_uses_env_override(monkeypatch):
    monkeypatch.setattr(main, "PROJECT_ID", "env-project", raising=False)
    monkeypatch.setattr(main, "get_bq_client", lambda: (_ for _ in ()).throw(AssertionError("should not call BigQuery client")))

    assert main.get_project_id() == "env-project"


def test_get_project_id_uses_bq_client_when_env_missing(monkeypatch):
    monkeypatch.setattr(main, "PROJECT_ID", None, raising=False)

    class FakeClient:
        project = "bq-project"

    monkeypatch.setattr(main, "get_bq_client", lambda: FakeClient())

    assert main.get_project_id() == "bq-project"


def test_trigger_only_publishes_for_master_table(monkeypatch, lock_store):
    async def run_test():
        monkeypatch.setattr(main, "PROJECT_ID", "test-project", raising=False)
        monkeypatch.setattr(main, "TOPIC_ID", "test-topic", raising=False)

        fake_client = FakePublisher("test-project")
        monkeypatch.setattr(main, "load_gcs_file_into_bigquery", lambda bucket, file_name: (42, "mprop_master"))
        monkeypatch.setattr(main.pubsub_v1, "PublisherClient", lambda: fake_client)

        response = await main.gcs_to_bigquery_trigger(FakeRequest(name="mprop_master.csv"))
        assert response == {"status": "success", "output_rows": 42}
        assert fake_client.published[0] == ("test-project", "test-topic")

    asyncio.run(run_test())


def test_trigger_skips_publish_for_non_master_table(monkeypatch, lock_store):
    async def run_test():
        monkeypatch.setattr(main, "PROJECT_ID", "test-project", raising=False)
        monkeypatch.setattr(main, "TOPIC_ID", "test-topic", raising=False)

        class FakePublisher:
            def topic_path(self, project, topic):
                raise AssertionError("should not publish")

        monkeypatch.setattr(main, "load_gcs_file_into_bigquery", lambda bucket, file_name: (7, "other_table"))
        monkeypatch.setattr(main.pubsub_v1, "PublisherClient", FakePublisher)

        response = await main.gcs_to_bigquery_trigger(FakeRequest())
        assert response == {"status": "success", "output_rows": 7}

    asyncio.run(run_test())


def test_duplicate_generation_is_skipped_but_new_generation_is_processed(monkeypatch, lock_store):
    calls = []
    monkeypatch.setattr(
        main, "load_gcs_file_into_bigquery",
        lambda bucket, name: (calls.append((bucket, name)) or (7, "other_table")),
    )

    assert asyncio.run(main.gcs_to_bigquery_trigger(FakeRequest()))["status"] == "success"
    assert asyncio.run(main.gcs_to_bigquery_trigger(FakeRequest(generation=123))) == {
        "status": "duplicate"
    }
    assert asyncio.run(main.gcs_to_bigquery_trigger(FakeRequest(generation="124")))["status"] == "success"
    assert len(calls) == 2
    assert all(content == "completed" for content, _ in lock_store.objects.values())


def test_processing_lock_causes_retry(monkeypatch, lock_store):
    def load(bucket, name):
        with pytest.raises(HTTPException) as error:
            asyncio.run(main.gcs_to_bigquery_trigger(FakeRequest()))
        assert error.value.status_code == 503
        return 7, "other_table"

    # Execute the nested delivery outside the first delivery's running event loop.
    async def run_test():
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor() as executor:
            monkeypatch.setattr(
                main, "load_gcs_file_into_bigquery",
                lambda bucket, name: executor.submit(load, bucket, name).result(),
            )
            return await main.gcs_to_bigquery_trigger(FakeRequest())

    assert asyncio.run(run_test())["status"] == "success"


def test_failed_processing_releases_lock_for_retry(monkeypatch, lock_store):
    def fail(bucket, name):
        raise RuntimeError("load failed")

    monkeypatch.setattr(main, "load_gcs_file_into_bigquery", fail)
    with pytest.raises(RuntimeError, match="load failed"):
        asyncio.run(main.gcs_to_bigquery_trigger(FakeRequest()))
    assert not lock_store.objects

    monkeypatch.setattr(main, "load_gcs_file_into_bigquery", lambda bucket, name: (7, "other_table"))
    assert asyncio.run(main.gcs_to_bigquery_trigger(FakeRequest()))["status"] == "success"


def test_publish_failure_releases_lock(monkeypatch, lock_store):
    class FailingPublisher(FakePublisher):
        def publish(self, topic_path, data=b""):
            raise RuntimeError("publish failed")

    monkeypatch.setattr(main, "PROJECT_ID", "test-project")
    monkeypatch.setattr(main, "load_gcs_file_into_bigquery", lambda bucket, name: (7, "mprop_master"))
    monkeypatch.setattr(main.pubsub_v1, "PublisherClient", lambda: FailingPublisher("test-project"))
    with pytest.raises(RuntimeError, match="publish failed"):
        asyncio.run(main.gcs_to_bigquery_trigger(FakeRequest(name="mprop_master.csv")))
    assert not lock_store.objects


def test_completion_failure_keeps_processing_lock(monkeypatch, lock_store):
    original_blob = lock_store.blob

    def failing_blob(name):
        blob = original_blob(name)
        original_upload = blob.upload_from_string

        def upload(content, if_generation_match):
            if content == "completed":
                raise RuntimeError("completion failed")
            return original_upload(content, if_generation_match)

        blob.upload_from_string = upload
        return blob

    monkeypatch.setattr(lock_store, "blob", failing_blob)
    monkeypatch.setattr(main, "load_gcs_file_into_bigquery", lambda bucket, name: (7, "other_table"))
    with pytest.raises(RuntimeError, match="completion failed"):
        asyncio.run(main.gcs_to_bigquery_trigger(FakeRequest()))
    assert [content for content, _ in lock_store.objects.values()] == ["processing"]
    with pytest.raises(HTTPException) as error:
        asyncio.run(main.gcs_to_bigquery_trigger(FakeRequest()))
    assert error.value.status_code == 503


def test_missing_generation_is_rejected(monkeypatch, lock_store):
    request = FakeRequest()
    del request.data["generation"]
    with pytest.raises(HTTPException) as error:
        asyncio.run(main.gcs_to_bigquery_trigger(request))
    assert error.value.status_code == 400
    assert not lock_store.objects


def test_mprop_master_merge_configuration():
    assert main.MERGE_CONFIG["mprop_master"] == {
        "match_columns": ("taxkey", "yr_assmt"),
        "update_columns": None,
    }


def test_build_merge_sql_updates_all_additional_columns():
    class SchemaField:
        def __init__(self, name):
            self.name = name

    sql = main.build_merge_sql(
        "test-project.mke_rag_demo.mprop_master",
        "test-project.mke_rag_demo.mprop_master__staging_test",
        [SchemaField("taxkey"), SchemaField("yr_assmt"), SchemaField("address")],
        ("taxkey", "yr_assmt"),
    )

    assert "target.`taxkey` = source.`taxkey`" in sql
    assert "target.`yr_assmt` = source.`yr_assmt`" in sql
    assert "UPDATE SET `address` = source.`address`" in sql
    assert "WHEN NOT MATCHED THEN" in sql


@pytest.mark.parametrize("field_type", ["FLOAT", "FLOAT64"])
def test_parcel_tax_merge_casts_float_schema_types_to_float64(field_type):
    schema = [
        bigquery.SchemaField("Taxkey", "STRING"),
        bigquery.SchemaField("Assessment_Year", "STRING"),
        bigquery.SchemaField("NR_STORIES", field_type),
    ]

    sql = main.build_merge_sql(
        "project.dataset.target", "project.dataset.staging", schema,
        ("Assessment_Year", "Taxkey"), parcel_tax=True,
    )

    assert (
        "CAST(IF(TRIM(`NR_STORIES`) = '', NULL, `NR_STORIES`) AS FLOAT64) AS `NR_STORIES`"
    ) in sql


@pytest.mark.parametrize("field_type", ["INTEGER", "INT64"])
def test_parcel_tax_merge_accepts_integer_values_with_zero_decimal_suffix(field_type):
    schema = [
        bigquery.SchemaField("Taxkey", "STRING"),
        bigquery.SchemaField("Assessment_Year", "STRING"),
        bigquery.SchemaField("NumberOfRooms", field_type),
    ]

    sql = main.build_merge_sql(
        "project.dataset.target", "project.dataset.staging", schema,
        ("Assessment_Year", "Taxkey"), parcel_tax=True,
    )

    assert (
        f"CAST(REGEXP_REPLACE(IF(TRIM(`NumberOfRooms`) = '', NULL, `NumberOfRooms`), r'\\.0+$', '') "
        f"AS {field_type}) AS `NumberOfRooms`"
    ) in sql


def test_parcel_tax_merge_normalizes_blank_numeric_but_preserves_strings():
    schema = [
        bigquery.SchemaField("Taxkey", "STRING"),
        bigquery.SchemaField("Assessment_Year", "STRING"),
        bigquery.SchemaField("TotalLandValue", "NUMERIC"),
        bigquery.SchemaField("Comments", "STRING"),
    ]

    sql = main.build_merge_sql(
        "project.dataset.target", "project.dataset.staging", schema,
        ("Assessment_Year", "Taxkey"), parcel_tax=True,
    )

    assert (
        "CAST(IF(TRIM(`TotalLandValue`) = '', NULL, `TotalLandValue`) AS NUMERIC)"
        " AS `TotalLandValue`"
    ) in sql
    assert "`Comments` AS `Comments`" in sql


class FakeBigQueryClient:
    project = "test-project"

    def __init__(self, schema, query_error=None, timestamp_counts=None):
        self.schema = schema
        self.query_error = query_error
        self.timestamp_counts = {"_geometry_fragment_count": 0, **(timestamp_counts or {})}
        self.table_ids = []
        self.loads = []
        self.queries = []
        self.deleted = []

    def get_table(self, table_id):
        self.table_ids.append(table_id)
        return type("Table", (), {"schema": self.schema})()

    def load_table_from_uri(self, uri, table_id, job_config):
        self.loads.append((uri, table_id, job_config))
        return type("Job", (), {"output_rows": 59, "result": lambda self: None})()

    def query(self, sql, **kwargs):
        self.queries.append((sql, kwargs))
        if sql.startswith("SELECT COUNTIF("):
            return FakeFuture([self.timestamp_counts])
        if self.query_error:
            raise self.query_error
        return FakeFuture(None)

    def delete_table(self, table_id, not_found_ok):
        self.deleted.append(table_id)


@pytest.fixture
def parcel_schema(monkeypatch):
    schema = [
        bigquery.SchemaField(name, field_type)
        for name, field_type in (
            ("OBJECTID", "INT64"),
            ("FK_Zoning", "STRING"),
            ("TotalLandValue", "NUMERIC"),
            ("AsmtChangeDate", "TIMESTAMP"),
            ("NR_STORIES", "FLOAT64"),
            ("Taxkey", "STRING"),
            ("Assessment_Year", "STRING"),
        )
    ]
    monkeypatch.setattr(
        main, "read_gcs_csv_header",
        lambda bucket, file_name: [f.name for f in schema[:-1]] + ["SHAPE", "GDB_GEOMATTR_DATA"],
    )
    return schema


LEGACY_HEADER = (
    "OBJECTID_1,ObjectId,FK_Tax,FK_Parcel,FK_LandUse,FK_Naics,FK_Histori,FK_Zoning,"
    "ZoningCFN,ComDiv,Source,RecordDate,Comments,CondoName,CondoType,CondoUnitT,"
    "UpdatedDat,ActivatedD,InactiveFl,DistrictNa,Neighborho,PlatPage,StreetNumb,"
    "AlternateS,StreetNu_1,StreetDire,StreetName,StreetType,LandUse,PropertySt,"
    "PrimaryJur,PreviousYe,Previous_1,CurrentYea,TotalLandV,TotalYardI,AssessValu,"
    "TotalLandE,TotalYar_1,AssessExem,PrevNonExe,PreviousEx,TotalPrevN,TotalPre_1,"
    "TotaPrevNo,TotalPrevL,TotalPrevY,TotalPrevE,AsmtChange,AsmtChan_1,SaleDate,Deed,"
    "CONVEY_FEE,Owner1,Owner2,Owner3,OwnerBilli,OwnerCity,OwnerState,OwnerZipCo,OwnerNameC,"
    "BuildingTy,Commercial,Residentia,NR_STORIES,YearBuilt,NumberOfFi,PercentAir,"
    "NumberOfFu,NumberOfHa,NumberOfRo,NumberOfBe,ATTIC,BASEMENT,BLDG_AREA,ParkingTyp,"
    "Calculated,Calculat_1,LegalDescr,IsOwnerOcc,VacantDate,Taxkey,ParcelType,ParcelActi,"
    "Shape,GDB_GEOMATTR_DATA"
).split(",")


def test_read_gcs_csv_header_reads_first_record(monkeypatch):
    class Blob:
        def open(self, mode, **kwargs):
            assert mode == "rt"
            assert kwargs["encoding"] == "utf-8-sig"
            return io.StringIO('first,"second,field"\nvalue,ignored\n')

    class StorageClient:
        def bucket(self, name):
            assert name == "bucket"
            return self

        def blob(self, name):
            assert name == "folder/file.csv"
            return Blob()

    monkeypatch.setattr(main.storage, "Client", StorageClient)
    assert main.read_gcs_csv_header("bucket", "folder/file.csv") == ["first", "second,field"]


def test_legacy_parcel_header_loads_matching_positions_and_missing_fields(monkeypatch):
    fixture = Path(__file__).parent / "fixtures" / "parcel-tax-mprop-2024.csv"
    with fixture.open(encoding="utf-8-sig", newline="") as stream:
        modern_header = next(csv.reader(stream))
    integer_fields = {"NumberOfBuildings", "BuildingOldestYear", "BuildingNewestYear"}
    schema = [
        bigquery.SchemaField(name, "INTEGER" if name in integer_fields else "STRING")
        for name in modern_header[:-2]
    ] + [bigquery.SchemaField("Assessment_Year", "STRING")]
    client = FakeBigQueryClient(schema)
    monkeypatch.setattr(main, "get_bq_client", lambda: client)
    monkeypatch.setattr(main, "read_gcs_csv_header", lambda bucket, name: LEGACY_HEADER)

    assert main.load_gcs_file_into_bigquery("bucket", "parcel-tax-mprop-2023.csv") == (
        59, "parcel_tax_mprop"
    )

    uri, _, config = client.loads[0]
    columns = [field.name for field in config.schema]
    assert uri == "gs://bucket/parcel-tax-mprop-2023.csv"
    assert len(columns) == 84
    assert columns[:2] == ["OBJECTID", "ObjectId_1"]
    assert columns[28:31] == ["LandUse", "PropertyStatus", "PrimaryJurisdiction"]
    assert columns[-3:] == ["Taxkey", "ParcelType", "ParcelActivatedDate"]
    assert not set(columns) & {"Unit", *integer_fields}
    sql, kwargs = client.queries[-1]
    assert "CAST(NULL AS STRING) AS `Unit`" in sql
    for field in integer_fields:
        assert f"CAST(NULL AS INTEGER) AS `{field}`" in sql
        assert f"COALESCE(`{field}`, '')" not in sql
        assert f"UPDATE SET `{field}`" not in sql
        assert f"`{field}` = source.`{field}`" in sql
    assert kwargs["job_config"].query_parameters[0].value == "2023"


def test_current_parcel_header_accepts_complete_fixture(monkeypatch):
    fixture = Path(__file__).parent / "fixtures" / "parcel-tax-mprop-2024.csv"
    with fixture.open(encoding="utf-8-sig", newline="") as stream:
        header = next(csv.reader(stream))
    schema = [bigquery.SchemaField(name, "STRING") for name in header[:-2]]
    schema.append(bigquery.SchemaField("Assessment_Year", "STRING"))
    monkeypatch.setattr(main, "read_gcs_csv_header", lambda bucket, name: header)

    load_schema, missing_columns = main.parcel_load_schema("bucket", "parcel-tax-mprop-2024.csv", schema)

    assert [field.name for field in load_schema] == header[:-2]
    assert not missing_columns


@pytest.mark.parametrize("change", ["reordered", "missing", "unknown", "empty"])
def test_parcel_header_must_match_known_format_before_load(monkeypatch, parcel_schema, change):
    header = [f.name for f in parcel_schema[:-1]] + ["SHAPE", "GDB_GEOMATTR_DATA"]
    if change == "reordered":
        header[0], header[1] = header[1], header[0]
    elif change == "missing":
        header.pop(1)
    elif change == "unknown":
        header[1] = "unexpected"
    else:
        header = []
    client = FakeBigQueryClient(parcel_schema)
    monkeypatch.setattr(main, "get_bq_client", lambda: client)
    monkeypatch.setattr(main, "read_gcs_csv_header", lambda bucket, name: header)

    with pytest.raises(ValueError, match="Unsupported parcel CSV header"):
        main.load_gcs_file_into_bigquery("bucket", "parcel-tax-mprop-2023.csv")
    assert not client.loads
    assert not client.queries


@pytest.mark.parametrize("year", ["2024", "2021"])
def test_parcel_tax_loads_and_merges_staged_csv(monkeypatch, parcel_schema, year):
    client = FakeBigQueryClient(parcel_schema, timestamp_counts={"AsmtChangeDate": 0})
    monkeypatch.setattr(main, "get_bq_client", lambda: client)

    result = main.load_gcs_file_into_bigquery("bucket", f"folder/parcel-tax-mprop-{year}.csv")

    assert result == (59, "parcel_tax_mprop")
    assert client.table_ids == ["test-project.mke_rag_demo.parcel_tax_mprop"]
    uri, staging, config = client.loads[0]
    assert uri == f"gs://bucket/folder/parcel-tax-mprop-{year}.csv"
    assert staging.startswith("test-project.mke_rag_demo.parcel_tax_mprop__staging_")
    assert [f.name for f in config.schema] == [f.name for f in parcel_schema[:-1]]
    assert all(f.field_type == "STRING" for f in config.schema)
    assert config.ignore_unknown_values is True
    assert config.allow_quoted_newlines is True
    assert config.null_marker == "NULL"
    sql, kwargs = client.queries[-1]
    assert "target.`Assessment_Year` = source.`Assessment_Year`" in sql
    assert "target.`Taxkey` = source.`Taxkey`" in sql
    assert "@assessment_year AS `Assessment_Year`" in sql
    assert (
        "CAST(REGEXP_REPLACE(IF(TRIM(`OBJECTID`) = '', NULL, `OBJECTID`), "
        "r'\\.0+$', '') AS INT64) AS `OBJECTID`"
    ) in sql
    timestamp_text = "IF(TRIM(`AsmtChangeDate`) = '', NULL, `AsmtChangeDate`)"
    assert f"PARSE_TIMESTAMP('%m/%d/%Y', {timestamp_text}, 'UTC')" in sql
    assert f"REGEXP_REPLACE({timestamp_text}, r'(\\.\\d{{6}})\\d+', r'\\1')" in sql
    assert "`FK_Zoning` AS `FK_Zoning`" in sql
    assert "`SHAPE`" not in sql and "`GDB_GEOMATTR_DATA`" not in sql
    assert kwargs["job_config"].query_parameters[0].value == year
    assert client.deleted == [staging]


def test_parcel_tax_reports_time_fragments_converted_to_null(monkeypatch, parcel_schema):
    client = FakeBigQueryClient(parcel_schema, timestamp_counts={"AsmtChangeDate": 3})
    warnings = []
    monkeypatch.setattr(main, "get_bq_client", lambda: client)
    monkeypatch.setattr(main.logger, "warning", lambda message: warnings.append(message))

    main.load_gcs_file_into_bigquery("bucket", "parcel-tax-mprop-2025.csv")

    count_sql = client.queries[0][0]
    merge_sql = client.queries[1][0]
    predicate = r"REGEXP_CONTAINS(`AsmtChangeDate`, r'^[0-5]?[0-9]:[0-5][0-9](\.[0-9]+)?$')"
    assert f"COUNTIF({predicate})" in count_sql
    assert f"IF({predicate}, NULL," in merge_sql
    assert len(warnings) == 1
    assert "AsmtChangeDate: 3" in warnings[0]
    assert "NULL" in warnings[0]


def test_parcel_tax_does_not_warn_when_no_fragments(monkeypatch, parcel_schema):
    client = FakeBigQueryClient(parcel_schema, timestamp_counts={"AsmtChangeDate": 0})
    warnings = []
    monkeypatch.setattr(main, "get_bq_client", lambda: client)
    monkeypatch.setattr(main.logger, "warning", lambda message: warnings.append(message))

    main.load_gcs_file_into_bigquery("bucket", "parcel-tax-mprop-2025.csv")

    assert not warnings


def test_parcel_tax_skips_and_reports_geometry_only_records(monkeypatch, parcel_schema):
    client = FakeBigQueryClient(
        parcel_schema, timestamp_counts={"AsmtChangeDate": 0, "_geometry_fragment_count": 18}
    )
    warnings = []
    monkeypatch.setattr(main, "get_bq_client", lambda: client)
    monkeypatch.setattr(main.logger, "warning", lambda message: warnings.append(message))

    assert main.load_gcs_file_into_bigquery("bucket", "parcel-tax-mprop-2025.csv") == (
        41, "parcel_tax_mprop"
    )

    count_sql = client.queries[0][0]
    merge_sql = client.queries[1][0]
    predicate = main.geometry_fragment_predicate(parcel_schema)
    assert f"COUNTIF({predicate}) AS `_geometry_fragment_count`" in count_sql
    assert f"WHERE NOT ({predicate})" in merge_sql
    assert "COALESCE(`Taxkey`, '') = ''" in predicate
    assert "COALESCE(`FK_Zoning`, '') = ''" in predicate
    assert "18" in warnings[0] and "geometry" in warnings[0].lower()


def test_parcel_tax_cleans_up_staging_on_merge_failure(monkeypatch, parcel_schema):
    client = FakeBigQueryClient(
        parcel_schema, RuntimeError("merge failed"), {"AsmtChangeDate": 0}
    )
    monkeypatch.setattr(main, "get_bq_client", lambda: client)
    with pytest.raises(RuntimeError, match="merge failed"):
        main.load_gcs_file_into_bigquery("bucket", "parcel-tax-mprop-2024.csv")
    assert client.deleted == [client.loads[0][1]]


def test_parcel_tax_rejects_integer_zoning_schema(monkeypatch, parcel_schema):
    schema = [
        bigquery.SchemaField("FK_Zoning", "INTEGER") if f.name == "FK_Zoning" else f
        for f in parcel_schema
    ]
    client = FakeBigQueryClient(schema)
    monkeypatch.setattr(main, "get_bq_client", lambda: client)
    with pytest.raises(ValueError, match="STRING column named FK_Zoning"):
        main.load_gcs_file_into_bigquery("bucket", "parcel-tax-mprop-2024.csv")
    assert not client.loads


def test_master_still_loads_and_merges_using_its_target_schema(monkeypatch):
    schema = [
        bigquery.SchemaField("taxkey", "STRING"),
        bigquery.SchemaField("yr_assmt", "STRING"),
        bigquery.SchemaField("address", "STRING"),
    ]
    client = FakeBigQueryClient(schema)
    monkeypatch.setattr(main, "get_bq_client", lambda: client)

    assert main.load_gcs_file_into_bigquery("bucket", "mprop_master.csv") == (59, "mprop_master")
    _, staging, config = client.loads[0]
    assert config.schema == schema
    assert config.allow_quoted_newlines is not True
    sql, kwargs = client.queries[0]
    assert "target.`taxkey` = source.`taxkey`" in sql
    assert "target.`yr_assmt` = source.`yr_assmt`" in sql
    assert kwargs == {}
    assert client.deleted == [staging]


@pytest.mark.parametrize("filename,table", [
    ("parcel-tax-mprop-2024-extra.csv", "parcel-tax-mprop-2024-extra"),
    ("parcel_tax_mprop.csv", "parcel_tax_mprop"),
])
def test_nonmatching_filenames_keep_existing_load_behavior(monkeypatch, parcel_schema, filename, table):
    client = FakeBigQueryClient(parcel_schema)
    monkeypatch.setattr(main, "get_bq_client", lambda: client)
    assert main.load_gcs_file_into_bigquery("bucket", filename) == (59, table)
    assert client.loads[0][1] == f"test-project.mke_rag_demo.{table}"
    assert not client.queries
    assert not client.deleted
