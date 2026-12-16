import io
import json
from datetime import datetime

import pandas as pd
import pytest
from sqlalchemy import select

from app import lake
from app.connectors.base import ConnectorError, read_rest
from app.models import Dataset, IngestionRun, Source
from app.security import decrypt_json
from app.services.ingestion import ingest, prepare
from app.services.schema import apply_mapping, coerce_to_schema, infer_schema, safe_ident


def _wait_ingest(client, h, sid):
    import time

    for _ in range(50):
        runs = client.get(f"/api/sources/{sid}/runs", headers=h).json()
        if runs and runs[0]["status"] != "running":
            return runs[0]
        time.sleep(0.1)
    raise AssertionError("ingestion did not finish")


def test_schema_inference():
    df = pd.DataFrame({"a": ["1", "2", "3"], "b": ["1.5", "2", "x"], "c": ["2026-01-01T10:00:00", "2026-01-02T11:00:00", None], "d": ["true", "false", "yes"], "e": ["2026-01-01", "2026-02-01", "2026-03-01"]})
    types = {c["name"]: c["type"] for c in infer_schema(df)}
    assert types == {"a": "integer", "b": "string", "c": "timestamp", "d": "boolean", "e": "date"}
    assert safe_ident("Order Date!") == "order_date" and safe_ident("1st") == "c_1st"


def test_type_validation_flags_bad_rows():
    df = pd.DataFrame({"q": ["1", "two", "3", None]})
    out, bad, errs = coerce_to_schema(df, [{"name": "q", "type": "integer"}])
    assert list(bad) == [False, True, False, False] and errs == {"q": 1}
    assert out["q"].iloc[0] == 1


def test_field_mapping():
    df = pd.DataFrame({"Cust ID": [1], "drop_me": [2], "Amount": [3]})
    out = apply_mapping(df, {"Cust ID": "customer_id", "drop_me": ""})
    assert list(out.columns) == ["customer_id", "amount"]


def test_csv_upload_preview_activate_and_idempotency(client, eng_h, db):
    csv = "order_id,qty,price,when\nA1,2,9.99,2026-01-01T10:00:00\nA2,x,5.00,2026-01-01T11:00:00\nA1,2,9.99,2026-01-01T10:00:00\nA3,1,3.50,2026-01-02T09:00:00\n"
    r = client.post("/api/sources/upload", files={"file": ("orders.csv", io.BytesIO(csv.encode()), "text/csv")}, data={"name": "Test orders CSV"}, headers=eng_h)
    assert r.status_code == 201, r.text
    sid = r.json()["id"]
    # with only 4 rows the inferred type of qty is 'string'; declare the intended schema explicitly
    schema = [{"name": "order_id", "type": "string"}, {"name": "qty", "type": "integer"}, {"name": "price", "type": "float"}, {"name": "when", "type": "timestamp"}]
    assert client.patch(f"/api/sources/{sid}", json={"schema": schema}, headers=eng_h).status_code == 200
    pv = client.post(f"/api/sources/{sid}/preview", headers=eng_h).json()
    assert pv["stats"] == {"read": 4, "valid": 2, "invalid": 1, "duplicates": 1, "column_errors": {"qty": 1}, "malformed_messages": 0}
    assert {c["name"]: c["type"] for c in pv["schema"]}["when"] == "timestamp"
    client.post(f"/api/sources/{sid}/activate", headers=eng_h)
    run = _wait_ingest(client, eng_h, sid)
    assert run["status"] == "success" and run["records_written"] == 2 and run["quarantined"] == 1 and run["duplicates"] == 1
    # idempotent: same data again -> no new version
    src = db.get(Source, sid)
    again = ingest(db, src)
    assert again.status == "skipped_unchanged" and again.records_written == 0
    ds = db.scalar(select(Dataset).where(Dataset.zone == "raw", Dataset.name == "test_orders_csv"))
    assert ds.current_version == 1
    q = db.scalar(select(Dataset).where(Dataset.zone == "quarantine", Dataset.name == "test_orders_csv_rejected"))
    assert q.row_count == 1


def test_json_upload_with_records_path(client, eng_h):
    body = json.dumps({"items": [{"id": 1, "meta": {"color": "red"}}, {"id": 2, "meta": {"color": "blue"}}]})
    r = client.post("/api/sources/upload", files={"file": ("things.json", io.BytesIO(body.encode()), "application/json")}, data={"name": "Things JSON", "records_path": "items"}, headers=eng_h)
    pv = client.post(f"/api/sources/{r.json()['id']}/preview", headers=eng_h).json()
    assert pv["source_columns"] == ["id", "meta_color"] and pv["stats"]["valid"] == 2


def test_upload_restrictions(client, eng_h, analyst_h):
    assert client.post("/api/sources/upload", files={"file": ("x.exe", io.BytesIO(b"MZ"), "application/octet-stream")}, data={"name": "bad"}, headers=eng_h).status_code == 415
    assert client.post("/api/sources/upload", files={"file": ("x.csv", io.BytesIO(b"\xff\xfe\x00"), "text/csv")}, data={"name": "bin"}, headers=eng_h).status_code == 415
    assert client.post("/api/sources/upload", files={"file": ("a.csv", io.BytesIO(b"a\n1"), "text/csv")}, data={"name": "nope"}, headers=analyst_h).status_code == 403


def test_credentials_never_exposed(client, eng_h, db):
    r = client.post("/api/sources", json={"name": "Secret REST", "source_type": "rest_api", "config": {"url": "http://example.invalid/data"},
                                          "secrets": {"headers": {"Authorization": "Bearer super-secret"}}}, headers=eng_h)
    assert r.status_code == 201
    assert "super-secret" not in r.text and r.json()["secrets_set"] == ["headers"]
    listing = client.get("/api/sources", headers=eng_h).text
    assert "super-secret" not in listing
    s = db.get(Source, r.json()["id"])
    assert "super-secret" not in s.secret_config and decrypt_json(s.secret_config)["headers"]["Authorization"] == "Bearer super-secret"
    bad = client.post("/api/sources", json={"name": "Leaky", "source_type": "postgres", "config": {"password": "oops"}}, headers=eng_h)
    assert bad.status_code == 422


def test_rest_source_retries_then_fails(db):
    import httpx

    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        return httpx.Response(503)

    src = Source(workspace_id=1, name="Flaky API", source_type="rest_api", config={"url": "http://flaky.local/x"})
    db.add(src)
    db.commit()
    import app.connectors.base as cb

    orig = cb.make_client
    cb.make_client = lambda: httpx.Client(transport=httpx.MockTransport(handler))
    try:
        run = ingest(db, src, retries=3, sleep=lambda s: None)
    finally:
        cb.make_client = orig
    assert run.status == "failed" and calls["n"] == 3
    assert db.get(Source, src.id).status == "error"


def test_rest_reader_pagination():
    import httpx

    def handler(request):
        page = int(request.url.params["page"])
        return httpx.Response(200, json={"data": [{"id": page * 10 + i} for i in range(2)] if page <= 2 else []})

    src = Source(workspace_id=1, name="p", source_type="rest_api", config={"url": "http://x.local/", "page_param": "page", "max_pages": 5, "records_path": "data"})
    df = read_rest(src, None, client=httpx.Client(transport=httpx.MockTransport(handler)))
    assert sorted(df["id"]) == [10, 11, 20, 21]


def test_parquet_roundtrip_with_partitions():
    df = pd.DataFrame({"d": pd.to_datetime(["2026-01-01", "2026-01-01", "2026-01-02"]), "v": [1, 2, 3]})
    info = lake.write_parquet(df, "ws999/curated/test_parts/v1", partition_by="d")
    assert [p["value"] for p in info["partitions"]] == ["2026-01-01", "2026-01-02"]
    back = lake.read_parquet("ws999/curated/test_parts/v1")
    assert sorted(back["v"]) == [1, 2, 3] and "d" in back.columns
    keys = [k for k, _ in lake.store().list("ws999/curated/test_parts/v1")]
    assert any("d=2026-01-02" in k for k in keys)


def test_dataset_versions_and_retention(db):
    from app.services import catalog

    ds = catalog.get_or_create(db, 1, "cleaned", "retention_test", keep_versions=2)
    for i in range(4):
        catalog.write_version(db, ds, pd.DataFrame({"x": [i]}), "test")
    db.commit()
    from app.models import DatasetVersion

    versions = sorted(v.version for v in db.scalars(select(DatasetVersion).where(DatasetVersion.dataset_id == ds.id)))
    assert versions == [3, 4] and ds.current_version == 4
    assert catalog.load(db, ds)["x"].tolist() == [3]
