import json
import sqlite3

import mock_api
import pipeline


def test_db_initializes_owners(tmp_path):
    conn = pipeline.init_db(str(tmp_path / "test.db"))
    assert conn.execute("SELECT COUNT(*) FROM asset_owners").fetchone()[0] == 3
    conn.close()


def test_clean_record_removes_pii_and_secrets():
    raw_record = mock_api.PAGES[2]["data"][0]

    cleaned = pipeline.clean_record(raw_record)
    sanitized_metadata = json.loads(cleaned["raw_metadata"])

    assert cleaned["region"] == "us-east-1"
    assert "api_key" not in sanitized_metadata
    assert "contact_email" not in sanitized_metadata
    assert "sk-live-998877665544" not in cleaned["raw_metadata"]
    assert "alice.admin@acme.com" not in cleaned["raw_metadata"]

    nested_secret_record = mock_api.PAGES[2]["data"][1]
    nested_metadata = json.loads(pipeline.clean_record(nested_secret_record)["raw_metadata"])
    assert "secret_token" not in nested_metadata["raw_config"]
    assert "tok_secret_xyz123" not in json.dumps(nested_metadata)


def test_clean_record_normalizes_tenant_and_handles_optional_values():
    null_metadata_record = mock_api.PAGES[1]["data"][1]

    cleaned = pipeline.clean_record(null_metadata_record)
    assert cleaned["tenant_id"] == "tenant_a"
    assert cleaned["risk_score"] == 42
    assert cleaned["region"] is None
    assert json.loads(cleaned["raw_metadata"]) == {}

    null_risk_record = pipeline.clean_record(mock_api.PAGES[2]["data"][1])
    assert null_risk_record["risk_score"] is None


def test_fetch_all_assets_paginates_and_retries(monkeypatch):
    class FakeResponse:
        def __init__(self, status_code, payload, headers=None):
            self.status_code = status_code
            self._payload = payload
            self.headers = headers or {}

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"Unexpected HTTP status {self.status_code}")

        def json(self):
            return self._payload

    responses = iter(
        [
            FakeResponse(200, {"data": [{"asset_id": "ast-1"}], "next_page": 2}),
            FakeResponse(429, {}, {"Retry-After": "2"}),
            FakeResponse(200, {"data": [{"asset_id": "ast-2"}], "next_page": 3}),
            FakeResponse(500, {}),
            FakeResponse(200, {"data": [{"asset_id": "ast-3"}], "total_pages": 3}),
        ]
    )
    requested_pages = []
    delays = []

    def fake_get(url, *, params, timeout):
        requested_pages.append(params["page"])
        assert timeout == pipeline.REQUEST_TIMEOUT
        return next(responses)

    monkeypatch.setattr(pipeline.requests, "get", fake_get)
    monkeypatch.setattr(pipeline.time, "sleep", delays.append)

    records = pipeline.fetch_all_assets("http://test.invalid/assets")

    assert [record["asset_id"] for record in records] == ["ast-1", "ast-2", "ast-3"]
    assert requested_pages == [1, 2, 2, 3, 3]
    assert delays == [2.0, pipeline.RETRY_BACKOFF_SECONDS]


def test_save_assets_upserts_by_asset_id(tmp_path):
    conn = pipeline.init_db(str(tmp_path / "test.db"))
    base_record = {
        "asset_id": "ast-1",
        "name": "first-name",
        "tenant_id": "tenant_a",
        "owner_id": "own-1",
        "provider": "AWS",
        "risk_score": 30,
        "region": "us-east-1",
        "raw_metadata": "{}",
    }

    pipeline.save_assets(conn, [base_record])
    updated_record = {**base_record, "name": "updated-name", "risk_score": 90}
    pipeline.save_assets(conn, [updated_record])

    assert conn.execute("SELECT COUNT(*) FROM cloud_assets").fetchone()[0] == 1
    assert conn.execute(
        "SELECT name, risk_score FROM cloud_assets WHERE asset_id = ?",
        ("ast-1",),
    ).fetchone() == ("updated-name", 90)
    conn.close()


def test_init_db_adds_uniqueness_to_legacy_table(tmp_path):
    db_path = str(tmp_path / "legacy.db")
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE cloud_assets "
        "(asset_id TEXT, name TEXT, tenant_id TEXT, owner_id TEXT, provider TEXT, "
        "risk_score INTEGER, region TEXT, raw_metadata TEXT)"
    )
    legacy_row = ("ast-1", "old-name", "tenant_a", "own-1", "AWS", 30, "us-east-1", "{}")
    conn.executemany("INSERT INTO cloud_assets VALUES (?, ?, ?, ?, ?, ?, ?, ?)", [legacy_row, legacy_row])
    conn.commit()
    conn.close()

    conn = pipeline.init_db(db_path)
    updated_row = {
        "asset_id": "ast-1",
        "name": "new-name",
        "tenant_id": "tenant_a",
        "owner_id": "own-1",
        "provider": "AWS",
        "risk_score": 90,
        "region": "us-east-1",
        "raw_metadata": "{}",
    }
    pipeline.save_assets(conn, [updated_row])

    assert conn.execute("SELECT COUNT(*) FROM cloud_assets").fetchone()[0] == 1
    assert conn.execute(
        "SELECT name FROM cloud_assets WHERE asset_id = ?",
        ("ast-1",),
    ).fetchone()[0] == "new-name"
    conn.close()


def test_tenant_summary_joins_assets_to_owners(tmp_path):
    conn = pipeline.init_db(str(tmp_path / "test.db"))
    records = [
        pipeline.clean_record(record)
        for page in mock_api.PAGES.values()
        for record in page["data"]
    ]

    pipeline.save_assets(conn, records)

    assert conn.execute(
        "SELECT COUNT(DISTINCT asset_id) FROM cloud_assets"
    ).fetchone()[0] == 4
    assert pipeline.get_tenant_risk_summary(conn) == [
        ("tenant_a", "Data Platform", 1, 42.0),
        ("tenant_a", "Security", 1, 92.0),
        ("tenant_b", "AI Engineering", 1, None),
        ("tenant_b", "Data Platform", 1, 60.0),
    ]
    conn.close()
