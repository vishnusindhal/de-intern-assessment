import json
import sqlite3
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests

API_BASE_URL = "http://127.0.0.1:8000/api/v1/assets"
DB_PATH = "assets.db"
REQUEST_TIMEOUT = 5
MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = 0.5


def _is_sensitive_key(key: str) -> bool:
    normalized_key = "".join(character for character in key.lower() if character.isalnum())
    sensitive_markers = (
        "email",
        "phone",
        "mobile",
        "apikey",
        "secret",
        "token",
        "password",
        "credential",
        "authorization",
        "ssn",
        "socialsecurity",
    )
    return any(marker in normalized_key for marker in sensitive_markers)


def _sanitize_value(value):
    if isinstance(value, dict):
        return {
            key: _sanitize_value(item)
            for key, item in value.items()
            if not _is_sensitive_key(str(key))
        }
    if isinstance(value, list):
        return [_sanitize_value(item) for item in value]
    if isinstance(value, str) and value.lstrip().startswith(("{", "[")):
        try:
            parsed_value = json.loads(value)
        except json.JSONDecodeError:
            return value
        if isinstance(parsed_value, (dict, list)):
            return _sanitize_value(parsed_value)
    return value


def _retry_delay(response: requests.Response, retry_number: int) -> float:
    if response.status_code == 429:
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return max(0.0, float(retry_after))
            except ValueError:
                try:
                    retry_at = parsedate_to_datetime(retry_after)
                except (TypeError, ValueError, OverflowError):
                    pass
                else:
                    if retry_at.tzinfo is None:
                        retry_at = retry_at.replace(tzinfo=timezone.utc)
                    return max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())
    return RETRY_BACKOFF_SECONDS * (2**retry_number)


def _fetch_page(base_url: str, page: int) -> dict:
    for retry_number in range(MAX_RETRIES + 1):
        try:
            response = requests.get(
                base_url,
                params={"page": page},
                timeout=REQUEST_TIMEOUT,
            )
        except requests.RequestException:
            if retry_number == MAX_RETRIES:
                raise
            time.sleep(RETRY_BACKOFF_SECONDS * (2**retry_number))
            continue

        if response.status_code == 429 or 500 <= response.status_code < 600:
            if retry_number == MAX_RETRIES:
                response.raise_for_status()
            time.sleep(_retry_delay(response, retry_number))
            continue

        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError(f"Expected an object response for page {page}")
        return payload

    raise RuntimeError(f"Unable to fetch page {page}")


def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute(
        "CREATE TABLE IF NOT EXISTS asset_owners "
        "(owner_id TEXT PRIMARY KEY, owner_name TEXT NOT NULL, department TEXT NOT NULL)"
    )
    cur.executemany(
        "INSERT OR IGNORE INTO asset_owners VALUES (?, ?, ?)",
        [
            ("own-1", "Alice Sharma", "Security"),
            ("own-2", "Bob Verma", "Data Platform"),
            ("own-3", "Charlie Rao", "AI Engineering"),
        ],
    )
    cur.execute(
        "CREATE TABLE IF NOT EXISTS cloud_assets ("
        "asset_id TEXT PRIMARY KEY, name TEXT, tenant_id TEXT, owner_id TEXT, "
        "provider TEXT, risk_score INTEGER, region TEXT, raw_metadata TEXT)"
    )

    indexes = cur.execute("PRAGMA index_list(cloud_assets)").fetchall()
    has_unique_asset_id = False
    for index in indexes:
        if index[2]:
            indexed_columns = cur.execute(
                f"PRAGMA index_info({json.dumps(index[1])})"
            ).fetchall()
            if [column[2] for column in indexed_columns] == ["asset_id"]:
                has_unique_asset_id = True
                break

    if not has_unique_asset_id:
        cur.execute(
            "DELETE FROM cloud_assets WHERE rowid NOT IN "
            "(SELECT MAX(rowid) FROM cloud_assets GROUP BY asset_id)"
        )
        cur.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_cloud_assets_asset_id "
            "ON cloud_assets(asset_id)"
        )

    conn.commit()
    return conn


def fetch_all_assets(base_url: str = API_BASE_URL) -> list[dict]:
    all_records = []
    visited_pages = set()
    page = 1

    while page is not None:
        if page in visited_pages:
            raise ValueError(f"Pagination loop detected at page {page}")
        visited_pages.add(page)

        payload = _fetch_page(base_url, page)
        page_records = payload.get("data")
        if not isinstance(page_records, list) or not all(
            isinstance(record, dict) for record in page_records
        ):
            raise ValueError(f"Expected a list of asset objects on page {page}")
        all_records.extend(page_records)

        next_page = payload.get("next_page")
        if next_page is not None:
            if isinstance(next_page, bool):
                raise ValueError(f"Invalid next_page value: {next_page!r}")
            try:
                page = int(next_page)
            except (TypeError, ValueError) as error:
                raise ValueError(f"Invalid next_page value: {next_page!r}") from error
            if page < 1:
                raise ValueError(f"Invalid next_page value: {next_page!r}")
            continue

        total_pages = payload.get("total_pages")
        if total_pages is None:
            page = None
        else:
            try:
                total_pages = int(total_pages)
            except (TypeError, ValueError) as error:
                raise ValueError(f"Invalid total_pages value: {total_pages!r}") from error
            page = page + 1 if page < total_pages else None

    return all_records


def _normalize_risk_score(value):
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def clean_record(raw: dict) -> dict:
    raw_metadata = raw.get("metadata")
    metadata = _sanitize_value(raw_metadata) if isinstance(raw_metadata, dict) else {}
    tenant_id = raw.get("tenant_id")
    if isinstance(tenant_id, str):
        tenant_id = tenant_id.strip().casefold()

    return {
        "asset_id": raw.get("asset_id"),
        "name": raw.get("name"),
        "tenant_id": tenant_id,
        "owner_id": raw.get("owner_id"),
        "provider": raw.get("provider"),
        "risk_score": _normalize_risk_score(raw.get("risk_score")),
        "region": metadata.get("region"),
        "raw_metadata": json.dumps(metadata),
    }


def save_assets(conn: sqlite3.Connection, records: list[dict]) -> None:
    conn.executemany(
        """
        INSERT INTO cloud_assets
            (asset_id, name, tenant_id, owner_id, provider, risk_score, region, raw_metadata)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(asset_id) DO UPDATE SET
            name = excluded.name,
            tenant_id = excluded.tenant_id,
            owner_id = excluded.owner_id,
            provider = excluded.provider,
            risk_score = excluded.risk_score,
            region = excluded.region,
            raw_metadata = excluded.raw_metadata
        """,
        [
            (
                record["asset_id"],
                record["name"],
                record["tenant_id"],
                record["owner_id"],
                record["provider"],
                record["risk_score"],
                record["region"],
                record["raw_metadata"],
            )
            for record in records
        ],
    )
    conn.commit()


def get_tenant_risk_summary(conn: sqlite3.Connection) -> list[tuple]:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT a.tenant_id, o.department, COUNT(a.asset_id), ROUND(AVG(a.risk_score), 2)
        FROM cloud_assets a JOIN asset_owners o ON a.owner_id = o.owner_id
        GROUP BY a.tenant_id, o.department ORDER BY a.tenant_id, o.department
        """
    )
    return cur.fetchall()


def run_pipeline(db_path: str = DB_PATH, base_url: str = API_BASE_URL) -> None:
    conn = init_db(db_path)
    try:
        records = [clean_record(record) for record in fetch_all_assets(base_url)]
        save_assets(conn, records)
    finally:
        conn.close()


if __name__ == "__main__":
    run_pipeline()
    print("Pipeline finished.")
