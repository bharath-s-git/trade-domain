#!/usr/bin/env python3
"""Acceptance tests for Snowflake Native Processing (Stream + Task).

Exercises the acceptance criteria against a live Snowflake account:
  1. A freshly-inserted valid RAW row flows to STAGING exactly once via
     EXECUTE TASK, and the stream's offset advances (SYSTEM$STREAM_HAS_DATA
     goes back to FALSE).
  2. A contract-violating but valid-JSON row (missing trade_id) is routed to
     RAW.TRADES_QUARANTINE with the correct quarantine_reason, and does NOT
     appear in STAGING.TRADES_STAGED with a silently-NULLed field.

Prerequisites: raw_quarantine_ddl.sql and stream_task_consume.sql already
applied (via scripts/run_sql.py), and the connecting user (SNOWFLAKE_USER)
granted BOTH LOADER (to insert test rows into RAW, mirroring the real
loader's privilege boundary) and TRANSFORMER (the task's owner post
ownership-transfer — only TRANSFORMER has OPERATE on it).

Run via the same venv as load_to_snowflake.py/run_sql.py:
  domains/trade_platform/data_generator/.venv/bin/python \
    domains/trade_platform/snowflake_native/test_stream_task_consume.py

Note: RAW is append-only by design (docs/adr/0001-ingestion-pattern.md) —
this script does not delete its test rows afterward. Each run adds a
handful of small rows tagged source_system='TEST_HARNESS' with a
test_valid_*/test_quarantine_* batch_id prefix, harmless at trial-account
volume.
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from datetime import date, datetime, timezone

import snowflake.connector

DATABASE = "TRADE_PLATFORM"
STREAM = f"{DATABASE}.RAW.TRADES_RAW_STREAM"
TASK = f"{DATABASE}.RAW.CONSUME_TRADES_TASK"
RAW_TABLE = f"{DATABASE}.RAW.TRADES_RAW"
STAGING_TABLE = f"{DATABASE}.STAGING.TRADES_STAGED"
QUARANTINE_TABLE = f"{DATABASE}.RAW.TRADES_QUARANTINE"


class TestFailure(Exception):
    pass


def get_connection(role: str, warehouse: str = "WH_INGEST"):
    org = os.environ["SNOWFLAKE_ORGANIZATION_NAME"]
    account_name = os.environ["SNOWFLAKE_ACCOUNT_NAME"]
    user = os.environ["SNOWFLAKE_USER"]

    kwargs = dict(account=f"{org}-{account_name}", user=user, role=role, warehouse=warehouse, database=DATABASE)

    private_key_pem = os.environ.get("SNOWFLAKE_PRIVATE_KEY")
    if private_key_pem:
        from cryptography.hazmat.primitives import serialization

        key = serialization.load_pem_private_key(private_key_pem.encode(), password=None)
        kwargs["private_key"] = key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    else:
        kwargs["password"] = os.environ["SNOWFLAKE_PASSWORD"]

    return snowflake.connector.connect(**kwargs)


def check(label: str, condition: bool, detail: str = "") -> None:
    status = "PASS" if condition else "FAIL"
    print(f"  [{status}] {label}" + (f" ({detail})" if detail else ""))
    if not condition:
        raise TestFailure(label)


def scalar(con, sql: str, params=None):
    cur = con.cursor()
    try:
        cur.execute(sql, params)
        return cur.fetchone()[0]
    finally:
        cur.close()


def fetch_all(con, sql: str, params=None):
    cur = con.cursor()
    try:
        cur.execute(sql, params)
        return cur.fetchall()
    finally:
        cur.close()


def dump_row_fate(con, batch_id: str) -> None:
    """Self-diagnosis on failure: where did this batch_id's row(s) actually
    end up? Avoids a manual Snowsight round-trip every time a check fails."""
    use_role(con, "TRANSFORMER")
    print(f"  -- diagnostic: row fate for batch_id={batch_id} --")
    print("  RAW.TRADES_RAW:      ", fetch_all(con, f"SELECT source_record_id, raw_payload FROM {RAW_TABLE} WHERE batch_id = %s", (batch_id,)))
    print("  STAGING.TRADES_STAGED:", fetch_all(con, f"SELECT trade_id, version FROM {STAGING_TABLE} WHERE batch_id = %s", (batch_id,)))
    print("  RAW.TRADES_QUARANTINE:", fetch_all(con, f"SELECT quarantine_reason FROM {QUARANTINE_TABLE} WHERE batch_id = %s", (batch_id,)))


def use_role(con, role: str) -> None:
    cur = con.cursor()
    try:
        cur.execute(f"USE ROLE {role}")
    finally:
        cur.close()


def insert_raw_row(con, batch_id: str, payload: dict, source_record_id: str) -> None:
    """Inserts as LOADER (the real ingestion role's privilege boundary) —
    not a shortcut through ACCOUNTADMIN."""
    use_role(con, "LOADER")
    cur = con.cursor()
    try:
        cur.execute(
            f"""
            INSERT INTO {RAW_TABLE}
                (raw_payload, batch_id, file_name, file_row_number, source_record_id, record_hash)
            SELECT PARSE_JSON(%s), %s, %s, 1, %s, MD5(PARSE_JSON(%s)::STRING)
            """,
            (json.dumps(payload), batch_id, f"{batch_id}.jsonl", source_record_id, json.dumps(payload)),
        )
    finally:
        cur.close()


def execute_task_and_wait(con, timeout_s: int = 90, stream_wait_s: int = 15) -> None:
    """EXECUTE TASK is async; poll TASK_HISTORY for a run scheduled after
    this call, not just "the most recent row" (which could be stale from an
    earlier manual trigger)."""
    use_role(con, "TRANSFORMER")  # only TRANSFORMER has OPERATE post ownership-transfer

    # Guard against a metadata-propagation race: a stream may not yet reflect
    # a just-committed INSERT the instant a prior execute() call returns.
    # Observed live: skipping this check let EXECUTE TASK fire against a
    # stream the WHEN clause still saw as empty, logging a "SUCCEEDED" run
    # that silently processed zero rows. Poll briefly rather than assume.
    deadline = time.time() + stream_wait_s
    while time.time() < deadline:
        if scalar(con, f"SELECT SYSTEM$STREAM_HAS_DATA('{STREAM}')"):
            break
        time.sleep(1)
    else:
        raise TestFailure(f"stream reported no data within {stream_wait_s}s before EXECUTE TASK")

    baseline = scalar(
        con,
        f"""
        SELECT COALESCE(MAX(SCHEDULED_TIME), '1970-01-01'::TIMESTAMP_LTZ)
        FROM TABLE({DATABASE}.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'CONSUME_TRADES_TASK'))
        """,
    )

    cur = con.cursor()
    try:
        cur.execute(f"EXECUTE TASK {TASK}")
    finally:
        cur.close()

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        cur = con.cursor()
        try:
            cur.execute(
                f"""
                SELECT STATE, ERROR_CODE, ERROR_MESSAGE
                FROM TABLE({DATABASE}.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'CONSUME_TRADES_TASK'))
                WHERE SCHEDULED_TIME > %s
                ORDER BY SCHEDULED_TIME DESC
                LIMIT 1
                """,
                (baseline,),
            )
            row = cur.fetchone()
        finally:
            cur.close()
        if row and row[0] in ("SUCCEEDED", "FAILED", "SKIPPED", "CANCELLED"):
            state, error_code, error_message = row
            if state != "SUCCEEDED":
                raise TestFailure(f"task run ended in state={state} error_code={error_code}: {error_message}")
            return
        time.sleep(2)
    raise TestFailure("EXECUTE TASK did not complete within timeout")


def make_payload(**overrides) -> dict:
    payload = {
        "trade_id": f"TRD-TEST-{uuid.uuid4().hex[:8].upper()}",
        "version": 1,
        "trade_date": date.today().isoformat(),
        "maturity_date": "2030-01-01",
        "counterparty": "TEST_CP",
        "instrument_type": "BOND",
        "notional": 1000,
        "currency": "USD",
        "price": 100.0,
        "source_system": "TEST_HARNESS",
        "trade_timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }
    payload.update(overrides)
    return payload


def test_valid_row_flows_to_staging(con) -> None:
    print("\n=== Test 1: valid RAW row flows to STAGING exactly once, stream drains ===")
    batch_id = f"test_valid_{uuid.uuid4().hex[:8]}"
    print(f"  batch_id={batch_id}")
    payload = make_payload()
    source_record_id = f"{payload['trade_id']}|{payload['version']}"
    insert_raw_row(con, batch_id, payload, source_record_id)

    use_role(con, "TRANSFORMER")
    try:
        has_data = scalar(con, f"SELECT SYSTEM$STREAM_HAS_DATA('{STREAM}')")
        check("stream has data after insert", has_data, f"has_data={has_data}")

        execute_task_and_wait(con)

        staged_count = scalar(con, f"SELECT COUNT(*) FROM {STAGING_TABLE} WHERE batch_id = %s", (batch_id,))
        check("row landed in STAGING exactly once", staged_count == 1, f"count={staged_count}")

        has_data_after = scalar(con, f"SELECT SYSTEM$STREAM_HAS_DATA('{STREAM}')")
        check("stream offset advanced (no data left)", not has_data_after, f"has_data={has_data_after}")
    except TestFailure:
        dump_row_fate(con, batch_id)
        raise


def test_contract_violation_quarantined(con) -> None:
    print("\n=== Test 2: missing trade_id is quarantined, not silently NULLed into STAGING ===")
    batch_id = f"test_quarantine_{uuid.uuid4().hex[:8]}"
    print(f"  batch_id={batch_id}")
    payload = make_payload(trade_id=None)
    insert_raw_row(con, batch_id, payload, source_record_id="NULL|1")

    execute_task_and_wait(con)

    use_role(con, "TRANSFORMER")
    try:
        quarantine_count = scalar(
            con,
            f"SELECT COUNT(*) FROM {QUARANTINE_TABLE} WHERE batch_id = %s AND quarantine_reason = 'MISSING_TRADE_ID'",
            (batch_id,),
        )
        check("quarantined with correct reason", quarantine_count == 1, f"count={quarantine_count}")

        staged_count = scalar(con, f"SELECT COUNT(*) FROM {STAGING_TABLE} WHERE batch_id = %s", (batch_id,))
        check("does NOT appear in STAGING", staged_count == 0, f"count={staged_count}")
    except TestFailure:
        dump_row_fate(con, batch_id)
        raise


def main() -> None:
    con = get_connection(role="LOADER")
    failures = 0
    try:
        for test_fn in (test_valid_row_flows_to_staging, test_contract_violation_quarantined):
            try:
                test_fn(con)
            except TestFailure as e:
                print(f"  -> TEST FAILED: {e}")
                failures += 1
    finally:
        con.close()

    print("\n" + "=" * 60)
    if failures:
        print(f"{failures} test(s) FAILED")
        sys.exit(1)
    print("All acceptance tests PASSED")


if __name__ == "__main__":
    main()
