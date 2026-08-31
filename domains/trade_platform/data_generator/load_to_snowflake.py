#!/usr/bin/env python3
"""Load a generated .jsonl batch into RAW.TRADES_RAW, losslessly and auditably.

PUT + COPY INTO, never FORCE=TRUE (Snowflake's default file-name+hash load
history makes re-running against the identical file path a safe no-op).
After loading, checks for record_hash values that already existed under a
different batch_id and logs them to CONTROL.DUPLICATE_FILE_LOG — this is
what catches an at-least-once-delivery resend under a new filename (e.g.
generate_trades.py --replay-file), which the default file-name skip can't
catch on its own. See docs/adr/0001-ingestion-pattern.md.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

import snowflake.connector

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_RAW_DDL_PATH = SCRIPT_DIR.parent.parent.parent / "snowflake_setup" / "raw_ddl.sql"

_BATCH_ID_RE = re.compile(r"^[A-Za-z0-9_]+$")


def get_connection(role: str, warehouse: str, database: str, schema: str) -> "snowflake.connector.SnowflakeConnection":
    org = os.environ["SNOWFLAKE_ORGANIZATION_NAME"]
    account_name = os.environ["SNOWFLAKE_ACCOUNT_NAME"]
    user = os.environ["SNOWFLAKE_USER"]

    kwargs = dict(
        account=f"{org}-{account_name}",
        user=user,
        role=role,
        warehouse=warehouse,
        database=database,
        schema=schema,
    )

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


def bootstrap(con, ddl_path: Path) -> None:
    print(f"Bootstrapping RAW objects from {ddl_path} ...")
    with open(ddl_path) as f:
        for cur in con.execute_string(f.read()):
            cur.fetchall()


def stage_file(con, local_path: Path, stage: str) -> str:
    cur = con.cursor()
    try:
        cur.execute(f"PUT file://{local_path.resolve()} @{stage} AUTO_COMPRESS=TRUE OVERWRITE=FALSE")
        cols = [d[0].lower() for d in cur.description]
        row = dict(zip(cols, cur.fetchone()))
        print(f"PUT {local_path.name}: status={row.get('status')} target={row.get('target')}")
        return row["target"]
    finally:
        cur.close()


def copy_into_raw(con, table: str, stage: str, staged_file: str, batch_id: str) -> list[dict]:
    cur = con.cursor()
    try:
        copy_sql = f"""
            COPY INTO {table}
                (raw_payload, batch_id, file_name, file_row_number, source_record_id, record_hash)
            FROM (
                SELECT
                    $1,
                    %s,
                    METADATA$FILENAME,
                    METADATA$FILE_ROW_NUMBER,
                    $1:trade_id::STRING || '|' || $1:version::STRING,
                    MD5($1::STRING)
                FROM @{stage}/{staged_file}
            )
            FILE_FORMAT = (TYPE = JSON)
            ON_ERROR = 'CONTINUE'
        """
        cur.execute(copy_sql, (batch_id,))
        cols = [d[0].lower() for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        for r in rows:
            print(
                f"COPY INTO {table}: file={r.get('file')} status={r.get('status')} "
                f"rows_parsed={r.get('rows_parsed')} rows_loaded={r.get('rows_loaded')} "
                f"errors_seen={r.get('errors_seen')}"
            )
        return rows
    finally:
        cur.close()


def log_duplicates(con, table: str, dup_log_table: str, batch_id: str) -> int:
    """Cross-batch dedup (v3): a record_hash re-observed under a different
    batch_id than its first load is logged, not silently absorbed. Non-fatal
    to the load itself — RAW stays append-only/immutable."""
    cur = con.cursor()
    try:
        insert_sql = f"""
            INSERT INTO {dup_log_table} (record_hash, original_batch_id, duplicate_batch_id, detected_at)
            SELECT
                dup.record_hash,
                earliest.original_batch_id,
                dup.batch_id AS duplicate_batch_id,
                CURRENT_TIMESTAMP()
            FROM {table} dup
            JOIN (
                SELECT record_hash, batch_id AS original_batch_id, load_ts,
                       ROW_NUMBER() OVER (PARTITION BY record_hash ORDER BY load_ts ASC) AS rn
                FROM {table}
            ) earliest
              ON earliest.record_hash = dup.record_hash
             AND earliest.rn = 1
             AND earliest.original_batch_id <> dup.batch_id
            WHERE dup.batch_id = %s
            QUALIFY ROW_NUMBER() OVER (PARTITION BY dup.record_hash ORDER BY dup.load_ts ASC) = 1
        """
        cur.execute(insert_sql, (batch_id,))
        return cur.rowcount or 0
    finally:
        cur.close()


def count_batch_rows(con, table: str, batch_id: str) -> int:
    cur = con.cursor()
    try:
        cur.execute(f"SELECT COUNT(*) FROM {table} WHERE batch_id = %s", (batch_id,))
        return cur.fetchone()[0]
    finally:
        cur.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", required=True, help="Path to a .jsonl batch produced by generate_trades.py.")
    parser.add_argument("--batch-id", default=None, help="Defaults to the file's stem (matches the generator's batch_<ts> convention).")
    parser.add_argument("--role", default="LOADER")
    parser.add_argument("--warehouse", default="WH_INGEST")
    parser.add_argument("--database", default="TRADE_PLATFORM")
    parser.add_argument("--schema", default="RAW")
    parser.add_argument("--stage", default="RAW.INTERNAL_STAGE")
    parser.add_argument("--table", default="RAW.TRADES_RAW")
    parser.add_argument("--dup-log-table", default="CONTROL.DUPLICATE_FILE_LOG")
    parser.add_argument("--bootstrap", action="store_true", help="Run raw_ddl.sql (idempotent) before loading.")
    parser.add_argument("--raw-ddl", default=str(DEFAULT_RAW_DDL_PATH))
    parser.add_argument(
        "--bootstrap-role",
        default="ACCOUNTADMIN",
        help="Role used only for the --bootstrap DDL step. LOADER is deliberately INSERT-only "
        "(least-privilege design) and cannot CREATE TABLE/STAGE/FILE FORMAT.",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()

    local_path = Path(args.file)
    if not local_path.exists():
        print(f"error: {local_path} does not exist", file=sys.stderr)
        sys.exit(1)

    batch_id = args.batch_id or local_path.stem
    if not _BATCH_ID_RE.match(batch_id):
        print(f"error: batch_id {batch_id!r} must be alphanumeric/underscore only", file=sys.stderr)
        sys.exit(1)

    if args.bootstrap:
        # Separate, elevated connection: DDL (CREATE TABLE/STAGE/FILE FORMAT)
        # needs a role LOADER doesn't have and shouldn't have.
        admin_con = get_connection(
            role=args.bootstrap_role, warehouse=args.warehouse, database=args.database, schema=args.schema
        )
        try:
            bootstrap(admin_con, Path(args.raw_ddl))
        finally:
            admin_con.close()

    con = get_connection(role=args.role, warehouse=args.warehouse, database=args.database, schema=args.schema)
    try:
        staged_file = stage_file(con, local_path, args.stage)
        copy_results = copy_into_raw(con, args.table, args.stage, staged_file, batch_id)

        dup_count = log_duplicates(con, args.table, args.dup_log_table, batch_id)
        if dup_count:
            print(f"Logged {dup_count} cross-batch duplicate(s) to {args.dup_log_table}.")

        actual_count = count_batch_rows(con, args.table, batch_id)
        print(f"RAW row count for batch_id={batch_id}: {actual_count}")

        total_errors = sum(int(r.get("errors_seen") or 0) for r in copy_results)
        if total_errors:
            print(
                f"warning: {total_errors} row(s) skipped by ON_ERROR='CONTINUE'; "
                f"see INFORMATION_SCHEMA.COPY_HISTORY for details.",
                file=sys.stderr,
            )
    finally:
        con.close()


if __name__ == "__main__":
    main()
