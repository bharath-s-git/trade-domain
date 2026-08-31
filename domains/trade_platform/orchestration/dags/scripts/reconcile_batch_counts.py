#!/usr/bin/env python3
"""Post-dbt-build reconciliation (v2).

Compares RAW row count for a batch against trades_current (accepted/
replaced) + rejected_trades (rejected) for the same batch. Every RAW row
that reaches STAGING gets classified by merge_versioned_entity into
exactly one of {winner, rejected} — never both, never neither — so under
correct pipeline behavior this always balances. Raises (failing the
Airflow task, no silent pass) on any mismatch, and always writes the
result to CONTROL.RECONCILIATION_LOG regardless of outcome.

CONTROL.RECONCILIATION_LOG's formal DDL lives in
snowflake_setup/reconciliation_log_ddl.sql — this script self-creates it
idempotently in the meantime, the same pattern pipeline_run_metadata() and
merge_versioned_entity use to self-create their own target tables rather
than requiring a separate bootstrap step first.

Run as TRANSFORMER (needs SELECT on RAW/CORE/AUDIT, INSERT + CREATE TABLE
on CONTROL — all already granted by the account foundation).
"""

from __future__ import annotations

import argparse
import os
import sys

import snowflake.connector

DATABASE = "TRADE_PLATFORM"


def get_connection(role: str, warehouse: str):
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


def scalar(con, sql: str, params=None):
    cur = con.cursor()
    try:
        cur.execute(sql, params)
        return cur.fetchone()[0]
    finally:
        cur.close()


def ensure_log_table(con) -> None:
    cur = con.cursor()
    try:
        cur.execute(
            """
            create table if not exists CONTROL.RECONCILIATION_LOG (
                batch_id           string,
                target_trade_date  date,
                input_count        number,
                accepted_count     number,
                rejected_count     number,
                mismatch           boolean,
                reconciled_at      timestamp_ltz default current_timestamp()
            )
            """
        )
        # Migration-safe for an account where this table already existed
        # under an earlier shape -- see snowflake_setup/reconciliation_log_ddl.sql.
        cur.execute(
            "alter table CONTROL.RECONCILIATION_LOG add column if not exists target_trade_date date"
        )
    finally:
        cur.close()


def reconcile(con, batch_id: str, window_start: str) -> tuple[bool, int, int, int]:
    """window_start scopes the rejected-row count to this run's own insertions.

    AUDIT.REJECTED_TRADES is append-only and never deduplicated by design,
    so a batch reprocessed more than once (a same-day rerun of
    trade_pipeline_dag reprocesses every batch from that calendar day, not
    just its own new one) would otherwise show a growing rejected_count on
    each pass while input_count stays fixed. Scoping to this run's own
    window keeps the reconciliation accurate regardless of how many times
    a batch's underlying data has been reprocessed.
    """
    ensure_log_table(con)

    input_count = scalar(con, "select count(*) from RAW.TRADES_RAW where batch_id = %s", (batch_id,))
    accepted_count = scalar(con, "select count(*) from CORE.TRADES_CURRENT where batch_id = %s", (batch_id,))
    rejected_count = scalar(
        con,
        "select count(*) from AUDIT.REJECTED_TRADES where batch_id = %s and rejected_at >= %s",
        (batch_id, window_start),
    )

    mismatch = input_count != (accepted_count + rejected_count)

    cur = con.cursor()
    try:
        cur.execute(
            """
            insert into CONTROL.RECONCILIATION_LOG
                (batch_id, input_count, accepted_count, rejected_count, mismatch)
            values (%s, %s, %s, %s, %s)
            """,
            (batch_id, input_count, accepted_count, rejected_count, mismatch),
        )
    finally:
        cur.close()

    return mismatch, input_count, accepted_count, rejected_count


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument(
        "--window-start",
        required=True,
        help="ISO timestamp captured by the caller before triggering the dbt build that classified this batch.",
    )
    parser.add_argument("--role", default="TRANSFORMER")
    parser.add_argument("--warehouse", default="WH_TRANSFORM")
    return parser


def main() -> None:
    args = build_parser().parse_args()

    con = get_connection(role=args.role, warehouse=args.warehouse)
    try:
        mismatch, input_count, accepted_count, rejected_count = reconcile(con, args.batch_id, args.window_start)
    finally:
        con.close()

    print(
        f"batch_id={args.batch_id} input={input_count} accepted={accepted_count} "
        f"rejected={rejected_count} mismatch={mismatch}"
    )
    if mismatch:
        print(
            f"error: reconciliation mismatch for batch_id={args.batch_id}: "
            f"input={input_count} != accepted({accepted_count}) + rejected({rejected_count})"
            f" = {accepted_count + rejected_count}",
            file=sys.stderr,
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
