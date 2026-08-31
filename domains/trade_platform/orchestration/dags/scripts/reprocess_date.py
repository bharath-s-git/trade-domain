#!/usr/bin/env python3
"""Backfill/rerun support for backfill_dag.py.

Three actions, called at different points in the DAG (see backfill_dag.py):

  acquire   -- INSERT ... WHERE NOT EXISTS into CONTROL.BACKFILL_LOCK for
               target_trade_date. Exits 1 (no dbt build should follow) if
               another run already holds the lock for that date -- this is
               also what stops a same-day rerun from overlapping
               trade_pipeline_dag's own live run for the same date: both
               paths acquire the same lock row.
  reconcile -- Same input=accepted+rejected balance check as
               reconcile_batch_counts.py, scoped to target_trade_date
               instead of a single batch_id (a backfill can span every
               batch that ever landed a row for that date). Also checks
               CONTROL.PIPELINE_RUN_LOG for any row logged against
               WH_TRANSFORM during this run's wall-clock window, proving
               the backfill's isolation held instead of just assuming it.
               Always writes to CONTROL.RECONCILIATION_LOG, matching a
               live run's own behavior (see snowflake_setup/
               reconciliation_log_ddl.sql).
  release   -- DELETE the lock row for target_trade_date owned by this
               run_id. Called from backfill_dag.py's on_failure_callback
               too, so a crashed run doesn't leave a stale lock behind.

Run as TRANSFORMER on WH_CI (see profiles/profiles.yml.template's
`backfill` target and docs/adr/0008-backfill-and-late-arrival-isolation.md)
-- same production schema access as a live run, different warehouse only.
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


def ensure_lock_table(con) -> None:
    cur = con.cursor()
    try:
        cur.execute(
            """
            create table if not exists CONTROL.BACKFILL_LOCK (
                target_trade_date  date not null,
                locked_at          timestamp_ltz not null default current_timestamp(),
                locked_by_run_id   string not null
            )
            """
        )
    finally:
        cur.close()


def ensure_reconciliation_log_table(con) -> None:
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
        cur.execute(
            "alter table CONTROL.RECONCILIATION_LOG add column if not exists target_trade_date date"
        )
    finally:
        cur.close()


def acquire_lock(con, target_trade_date: str, run_id: str) -> bool:
    """Returns True if this run now holds the lock, False if another run already does."""
    ensure_lock_table(con)
    cur = con.cursor()
    try:
        cur.execute(
            """
            insert into CONTROL.BACKFILL_LOCK (target_trade_date, locked_by_run_id)
            select %s, %s
            where not exists (
                select 1 from CONTROL.BACKFILL_LOCK where target_trade_date = %s
            )
            """,
            (target_trade_date, run_id, target_trade_date),
        )
        return cur.rowcount == 1
    finally:
        cur.close()


def release_lock(con, target_trade_date: str, run_id: str) -> None:
    cur = con.cursor()
    try:
        cur.execute(
            "delete from CONTROL.BACKFILL_LOCK where target_trade_date = %s and locked_by_run_id = %s",
            (target_trade_date, run_id),
        )
    finally:
        cur.close()


def reconcile_date(con, target_trade_date: str, window_start: str) -> tuple[bool, int, int, int]:
    """window_start scopes the rejected-row count to THIS run's own insertions.

    AUDIT.REJECTED_TRADES is deliberately never deduplicated --
    correct for a batch processed exactly once, but backfill_dag exists
    specifically to reprocess the SAME date repeatedly, and
    merge_versioned_entity re-derives and re-inserts every currently-losing
    row's rejection on every single invocation (not just deltas). Without
    this scope, a date's rejected_count grows without bound across repeat
    runs while input_count (a fixed RAW total) doesn't, producing a false
    mismatch on the SECOND and every later run for the same date.
    CORE.TRADES_CURRENT
    needs no equivalent scoping: it's a real MERGE target, so re-processing
    naturally updates rows in place rather than duplicating them, and
    accepted_count is correct unscoped. Every classification pass
    re-evaluates ALL of that date's input rows fresh, so "this run's
    rejected count, since window_start" is exactly "how many of this run's
    input rows lost" -- the arithmetic holds regardless of how many prior
    runs already touched this date.
    """
    ensure_reconciliation_log_table(con)

    input_count = scalar(
        con,
        "select count(*) from RAW.TRADES_RAW where raw_payload:trade_date::date = %s",
        (target_trade_date,),
    )
    accepted_count = scalar(
        con, "select count(*) from CORE.TRADES_CURRENT where trade_date = %s", (target_trade_date,)
    )
    rejected_count = scalar(
        con,
        "select count(*) from AUDIT.REJECTED_TRADES where trade_date = %s and rejected_at >= %s",
        (target_trade_date, window_start),
    )

    mismatch = input_count != (accepted_count + rejected_count)

    cur = con.cursor()
    try:
        cur.execute(
            """
            insert into CONTROL.RECONCILIATION_LOG
                (target_trade_date, input_count, accepted_count, rejected_count, mismatch)
            values (%s, %s, %s, %s, %s)
            """,
            (target_trade_date, input_count, accepted_count, rejected_count, mismatch),
        )
    finally:
        cur.close()

    return mismatch, input_count, accepted_count, rejected_count


def check_warehouse_isolation(con, window_start: str) -> list[str]:
    """Returns model_names logged against WH_TRANSFORM since window_start -- should be empty."""
    cur = con.cursor()
    try:
        cur.execute(
            """
            select model_name from CONTROL.PIPELINE_RUN_LOG
            where warehouse_name = 'WH_TRANSFORM' and logged_at >= %s
            """,
            (window_start,),
        )
        return [row[0] for row in cur.fetchall()]
    finally:
        cur.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["acquire", "reconcile", "release"])
    parser.add_argument("--target-trade-date", required=True, help="ISO date, e.g. 2026-08-01.")
    parser.add_argument("--run-id", required=True, help="Airflow run_id (or any unique lock-owner token).")
    parser.add_argument(
        "--window-start",
        default=None,
        help=(
            "Required for `reconcile`: ISO timestamp captured by the caller BEFORE "
            "triggering `dbt build --target backfill`, for the WH_TRANSFORM isolation "
            "check. No default -- defaulting to 'now' at reconcile time would silently "
            "miss every model the backfill's own dbt build just logged, since all of "
            "them were logged strictly before this action runs."
        ),
    )
    parser.add_argument("--role", default="TRANSFORMER")
    parser.add_argument("--warehouse", default="WH_CI")
    return parser


def main() -> None:
    args = build_parser().parse_args()

    con = get_connection(role=args.role, warehouse=args.warehouse)
    try:
        if args.action == "acquire":
            acquired = acquire_lock(con, args.target_trade_date, args.run_id)
            if not acquired:
                print(
                    f"error: target_trade_date={args.target_trade_date} is already locked by another run",
                    file=sys.stderr,
                )
                sys.exit(1)
            print(f"lock acquired: target_trade_date={args.target_trade_date} run_id={args.run_id}")

        elif args.action == "release":
            release_lock(con, args.target_trade_date, args.run_id)
            print(f"lock released: target_trade_date={args.target_trade_date} run_id={args.run_id}")

        elif args.action == "reconcile":
            if not args.window_start:
                print("error: --window-start is required for the reconcile action", file=sys.stderr)
                sys.exit(2)

            mismatch, input_count, accepted_count, rejected_count = reconcile_date(
                con, args.target_trade_date, args.window_start
            )
            print(
                f"target_trade_date={args.target_trade_date} input={input_count} "
                f"accepted={accepted_count} rejected={rejected_count} mismatch={mismatch}"
            )

            leaked_models = check_warehouse_isolation(con, args.window_start)

            failed = False
            if mismatch:
                print(
                    f"error: reconciliation mismatch for target_trade_date={args.target_trade_date}: "
                    f"input={input_count} != accepted({accepted_count}) + rejected({rejected_count})"
                    f" = {accepted_count + rejected_count}",
                    file=sys.stderr,
                )
                failed = True
            if leaked_models:
                print(
                    f"error: WH_TRANSFORM isolation violated -- models logged against WH_TRANSFORM "
                    f"during this backfill's window: {leaked_models}",
                    file=sys.stderr,
                )
                failed = True
            if failed:
                sys.exit(1)
    finally:
        con.close()


if __name__ == "__main__":
    main()
