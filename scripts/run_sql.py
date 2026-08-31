#!/usr/bin/env python3
"""Run a .sql file against Snowflake.

Same connection convention as load_to_snowflake.py and the Terraform
provider (SNOWFLAKE_ORGANIZATION_NAME / SNOWFLAKE_ACCOUNT_NAME /
SNOWFLAKE_USER / SNOWFLAKE_PASSWORD or SNOWFLAKE_PRIVATE_KEY). The whole
file is sent to Snowflake in one uncounted multi-statement execute()
(num_statements=0), so Snowflake's own server-side parser does the
statement splitting — not the connector's client-side split_statements(),
which doesn't understand a bare `CREATE TASK ... AS BEGIN ... END`
scripting block and fragments it at its internal statement terminators.

This is the automation path for the admin-role bootstrap/DDL scripts this
project ships outside Terraform and dbt (raw_ddl.sql,
raw_quarantine_ddl.sql/stream_task_consume.sql, and every other SQL file
under snowflake_setup/) — the same one the Airflow DAGs and CI are meant to
call, not a manual-paste-into-Snowsight shortcut.

Usage:
  python scripts/run_sql.py --file snowflake_setup/raw_quarantine_ddl.sql
  python scripts/run_sql.py --file domains/trade_platform/snowflake_native/stream_task_consume.sql
  python scripts/run_sql.py --role TRANSFORMER --sql "DROP TASK TRADE_PLATFORM.RAW.CONSUME_TRADES_TASK"

`{{ENV_VAR_NAME}}` placeholders in the SQL text are substituted from the
calling shell's environment before execution -- e.g. native_alerts.sql
uses `{{ALERT_EMAIL}}` for its SYSTEM$SEND_EMAIL recipient, the same
ALERT_EMAIL env var the Airflow DAGs already read, rather than a literal
address hardcoded into a tracked file. Double-curly-brace syntax
(matching this repo's existing Jinja-style templates, e.g.
profiles/profiles.yml.template) deliberately avoids `$`-based syntax,
which would collide with Snowflake's own `$$...$$` string-literal
dollar-quoting in some DDL.

An optional `{{VAR_NAME:default}}` form supplies a fallback when the env
var isn't set, for values that have a reasonable default (e.g.
`{{FRESHNESS_SLA_MINUTES:120}}`) -- values with no sensible default (like
an email address) should keep the bare `{{VAR_NAME}}` form, which fails
loudly instead of silently picking something.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

import snowflake.connector

_ENV_PLACEHOLDER = re.compile(r"\{\{([A-Z_][A-Z0-9_]*)(?::([^{}]*))?\}\}")


def substitute_env_vars(sql_text: str) -> str:
    def replace(match: re.Match) -> str:
        var_name, default = match.group(1), match.group(2)
        if var_name in os.environ:
            return os.environ[var_name]
        if default is not None:
            return default
        print(f"error: SQL references {{{{{var_name}}}}} but {var_name} is not set", file=sys.stderr)
        sys.exit(1)

    return _ENV_PLACEHOLDER.sub(replace, sql_text)


def get_connection(role: str, warehouse: str, database: str, schema: str | None):
    org = os.environ["SNOWFLAKE_ORGANIZATION_NAME"]
    account_name = os.environ["SNOWFLAKE_ACCOUNT_NAME"]
    user = os.environ["SNOWFLAKE_USER"]

    kwargs = dict(account=f"{org}-{account_name}", user=user, role=role, warehouse=warehouse, database=database)
    if schema:
        kwargs["schema"] = schema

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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--file", help="Path to a .sql file.")
    source.add_argument("--sql", help="A literal SQL statement (or ;-separated statements) to run instead of --file.")
    parser.add_argument("--role", default="ACCOUNTADMIN")
    parser.add_argument(
        "--warehouse",
        default="COMPUTE_WH",
        help="Every trial account ships a default COMPUTE_WH; some session-bound reads (e.g. tag lookups) need an active warehouse even for otherwise-compute-light DDL.",
    )
    parser.add_argument("--database", default="TRADE_PLATFORM")
    parser.add_argument("--schema", default=None)
    return parser


def main() -> None:
    args = build_parser().parse_args()

    if args.file:
        sql_path = Path(args.file)
        if not sql_path.exists():
            print(f"error: {sql_path} does not exist", file=sys.stderr)
            sys.exit(1)
        sql_text = sql_path.read_text()
        label = str(sql_path)
    else:
        sql_text = args.sql
        label = "--sql"

    sql_text = substitute_env_vars(sql_text)

    con = get_connection(role=args.role, warehouse=args.warehouse, database=args.database, schema=args.schema)
    try:
        print(f"Running {label} as role={args.role} warehouse={args.warehouse} ...")
        cur = con.cursor()
        try:
            # num_statements=0 (uncounted) hands the whole file to Snowflake's
            # own server-side parser for splitting, rather than the connector's
            # client-side split_statements() — which is naive about bare
            # BEGIN...END scripting blocks (e.g. a multi-statement CREATE TASK
            # body) and fragments them at their internal statement terminators.
            cur.execute(sql_text, num_statements=0)
            while True:
                rows = cur.fetchall()
                for row in rows:
                    print(" ", row)
                if cur.nextset() is None:
                    break
        finally:
            cur.close()
    finally:
        con.close()
    print("Done.")


if __name__ == "__main__":
    main()
