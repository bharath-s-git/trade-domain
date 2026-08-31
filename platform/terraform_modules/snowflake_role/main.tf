resource "snowflake_account_role" "this" {
  name    = var.name
  comment = var.comment
}

# Schema/table USAGE below doesn't imply database-level access — Snowflake's
# privilege chain requires USAGE on the DATABASE itself independently, for
# anything from a plain SELECT to (as a live task run surfaced) EXECUTE TASK
# on a task owned by this role ("USAGE privilege on the task's schema and
# database must be granted to owner role", error 091089).
resource "snowflake_grant_privileges_to_account_role" "database_usage" {
  account_role_name = snowflake_account_role.this.name
  privileges        = ["USAGE"]

  on_account_object {
    object_type = "DATABASE"
    object_name = var.database
  }
}

locals {
  schema_privileges = { for g in var.granted_schema_privileges : g.schema => g }
  table_privileges  = { for g in var.granted_schema_privileges : g.schema => g if length(g.table_privileges) > 0 }
}

resource "snowflake_grant_privileges_to_account_role" "schema_usage" {
  for_each = local.schema_privileges

  account_role_name = snowflake_account_role.this.name
  privileges        = each.value.schema_privileges

  on_schema {
    schema_name = "\"${var.database}\".\"${each.key}\""
  }
}

# Existing tables at apply time (none yet on first bootstrap — RAW/CORE
# tables are created by later ingestion/dbt runs — but this keeps the role
# correct if re-applied later).
resource "snowflake_grant_privileges_to_account_role" "existing_tables" {
  for_each = local.table_privileges

  account_role_name = snowflake_account_role.this.name
  privileges        = each.value.table_privileges

  on_schema_object {
    all {
      object_type_plural = "TABLES"
      in_schema          = "\"${var.database}\".\"${each.key}\""
    }
  }
}

# Future tables — the mechanism that lets LOADER/TRANSFORMER/REPORTER work
# against tables that don't exist yet, without a follow-up grant.
resource "snowflake_grant_privileges_to_account_role" "future_tables" {
  for_each = local.table_privileges

  account_role_name = snowflake_account_role.this.name
  privileges        = each.value.table_privileges

  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_schema          = "\"${var.database}\".\"${each.key}\""
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "account_privileges" {
  count = length(var.account_privileges) > 0 ? 1 : 0

  account_role_name = snowflake_account_role.this.name
  privileges        = var.account_privileges
  on_account        = true
}

resource "snowflake_grant_privileges_to_account_role" "warehouse_usage" {
  for_each = toset(var.warehouse_usage)

  account_role_name = snowflake_account_role.this.name
  privileges        = ["USAGE"]

  on_account_object {
    object_type = "WAREHOUSE"
    object_name = each.value
  }
}

resource "snowflake_grant_account_role" "to_users" {
  for_each = toset(var.granted_to_users)

  role_name = snowflake_account_role.this.name
  user_name = each.value
}

resource "snowflake_tag_association" "this" {
  for_each = var.tags

  object_identifiers = [snowflake_account_role.this.fully_qualified_name]
  object_type        = "ROLE"
  tag_id             = var.tag_ids[each.key]
  tag_value          = each.value
}
