# Reusable database + tag-classified schema layout.
#
# Governance tag objects (domain/environment/classification/owner) are created
# once inside var.tag_definition_schema and associated to the database and
# every schema, so ownership/classification is queryable via
# INFORMATION_SCHEMA.TAG_REFERENCES rather than only living in Terraform state.

resource "snowflake_database" "this" {
  name    = var.name
  comment = var.comment
}

resource "snowflake_schema" "this" {
  for_each = toset(var.schemas)

  database                    = snowflake_database.this.name
  name                        = each.value
  data_retention_time_in_days = lookup(var.retention_days, each.value, null)
}

locals {
  tag_values = {
    domain         = var.tags.domain
    environment    = var.tags.environment
    classification = var.tags.classification
    owner          = var.tags.owner
  }
}

resource "snowflake_tag" "governance" {
  for_each = local.tag_values

  database = snowflake_database.this.name
  schema   = var.tag_definition_schema
  name     = "TAG_${upper(each.key)}"
  comment  = "Governance tag: ${each.key}"

  depends_on = [snowflake_schema.this]
}

resource "snowflake_tag_association" "database" {
  for_each = local.tag_values

  object_identifiers = [snowflake_database.this.fully_qualified_name]
  object_type        = "DATABASE"
  tag_id             = snowflake_tag.governance[each.key].fully_qualified_name
  tag_value          = each.value
}

resource "snowflake_tag_association" "schemas" {
  for_each = local.tag_values

  object_identifiers = [for s in snowflake_schema.this : s.fully_qualified_name]
  object_type        = "SCHEMA"
  tag_id             = snowflake_tag.governance[each.key].fully_qualified_name
  tag_value          = each.value
}
