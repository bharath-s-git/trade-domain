output "name" {
  value = snowflake_database.this.name
}

output "fully_qualified_name" {
  value = snowflake_database.this.fully_qualified_name
}

output "schema_fully_qualified_names" {
  description = "Fully qualified schema names, keyed by schema name."
  value       = { for k, s in snowflake_schema.this : k => s.fully_qualified_name }
}

output "tag_ids" {
  description = "Fully qualified governance tag object IDs, keyed by tag name (domain/environment/classification/owner)."
  value       = { for k, t in snowflake_tag.governance : k => t.fully_qualified_name }
}
