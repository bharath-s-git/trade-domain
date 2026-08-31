output "database_name" {
  value = module.database.name
}

output "schema_fully_qualified_names" {
  value = module.database.schema_fully_qualified_names
}

output "warehouse_names" {
  value = {
    ingest    = module.wh_ingest.name
    transform = module.wh_transform.name
    ci        = module.wh_ci.name
  }
}

output "role_names" {
  value = {
    loader      = module.role_loader.name
    transformer = module.role_transformer.name
    reporter    = module.role_reporter.name
    ci_service  = module.role_ci_service.name
  }
}

output "resource_monitor_name" {
  value = module.resource_monitor.name
}
