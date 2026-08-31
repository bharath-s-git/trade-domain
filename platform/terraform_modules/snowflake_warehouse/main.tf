resource "snowflake_warehouse" "this" {
  name              = var.name
  warehouse_size    = var.size
  auto_suspend      = var.auto_suspend
  auto_resume       = var.auto_resume ? "true" : "false"
  resource_monitor  = var.resource_monitor
  min_cluster_count = var.min_cluster_count
  max_cluster_count = var.max_cluster_count
  scaling_policy    = var.scaling_policy
  comment           = var.comment
}

resource "snowflake_tag_association" "this" {
  for_each = var.tags

  object_identifiers = [snowflake_warehouse.this.fully_qualified_name]
  object_type        = "WAREHOUSE"
  tag_id             = var.tag_ids[each.key]
  tag_value          = each.value
}
