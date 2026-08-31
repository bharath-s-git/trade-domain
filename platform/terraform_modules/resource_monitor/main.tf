resource "snowflake_resource_monitor" "this" {
  name            = var.name
  credit_quota    = var.credit_quota
  frequency       = var.frequency
  start_timestamp = var.start_timestamp
  notify_triggers = var.notify_at_percents
  suspend_trigger = var.suspend_at_percent
  notify_users    = var.notify_users
}
