variable "environment" {
  type        = string
  description = "Deployment environment: dev, ci, or prod."
}

variable "database_name" {
  type    = string
  default = "TRADE_PLATFORM"
}

variable "bootstrap_warehouse" {
  type        = string
  description = "Warehouse the ACCOUNTADMIN bootstrap session uses to run session-bound reads (e.g. tag-reference lookups) during this apply, before WH_INGEST/WH_TRANSFORM/WH_CI exist. Every new Snowflake trial account ships a default COMPUTE_WH."
  default     = "COMPUTE_WH"
}

variable "retention_days" {
  type        = map(number)
  description = "Time Travel retention (days) per schema: RAW, STAGING, CORE, MART, AUDIT, CONTROL."
}

variable "owner_tag" {
  type        = string
  description = "Accountable owner recorded on every tagged object (team name, not an individual)."
  default     = "trade-platform-team"
}

variable "domain_tag" {
  type    = string
  default = "trade"
}

variable "resource_monitor_credit_quota" {
  type    = number
  default = 25
}

variable "resource_monitor_notify_users" {
  type    = list(string)
  default = []
}

variable "transform_warehouse_size" {
  type    = string
  default = "XSMALL"
}

variable "transform_min_cluster_count" {
  type    = number
  default = 1
}

variable "transform_max_cluster_count" {
  type    = number
  default = 1
}

variable "transform_scaling_policy" {
  type    = string
  default = "STANDARD"
}

variable "loader_users" {
  type    = list(string)
  default = []
}

variable "transformer_users" {
  type    = list(string)
  default = []
}

variable "reporter_users" {
  type    = list(string)
  default = []
}

variable "ci_service_users" {
  type    = list(string)
  default = []
}

variable "alert_notification_emails" {
  type        = list(string)
  description = "Recipients for the native Snowflake ALERTs (SYSTEM$SEND_EMAIL). Each address needs a verified email on its Snowflake user, or delivery fails at alert-fire time even though the alert itself ran. Deliberately never set in a tracked .tfvars file (this repo is public) -- set via `export TF_VAR_alert_notification_emails='[\"you@example.com\"]'` in your gitignored .env instead."
  default     = []
}
