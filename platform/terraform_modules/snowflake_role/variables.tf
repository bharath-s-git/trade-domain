variable "name" {
  type        = string
  description = "Account role name."
}

variable "database" {
  type        = string
  description = "Database that var.granted_schema_privileges is scoped to."
}

variable "granted_schema_privileges" {
  description = <<-EOT
    Per-schema grants. `schema_privileges` are granted on the schema object
    itself (e.g. USAGE). `table_privileges`, if non-empty, are granted on
    every existing table in the schema AND on future tables created in it
    (so newly created tables inherit access without a follow-up grant).
  EOT
  type = list(object({
    schema            = string
    schema_privileges = optional(list(string), ["USAGE"])
    table_privileges  = optional(list(string), [])
  }))
  default = []
}

variable "account_privileges" {
  type        = list(string)
  description = "Account-level (global) privileges, e.g. EXECUTE TASK, EXECUTE ALERT — not scoped to any one database/schema/warehouse object."
  default     = []
}

variable "warehouse_usage" {
  type        = list(string)
  description = "Warehouse names this role is granted USAGE on."
  default     = []
}

variable "granted_to_users" {
  type    = list(string)
  default = []
}

variable "comment" {
  type    = string
  default = null
}

variable "tag_ids" {
  type        = map(string)
  description = "Fully qualified tag IDs (snowflake_database module's tag_ids output), keyed by tag name."
  default     = {}
}

variable "tags" {
  type        = map(string)
  description = "Tag values to associate; keys must be a subset of the keys in var.tag_ids."
  default     = {}
}
