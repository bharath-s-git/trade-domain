variable "name" {
  type        = string
  description = "Warehouse name."
}

variable "size" {
  type        = string
  description = "Snowflake warehouse_size, e.g. XSMALL, SMALL."
  default     = "XSMALL"
}

variable "auto_suspend" {
  type    = number
  default = 60
}

variable "auto_resume" {
  type    = bool
  default = true
}

variable "resource_monitor" {
  type        = string
  description = "Name of a resource_monitor module output to attach, or null."
  default     = null
}

variable "min_cluster_count" {
  type    = number
  default = 1
}

variable "max_cluster_count" {
  type    = number
  default = 1
}

variable "scaling_policy" {
  type    = string
  default = "STANDARD"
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
