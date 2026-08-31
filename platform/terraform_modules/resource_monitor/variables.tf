variable "name" {
  type        = string
  description = "Resource monitor name."
}

variable "credit_quota" {
  type        = number
  description = "Monthly credit quota."
}

variable "frequency" {
  type    = string
  default = "MONTHLY"
}

variable "start_timestamp" {
  type        = string
  description = "Snowflake START_TIMESTAMP value; the literal \"IMMEDIATELY\" or a specific timestamp."
  default     = "IMMEDIATELY"
}

variable "notify_at_percents" {
  type        = list(number)
  description = "Percent-of-quota thresholds that send a notification (no suspend)."
  default     = [75, 90]
}

variable "suspend_at_percent" {
  type        = number
  description = "Percent-of-quota threshold that suspends warehouses assigned to this monitor."
  default     = 100
}

variable "notify_users" {
  type    = list(string)
  default = []
}
