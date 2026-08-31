variable "name" {
  type        = string
  description = "Database name."
}

variable "schemas" {
  type        = list(string)
  description = "Schema names to create within the database."
}

variable "retention_days" {
  type        = map(number)
  description = "Time Travel data retention (days), keyed by schema name."
}

variable "tags" {
  type = object({
    domain         = string
    environment    = string
    classification = string
    owner          = string
  })
  description = "Governance tag values applied to the database and every schema it contains."
}

variable "tag_definition_schema" {
  type        = string
  description = "Schema (must be a member of var.schemas) that will hold the governance tag object definitions."
}

variable "comment" {
  type    = string
  default = null
}
