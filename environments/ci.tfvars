environment = "ci"

# CI/clone data is ephemeral by design — minimal retention everywhere.
retention_days = {
  RAW     = 1
  STAGING = 1
  CORE    = 1
  MART    = 1
  AUDIT   = 1
  CONTROL = 1
}

resource_monitor_credit_quota = 10
transform_warehouse_size      = "XSMALL"
