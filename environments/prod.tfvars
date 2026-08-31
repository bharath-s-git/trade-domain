environment = "prod"

retention_days = {
  RAW     = 7
  STAGING = 1
  CORE    = 7
  MART    = 1
  AUDIT   = 90
  CONTROL = 30
}

resource_monitor_credit_quota = 100
transform_warehouse_size      = "XSMALL"
transform_max_cluster_count   = 1
