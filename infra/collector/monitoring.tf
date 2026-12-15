# "No new data" alert.
# Storage *metrics* are not emitted when nothing happens, so a metric alert like
# "writes < 1" would never fire. Instead: blob write logs -> Log Analytics, and a
# log query alert that counts successful writes; a count of 0 fires the alert.

resource "azurerm_log_analytics_workspace" "main" {
  name                = "log-${local.prefix}-${random_string.suffix.result}"
  resource_group_name = azurerm_resource_group.data.name
  location            = azurerm_resource_group.data.location
  sku                 = "PerGB2018"
  retention_in_days   = 30
  daily_quota_gb      = 0.1 # hard cap on ingestion cost; expected use is a few KB/day
  tags                = local.tags
}

resource "azurerm_monitor_diagnostic_setting" "blob_writes" {
  name                       = "blob-writes-to-log-analytics"
  target_resource_id         = "${azurerm_storage_account.data.id}/blobServices/default"
  log_analytics_workspace_id = azurerm_log_analytics_workspace.main.id

  enabled_log {
    category = "StorageWrite"
  }
}

resource "azurerm_monitor_action_group" "owner_email" {
  name                = "ag-${local.prefix}-owner-email"
  resource_group_name = azurerm_resource_group.data.name
  short_name          = "ptp-owner"
  tags                = local.tags

  email_receiver {
    name                    = "owner"
    email_address           = var.alert_email
    use_common_alert_schema = true
  }
}

resource "azurerm_monitor_scheduled_query_rules_alert_v2" "no_new_data" {
  name                = "alert-${local.prefix}-no-new-data"
  resource_group_name = azurerm_resource_group.data.name
  location            = azurerm_resource_group.data.location
  description         = "No file written to the raw container for ${var.no_data_window}: the collector or the hourly upload is down."
  severity            = 2

  scopes               = [azurerm_log_analytics_workspace.main.id]
  evaluation_frequency = "PT1H"
  window_duration      = var.no_data_window

  criteria {
    query                   = <<-KQL
      StorageBlobLogs
      | where Category == "StorageWrite" and StatusText == "Success"
    KQL
    time_aggregation_method = "Count"
    operator                = "LessThan"
    threshold               = 1

    failing_periods {
      minimum_failing_periods_to_trigger_alert = 1
      number_of_evaluation_periods             = 1
    }
  }

  action {
    action_groups = [azurerm_monitor_action_group.owner_email.id]
  }

  auto_mitigation_enabled = true # resolves itself once data flows again
  # The StorageBlobLogs table only exists after the first log arrives.
  skip_query_validation = true

  tags = local.tags

  depends_on = [azurerm_monitor_diagnostic_setting.blob_writes]
}
