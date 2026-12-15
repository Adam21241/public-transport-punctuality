# ADLS Gen2 account for raw data - later read by Databricks / Unity Catalog.
resource "azurerm_storage_account" "data" {
  name                = "st${local.prefix}data${random_string.suffix.result}"
  resource_group_name = azurerm_resource_group.data.name
  location            = azurerm_resource_group.data.location

  account_kind             = "StorageV2"
  account_tier             = "Standard"
  account_replication_type = "LRS"
  is_hns_enabled           = true # hierarchical namespace = ADLS Gen2

  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false

  tags = local.tags

  # The data must outlive any mistake in this configuration.
  lifecycle {
    prevent_destroy = true
  }
}

resource "azurerm_storage_container" "raw" {
  name                  = "raw"
  storage_account_id    = azurerm_storage_account.data.id
  container_access_type = "private"
}
