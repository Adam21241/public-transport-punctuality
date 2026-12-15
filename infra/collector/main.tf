locals {
  prefix = "ptp"

  tags = {
    project    = "public-transport-punctuality"
    owner      = "adam21241"
    managed-by = "terraform"
    stage      = "0-collector"
  }
}

data "azurerm_client_config" "current" {}

# Storage account and Key Vault names are global - add a stable random suffix.
resource "random_string" "suffix" {
  length  = 6
  upper   = false
  special = false
}

# Long-lived: raw data, secrets, logs. Survives rebuilding the collector.
resource "azurerm_resource_group" "data" {
  name     = "rg-${local.prefix}-data"
  location = var.location
  tags     = local.tags
}

# Disposable: the VM and its network. Safe to destroy and recreate.
resource "azurerm_resource_group" "collector" {
  name     = "rg-${local.prefix}-collector"
  location = var.location
  tags     = local.tags
}
