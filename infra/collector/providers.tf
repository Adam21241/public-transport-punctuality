provider "azurerm" {
  subscription_id = var.subscription_id

  features {
    key_vault {
      # Keep a deleted vault recoverable for the soft-delete period.
      purge_soft_delete_on_destroy = false
    }
    resource_group {
      # Never delete a resource group that still holds resources Terraform doesn't know about.
      prevent_deletion_if_contains_resources = true
    }
  }
}
