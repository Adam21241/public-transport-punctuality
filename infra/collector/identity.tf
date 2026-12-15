# User-assigned identity, created before the VM so its permissions are
# already in place when the VM boots for the first time.
resource "azurerm_user_assigned_identity" "collector" {
  name                = "id-${local.prefix}-collector"
  resource_group_name = azurerm_resource_group.collector.name
  location            = azurerm_resource_group.collector.location
  tags                = local.tags
}

# The VM may write to the raw container only (not to the whole account).
resource "azurerm_role_assignment" "collector_blob" {
  scope                = azurerm_storage_container.raw.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.collector.principal_id
}

# The VM may read secrets, not change them.
resource "azurerm_role_assignment" "collector_kv" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.collector.principal_id
}
