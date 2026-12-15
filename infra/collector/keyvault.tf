# Holds the ZTM API key. The secret value is set by hand after apply
# (az keyvault secret set ...), so it never appears in Terraform state or git.
resource "azurerm_key_vault" "main" {
  name                = "kv-${local.prefix}-${random_string.suffix.result}"
  resource_group_name = azurerm_resource_group.data.name
  location            = azurerm_resource_group.data.location
  tenant_id           = data.azurerm_client_config.current.tenant_id
  sku_name            = "standard"

  rbac_authorization_enabled = true # access via Azure roles, no access policies
  soft_delete_retention_days = 7
  purge_protection_enabled   = false

  tags = local.tags
}

# You: may set and read secrets.
resource "azurerm_role_assignment" "me_kv_secrets_officer" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}
