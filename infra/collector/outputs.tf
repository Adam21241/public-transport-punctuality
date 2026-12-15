output "vm_public_ip" {
  value = azurerm_public_ip.collector.ip_address
}

output "ssh_command" {
  value = "ssh ${var.admin_username}@${azurerm_public_ip.collector.ip_address}"
}

output "storage_account_name" {
  value = azurerm_storage_account.data.name
}

output "key_vault_name" {
  value = azurerm_key_vault.main.name
}

output "set_api_key_command" {
  description = "Run once after apply. The key never goes through Terraform."
  value       = "az keyvault secret set --vault-name ${azurerm_key_vault.main.name} --name ztm-api-key --value \"<your ZTM API key>\" --output none"
}
