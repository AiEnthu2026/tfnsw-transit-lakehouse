output "databricks_workspace_url" {
  value = azurerm_databricks_workspace.main.workspace_url
}

output "access_connector_id" {
  value       = azurerm_databricks_access_connector.main.id
  description = "The Azure Resource Manager ID of the Databricks Access Connector."
}

output "key_vault_uri" {
  value = azurerm_key_vault.main.vault_uri
}

output "key_vault_id" {
  value = azurerm_key_vault.main.id
}