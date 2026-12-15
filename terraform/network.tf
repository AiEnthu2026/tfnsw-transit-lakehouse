resource "azurerm_network_security_perimeter" "main" {
  name                = "nsp-${var.project_name}-${var.environment}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location

  tags = {
    project     = var.project_name
    environment = var.environment
    managed_by  = "terraform"
  }
}

resource "azurerm_network_security_perimeter_profile" "databricks" {
  name                          = "databricks-profile"
  network_security_perimeter_id = azurerm_network_security_perimeter.main.id
}

resource "azurerm_network_security_perimeter_access_rule" "allow_databricks_serverless" {
  name                                  = "allow-databricks-serverless"
  direction                             = "Inbound"
  network_security_perimeter_profile_id = azurerm_network_security_perimeter_profile.databricks.id

  service_tags = [
    "AzureDatabricksServerless.AustraliaEast",
  ]
}

resource "azurerm_network_security_perimeter_association" "storage" {
  name                                  = "storage-assoc"
  resource_id                           = azurerm_storage_account.main.id
  access_mode                           = "Learning"
  network_security_perimeter_profile_id = azurerm_network_security_perimeter_profile.databricks.id
}

resource "azurerm_network_security_perimeter_association" "keyvault" {
  name                                  = "keyvault-assoc"
  resource_id                           = azurerm_key_vault.main.id
  access_mode                           = "Enforced"
  network_security_perimeter_profile_id = azurerm_network_security_perimeter_profile.databricks.id
}

resource "azurerm_network_security_perimeter_access_rule" "allow_own_ip" {
  name                                  = "allow-own-ip"
  direction                             = "Inbound"
  network_security_perimeter_profile_id = azurerm_network_security_perimeter_profile.databricks.id

  address_prefixes = [for ip in var.allowed_ip_ranges : "${ip}/32"]
}

resource "azurerm_network_security_perimeter_access_rule" "allow_databricks_control_plane" {
  name                                  = "allow-databricks-control-plane"
  direction                             = "Inbound"
  network_security_perimeter_profile_id = azurerm_network_security_perimeter_profile.databricks.id
  address_prefixes                      = var.databricks_control_plane_nat_ips
}