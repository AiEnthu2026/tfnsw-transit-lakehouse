resource "azurerm_resource_group" "main" {
  name     = "rg-${var.project_name}-${var.environment}"
  location = var.location

  tags = {
    project     = var.project_name
    environment = var.environment
    managed_by  = "terraform"
  }
}

resource "random_string" "storage_suffix" {
  length  = 6
  special = false
  upper   = false
}

data "azurerm_client_config" "current" {}
