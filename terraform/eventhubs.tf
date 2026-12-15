resource "azurerm_eventhub_namespace" "main" {
  count               = var.enable_streaming ? 1 : 0
  name                = "evhns-${var.project_name}-${var.environment}-${random_string.storage_suffix.result}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "Standard"
  capacity            = 1
}

resource "azurerm_eventhub" "vehicle_positions" {
  count             = var.enable_streaming ? 1 : 0
  name              = "vehicle-positions"
  namespace_id      = azurerm_eventhub_namespace.main[0].id
  partition_count   = var.eventhub_partition_count
  message_retention = var.eventhub_retention_days
}