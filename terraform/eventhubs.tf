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

resource "azurerm_eventhub_authorization_rule" "producer" {
  count               = var.enable_streaming ? 1 : 0
  name                = "capture-send"
  namespace_name      = azurerm_eventhub_namespace.main[0].name
  eventhub_name       = azurerm_eventhub.vehicle_positions[0].name
  resource_group_name = azurerm_resource_group.main.name
  send                = true
  listen              = false
  manage              = false
}

resource "azurerm_eventhub_authorization_rule" "consumer" {
  count               = var.enable_streaming ? 1 : 0
  name                = "spark-listen"
  namespace_name      = azurerm_eventhub_namespace.main[0].name
  eventhub_name       = azurerm_eventhub.vehicle_positions[0].name
  resource_group_name = azurerm_resource_group.main.name
  send                = false
  listen              = true
  manage              = false
}

resource "azurerm_eventhub_consumer_group" "spark_bronze" {
  count               = var.enable_streaming ? 1 : 0
  name                = "spark-bronze"
  namespace_name      = azurerm_eventhub_namespace.main[0].name
  eventhub_name       = azurerm_eventhub.vehicle_positions[0].name
  resource_group_name = azurerm_resource_group.main.name
}

resource "azurerm_key_vault_secret" "eventhub_send" {
  count        = var.enable_streaming ? 1 : 0
  name         = "eventhub-send-connection-string"
  value        = azurerm_eventhub_authorization_rule.producer[0].primary_connection_string
  key_vault_id = azurerm_key_vault.main.id
  depends_on   = [azurerm_role_assignment.self_keyvault_admin]
}

resource "azurerm_key_vault_secret" "eventhub_listen" {
  count        = var.enable_streaming ? 1 : 0
  name         = "eventhub-listen-connection-string"
  value        = azurerm_eventhub_authorization_rule.consumer[0].primary_connection_string
  key_vault_id = azurerm_key_vault.main.id
  depends_on   = [azurerm_role_assignment.self_keyvault_admin]
}

resource "azurerm_eventhub" "vehicle_positions_test" {
  count             = var.enable_streaming ? 1 : 0
  name              = "vehicle-positions-test"
  namespace_id      = azurerm_eventhub_namespace.main[0].id
  partition_count   = 2
  message_retention = 1
}

resource "azurerm_eventhub_authorization_rule" "test_send_listen" {
  count               = var.enable_streaming ? 1 : 0
  name                = "integration-test"
  namespace_name      = azurerm_eventhub_namespace.main[0].name
  eventhub_name       = azurerm_eventhub.vehicle_positions_test[0].name
  resource_group_name = azurerm_resource_group.main.name
  send                = true
  listen              = true
  manage              = false
}

resource "azurerm_key_vault_secret" "eventhub_test" {
  count        = var.enable_streaming ? 1 : 0
  name         = "eventhub-test-connection-string"
  value        = azurerm_eventhub_authorization_rule.test_send_listen[0].primary_connection_string
  key_vault_id = azurerm_key_vault.main.id
  depends_on   = [azurerm_role_assignment.self_keyvault_admin]
}