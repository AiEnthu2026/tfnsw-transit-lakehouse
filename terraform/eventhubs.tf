resource "azurerm_eventhub_namespace" "main" {
  count               = var.enable_streaming ? 1 : 0
  name                = "evhns-${var.project_name}-${var.environment}-${random_string.storage_suffix.result}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "Standard"
  capacity            = 1
}

locals {
  stream_feeds = var.enable_streaming ? yamldecode(file("${path.module}/../config/streaming_feeds.yml")).feeds : {}
}

resource "azurerm_eventhub" "feed" {
  for_each          = local.stream_feeds
  name              = each.value.topic
  namespace_id      = azurerm_eventhub_namespace.main[0].id
  partition_count   = var.eventhub_partition_count
  message_retention = var.eventhub_retention_days
}

resource "azurerm_eventhub_authorization_rule" "send" {
  for_each            = local.stream_feeds
  name                = "${each.value.topic}-send"
  namespace_name      = azurerm_eventhub_namespace.main[0].name
  eventhub_name       = azurerm_eventhub.feed[each.key].name
  resource_group_name = azurerm_resource_group.main.name
  send                = true
  listen              = false
  manage              = false
}

resource "azurerm_eventhub_authorization_rule" "listen" {
  for_each            = local.stream_feeds
  name                = "${each.value.topic}-listen"
  namespace_name      = azurerm_eventhub_namespace.main[0].name
  eventhub_name       = azurerm_eventhub.feed[each.key].name
  resource_group_name = azurerm_resource_group.main.name
  send                = false
  listen              = true
  manage              = false
}

resource "azurerm_key_vault_secret" "send" {
  for_each     = local.stream_feeds
  name         = "eventhub-${each.value.topic}-send"
  value        = azurerm_eventhub_authorization_rule.send[each.key].primary_connection_string
  key_vault_id = azurerm_key_vault.main.id
  depends_on   = [azurerm_role_assignment.self_keyvault_admin]
}

resource "azurerm_key_vault_secret" "listen" {
  for_each     = local.stream_feeds
  name         = "eventhub-${each.value.topic}-listen"
  value        = azurerm_eventhub_authorization_rule.listen[each.key].primary_connection_string
  key_vault_id = azurerm_key_vault.main.id
  depends_on   = [azurerm_role_assignment.self_keyvault_admin]
}

moved {
  from = azurerm_eventhub.vehicle_positions[0]
  to   = azurerm_eventhub.feed["vehicle_positions"]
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