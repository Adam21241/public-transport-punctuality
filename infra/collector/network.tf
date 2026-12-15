resource "azurerm_virtual_network" "collector" {
  name                = "vnet-${local.prefix}-collector"
  resource_group_name = azurerm_resource_group.collector.name
  location            = azurerm_resource_group.collector.location
  address_space       = ["10.20.0.0/16"]
  tags                = local.tags
}

resource "azurerm_subnet" "collector" {
  name                 = "snet-collector"
  resource_group_name  = azurerm_resource_group.collector.name
  virtual_network_name = azurerm_virtual_network.collector.name
  address_prefixes     = ["10.20.1.0/24"]
}

# Inbound: only SSH, only from your IP. Outbound (ZTM API, Azure): allowed by default.
resource "azurerm_network_security_group" "collector" {
  name                = "nsg-${local.prefix}-collector"
  resource_group_name = azurerm_resource_group.collector.name
  location            = azurerm_resource_group.collector.location
  tags                = local.tags

  security_rule {
    name                       = "allow-ssh-from-owner"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "22"
    source_address_prefix      = var.ssh_allowed_cidr
    destination_address_prefix = "*"
  }
}

resource "azurerm_subnet_network_security_group_association" "collector" {
  subnet_id                 = azurerm_subnet.collector.id
  network_security_group_id = azurerm_network_security_group.collector.id
}

# Needed for outbound internet (new VNets get no default outbound access) and for SSH.
resource "azurerm_public_ip" "collector" {
  name                = "pip-${local.prefix}-collector"
  resource_group_name = azurerm_resource_group.collector.name
  location            = azurerm_resource_group.collector.location
  allocation_method   = "Static"
  sku                 = "Standard"
  tags                = local.tags
}

resource "azurerm_network_interface" "collector" {
  name                = "nic-${local.prefix}-collector"
  resource_group_name = azurerm_resource_group.collector.name
  location            = azurerm_resource_group.collector.location
  tags                = local.tags

  ip_configuration {
    name                          = "primary"
    subnet_id                     = azurerm_subnet.collector.id
    private_ip_address_allocation = "Dynamic"
    public_ip_address_id          = azurerm_public_ip.collector.id
  }
}
