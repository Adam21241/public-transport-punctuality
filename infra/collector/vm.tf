locals {
  # Files placed on the VM by cloud-init (path on VM => source in this repo).
  vm_files = {
    "/opt/ptp/collector.py" = {
      mode    = "0755"
      content = filebase64("${path.module}/../../ingestion/collector.py")
    }
    "/opt/ptp/get-secret.sh" = {
      mode    = "0755"
      content = filebase64("${path.module}/vm/get-secret.sh")
    }
    "/opt/ptp/run-collector.sh" = {
      mode    = "0755"
      content = filebase64("${path.module}/vm/run-collector.sh")
    }
    "/opt/ptp/ship.sh" = {
      mode    = "0755"
      content = filebase64("${path.module}/vm/ship.sh")
    }
    "/etc/systemd/system/ztm-collector.service" = {
      mode    = "0644"
      content = filebase64("${path.module}/vm/ztm-collector.service")
    }
    "/etc/systemd/system/ztm-ship.service" = {
      mode    = "0644"
      content = filebase64("${path.module}/vm/ztm-ship.service")
    }
    "/etc/systemd/system/ztm-ship.timer" = {
      mode    = "0644"
      content = filebase64("${path.module}/vm/ztm-ship.timer")
    }
  }

  # Non-secret settings read by the scripts on the VM.
  vm_config_env = <<-EOT
    KEY_VAULT_NAME=${azurerm_key_vault.main.name}
    IDENTITY_CLIENT_ID=${azurerm_user_assigned_identity.collector.client_id}
    STORAGE_ACCOUNT=${azurerm_storage_account.data.name}
    CONTAINER=${azurerm_storage_container.raw.name}
  EOT

  # cloud-init config built as data and rendered with yamlencode, so the YAML
  # indentation is always valid (a text template is easy to break).
  cloud_init = join("\n", ["#cloud-config", yamlencode({
    package_update = true
    packages       = ["python3-requests"]

    users = [
      "default",
      { name = "ptp", system = true, shell = "/usr/sbin/nologin" },
    ]

    write_files = concat(
      [{ path = "/etc/ptp/config.env", permissions = "0644", content = local.vm_config_env }],
      [for path, f in local.vm_files : {
        path        = path
        permissions = f.mode
        encoding    = "b64"
        content     = f.content
      }],
    )

    runcmd = [
      ["bash", "-c", "curl -fsSL https://aka.ms/downloadazcopy-v10-linux -o /tmp/azcopy.tgz && tar -xzf /tmp/azcopy.tgz -C /tmp && install -m 0755 /tmp/azcopy_linux_amd64_*/azcopy /usr/local/bin/azcopy"],
      ["systemctl", "daemon-reload"],
      ["systemctl", "enable", "--now", "ztm-collector.service", "ztm-ship.timer"],
    ]
  })])
}

resource "azurerm_linux_virtual_machine" "collector" {
  name                  = "vm-${local.prefix}-collector"
  resource_group_name   = azurerm_resource_group.collector.name
  location              = azurerm_resource_group.collector.location
  size                  = var.vm_size
  network_interface_ids = [azurerm_network_interface.collector.id]

  admin_username                  = var.admin_username
  disable_password_authentication = true
  admin_ssh_key {
    username   = var.admin_username
    public_key = file(pathexpand(var.ssh_public_key_path))
  }

  os_disk {
    name                 = "osdisk-${local.prefix}-collector"
    caching              = "ReadWrite"
    storage_account_type = "Standard_LRS" # cheapest disk; the collector barely touches it
    disk_size_gb         = 30
  }

  source_image_reference {
    publisher = "Canonical"
    offer     = "ubuntu-24_04-lts"
    sku       = "server"
    version   = "latest"
  }

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.collector.id]
  }

  # Serial console + boot screenshots for debugging without SSH (managed storage, no extra account).
  boot_diagnostics {}

  # Changing any deployed file rebuilds the VM - it holds no state worth keeping
  # beyond the last hour, which ship.sh has already uploaded.
  custom_data = base64encode(local.cloud_init)

  tags = local.tags

  depends_on = [
    azurerm_role_assignment.collector_blob,
    azurerm_role_assignment.collector_kv,
  ]
}
