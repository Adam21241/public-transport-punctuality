variable "subscription_id" {
  description = "Azure subscription for the project (public-transport-punctuality)."
  type        = string
  default     = "eea8c313-91cd-4ab8-aa4d-c2155415794c"
}

variable "location" {
  description = "Azure region. West Europe refuses new customers; North Europe also hosts Databricks."
  type        = string
  default     = "northeurope"
}

variable "ssh_allowed_cidr" {
  description = "Your public IP as CIDR, e.g. 203.0.113.10/32 (curl -s ifconfig.me). Only this address can SSH to the VM."
  type        = string

  validation {
    condition     = can(cidrnetmask(var.ssh_allowed_cidr))
    error_message = "Use CIDR notation, e.g. 203.0.113.10/32."
  }
}

variable "ssh_public_key_path" {
  description = "Public SSH key for the VM admin user. Only the public key leaves your machine."
  type        = string
  default     = "~/.ssh/id_rsa.pub"
}

variable "admin_username" {
  description = "Admin user on the VM."
  type        = string
  default     = "azureuser"
}

variable "vm_size" {
  description = "VM size. The collector needs very little: 1 vCPU, 0.5 GB RAM is enough."
  type        = string
  default     = "Standard_B1ls"
}

variable "alert_email" {
  description = "Where the 'no new data' alert is sent."
  type        = string
}

variable "no_data_window" {
  description = "Alert when no file has been written to the raw container for this long (ISO 8601 duration)."
  type        = string
  default     = "PT6H"
}
