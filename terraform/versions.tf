terraform {
  required_providers {
    aiven = {
      source  = "aiven/aiven"
      version = ">= 4.48.0, < 5.0.0"
    }

    restapi = {
      source = "Mastercard/restapi"
      version = "1.18.2"
    }
  }
}
