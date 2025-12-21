provider "aiven" {
  api_token = var.aiven_api_token
}

resource "aiven_organization" "main" {
  name = "aiven-terraform-pocs"
}

resource "aiven_project" "rest-proxy-schemas-project" {
  project   = var.project_name
  parent_id = aiven_organization.main.id
}


resource "aiven_kafka" "kafka" {
  project = aiven_project.rest-proxy-schemas-project.project
  cloud_name              = "do-fra"
  plan                    = "free-0"
  service_name            = "kafka-free-europe"
  kafka_user_config {
    schema_registry = true
    kafka_rest      = true
  }
}

resource "aiven_kafka_topic" "product" {
  project      = aiven_project.rest-proxy-schemas-project.project
  service_name = aiven_kafka.kafka.service_name
  topic_name   = "product"
  partitions   = 2
  replication  = 2
}

resource "aiven_kafka_schema" "product" {
  project      = aiven_project.rest-proxy-schemas-project.project
  service_name = aiven_kafka.kafka.service_name
  subject_name = "product-value"
  schema       = file("${path.module}/schemas/product.avsc")
}
