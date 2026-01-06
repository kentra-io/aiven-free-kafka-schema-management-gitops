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
  service_name            = "kafka-free-tier"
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

# == Part 2: Multiple event types in a topic ==

provider "restapi" {
  uri                  = aiven_kafka.kafka.kafka[0].schema_registry_uri
  write_returns_object = true
  username             = aiven_kafka.kafka.service_username
  password             = aiven_kafka.kafka.service_password
}

resource "aiven_kafka_topic" "product_event_avro" {
  project      = aiven_project.rest-proxy-schemas-project.project
  service_name = aiven_kafka.kafka.service_name
  topic_name   = "product-event-avro"
  partitions   = 2
  replication  = 2
}

resource "aiven_kafka_schema" "product_event_avro_union" {
  project      = aiven_project.rest-proxy-schemas-project.project
  service_name = aiven_kafka.kafka.service_name
  subject_name = "product-event-avro-value"

  # Construct the union by pulling schema definitions directly from files.
  # This avoids registering separate subjects for each event type.
  schema = jsonencode([
    jsondecode(file("${path.module}/schemas/product_deleted_avro.avsc")),
    jsondecode(file("${path.module}/schemas/product_created_avro.avsc"))
  ])
}

resource "aiven_kafka_topic" "product_event_proto" {
  project      = aiven_project.rest-proxy-schemas-project.project
  service_name = aiven_kafka.kafka.service_name
  topic_name   = "product-event-proto"
  partitions   = 2
  replication  = 2
}

resource "restapi_object" "product_created_proto" {
  path = "/subjects/product-created-proto/versions"
  update_method = "POST"
  data = jsonencode({
    schemaType = "PROTOBUF"
    schema     = file("${path.module}/schemas/protobuf/product_created_proto.proto")
  })
  id_attribute = "id"
}

resource "restapi_object" "product_deleted_proto" {
  path = "/subjects/product-deleted-proto/versions"
  update_method = "POST"
  data = jsonencode({
    schemaType = "PROTOBUF"
    schema     = file("${path.module}/schemas/protobuf/product_deleted_proto.proto")
  })
  id_attribute = "id"
}

#
data "http" "product_created_proto_latest" {
  url = "${aiven_kafka.kafka.kafka[0].schema_registry_uri}/subjects/product-created-proto/versions/latest"
  request_headers = {
    Authorization = "Basic ${base64encode("${aiven_kafka.kafka.service_username}:${aiven_kafka.kafka.service_password}")}"
  }
  depends_on = [restapi_object.product_created_proto]
}

data "http" "product_deleted_proto_latest" {
  url = "${aiven_kafka.kafka.kafka[0].schema_registry_uri}/subjects/product-deleted-proto/versions/latest"
  request_headers = {
    Authorization = "Basic ${base64encode("${aiven_kafka.kafka.service_username}:${aiven_kafka.kafka.service_password}")}"
  }
  depends_on = [restapi_object.product_deleted_proto]
}

locals {
  product_created_proto_version = jsondecode(data.http.product_created_proto_latest.response_body).version
  product_deleted_proto_version = jsondecode(data.http.product_deleted_proto_latest.response_body).version
}

resource "restapi_object" "product_event_proto_union" {
  path = "/subjects/product-event-proto-value/versions"
  update_method = "POST"
  data = jsonencode({
    schemaType = "PROTOBUF"
    schema     = file("${path.module}/schemas/protobuf/product_event_proto.proto")
    references = [
      {
        name    = "product_created_proto.proto"
        subject = "product-created-proto"
        version = local.product_created_proto_version
      },
      {
        name    = "product_deleted_proto.proto"
        subject = "product-deleted-proto"
        version = local.product_deleted_proto_version
      }
    ]
  })
  id_attribute = "id"
}
