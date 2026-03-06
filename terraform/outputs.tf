output "project_name" {
  value = var.project_name
}
#
output "service_uri" {
  value     = aiven_kafka.kafka.service_uri
  sensitive = true
}

output "service_host" {
  value = aiven_kafka.kafka.service_host
}

output "service_port" {
  value = aiven_kafka.kafka.service_port
}

output "service_username" {
  value = aiven_kafka.kafka.service_username
}

output "service_password" {
  value     = aiven_kafka.kafka.service_password
  sensitive = true
}

output "service_name" {
  value = aiven_kafka.kafka.service_name
}

output "kafka_rest_uri" {
  value     = aiven_kafka.kafka.kafka[0].rest_uri
  sensitive = true
}

# output "schema_registry_uri" {
#   value     = aiven_kafka.kafka.kafka[0].schema_registry_uri
#   sensitive = true
# }

# # == protobuf ==

# output "product_event_avro_schema_id" {
#   value = aiven_kafka_schema.product_event_avro_union.version
# }

# output "product_event_avro_schema" {
#   value = aiven_kafka_schema.product_event_avro_union.schema
# }

# output "product_event_proto_schema_id" {
#   value = restapi_object.product_event_proto_union.id
# }

# output "product_created_proto_schema_id" {
#   value = restapi_object.product_created_proto.id
# }

# output "product_deleted_proto_schema_id" {
#   value = restapi_object.product_deleted_proto.id
# }
