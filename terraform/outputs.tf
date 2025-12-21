output "project_name" {
  value = aiven_project.rest-proxy-schemas-project.project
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
