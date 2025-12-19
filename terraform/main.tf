provider "aiven" {
  api_token = var.aiven_api_token
}

# No resources yet, just provider setup for connectivity test.
data "aiven_project" "this" {
  project = var.project_name
}


resource "aiven_kafka" "kafka" {
  project                 = data.aiven_project.this.project
  cloud_name              = "do-fra"
  plan                    = "free-0"
  service_name            = "kafka-free-europe"

}

resource "aiven_kafka_topic" "product" {
  project      = data.aiven_project.this.project
  service_name = aiven_kafka.kafka.service_name
  topic_name   = "product"
  partitions   = 2
  replication  = 2
}
