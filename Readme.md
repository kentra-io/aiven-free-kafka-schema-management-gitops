# Aiven Free Kafka Tier - Terraform, Schemas with GitOps & Kafka Rest Proxy - Tutorial
This repository is a short tutorial dedicated to provisioning and using Aiven's Free Kafka Tier with Terraform.

We'll be using Karapace Schema Registry & REST Proxy and consuming / publishing messages using Python scripts over HTTP.

## What's in this tutorial?

### Part 1: Product "module"
[![Watch the video](https://img.youtube.com/vi/pkUVFXVxrpA/maxresdefault.jpg)](https://www.youtube.com/watch?v=pkUVFXVxrpA)

[How to run Part 1 - step by step instructions](#how-to-run-it)

In this module you will:
- Deploy your Kafka service
- Enable Karapace Schema Registry & Rest Proxy
- Provision the `product` topic
- Deploy `product.avsc` Schema in a GitOps approach
- For all that you'll be using [Aiven Terraform Provider](https://registry.terraform.io/providers/aiven/aiven/latest/docs)
- Then you'll Publish & Consume messages to/from this topic with Python scripts using REST API 

After you do all that you can evolve the Schema by modifying it and running `tofu apply`. Schema changes are validated by Karapace during deployment. If your changes aren't compatible - Karapace will block the Schema change. 

### Part 2: Product-Event "module"
The goal of this module is to publish multiple event types into the same Kafka topic, and explore how we can do this on Aiven Kafka with Terraform.

[Accompanying video](http://youtube.com/v/todo-insert-link-after-publishing)

This module is dependent on Part 1, because we're using `Mastercard/restapi` provider that needs the Schema Registry to exist. What you see is the simplest way I came up with that allows you to run this tutorial, but it does require you to split the whole thing into two manual steps.

Product-event provisions two topics and their schemas: product-avro and product-proto.

#### Avro
On Aiven, Schema References aren't supported for Avro format. This means that instead of managing Subjects independently and using Schema References, we're using one large Avro Schema with Avro Union type.

In this example it's built in runtime by Terraform. In a proper GitOps approach you'd create it in build time and ensure consistency, so that full Union Schema is in the repository that's your source of truth - but I decided not to bloat the scope of this demo too much.

#### Protobuf
On Aiven, Schema References are supported for Protobuf in the Aiven Console - but not in the current Aiven Terraform Provider version (4.48.0).

This is not very handy, but great for educational purposes - because you might encounter similar issues in your tech stack. I've implemented a workaround that I've used in the past - we're deploying Schemas using rest api terraform provider.

Keep in mind that it comes with constraints - Terraform isn't able to roll back Schemas.

---

<a id="how-to-run"></a>
## How to run it:
### 1. Prerequisites
#### [OpenTofu](https://opentofu.org/) / Terraform (tested on OpenTofu v1.11.2)

OpenTofu is an open source Terraform drop-in replacement. If you're using terraform it should work as well without issues.

#### Python (tested on 3.14.2)

Because we're interacting with Karapace Kafka REST Proxy, we can use Python standard library to construct json payloads. Validation and transformation to Avro / Protobuf format is happening in Karapace.

Python client code was vibe-coded for demonstration purposes, it's not designed to use in production. 

### 2. Generate Aiven API Token
1. Create an Aiven account
2. Generate an API token in Aiven
3. Create an terraform.tfvars file in the `terraform/` folder with the following content:
```dotenv
aiven_api_token="<your-aiven-api-token>"
```

<a id="provision-module-1"></a>
### 3. Tutorial Part 1: Product "module"

Provision the Kafka Service, `Product` Topic & its Schema:
4. `cd ./terraform`
5. `tofu init`
6. If everything looks fine, run:
```
tofu apply -target=aiven_kafka_schema.product -target=aiven_kafka_topic.product
```

#### Publish & Consume messages
Once Product Topic is available (verify in [Aiven Console](https://console.aiven.io/)), you can produce and consume messages.

Run the following commands in two different terminals:
`python3 clients/publish_product_avro.py`
`python3 clients/consume_product_avro.py`

Expected result: running the publishing and consuming scripts should result in sensible happy console output. Consuming can have up to a few seconds delay. 

### 4. Tutorial Part 2: Product-Event "module"

We'll deploy 2 topics (product-event)

1. [Complete Part 1](#provision-module-1)
2. Deploy the rest of the defined resources with `tofu apply`

#### Produce & Consume messages
##### Avro
To publish/consume Avro messages, run these in two separate terminal windows:

`python3 clients/publish_product_event_avro.py`

`python3 clients/consume_product_event_avro.py`

##### Protobuf
To publish/consume Protobuf messages, run these in two separate terminal windows:

`python3 clients/publish_product_event_proto.py`

`python3 clients/consume_product_event_proto.py`

Expected result: running the publishing and consuming scripts should result in sensible happy console output. Consuming can have up to a few seconds delay.


## Troubleshooting / closing notes:
### Terraform Timeouts (DNS conflict)
Schema Registry URI is tied to project name. If you're getting timeouts during Schema deployment, this might mean that you've removed a Kafka service and recreated one under the same name. This would result in the same URL that's being routed to a non-existent cluster.

A workaround is changing the project or service name if you've taken down the service recently. You could also generate UUIDs in Terraform, but I'm not doing that in tutorial for simplicity.

### Using REST terraform provider to deploy Schemas
It's a workaround, you won't be able to destroy resources. Your registered subjects will stay there. You might need to destroy Subjects manually.

### Closing consumer session in Karapace's client
When you open a consumer session, Karapace registers a listener to the Kafka broker. It will continue consuming messages until you close this session.

Python consumers handle that in `the cleanup()` method, but if you're force-killing the consumer thread, you might end up with Karapace still consuming from the Kafka topic.

If you're seeing messages still being consumed even though you've killed your consumers - this is one possible reason.