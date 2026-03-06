# Plan: Deploy Free Aiven Kafka Service with Schema Management (Part 1)

## Overview
Deploy a free-tier Aiven Kafka cluster with Karapace Schema Registry and REST Proxy, focusing on Part 1 of the demo with a basic product topic and Avro schema management.

## Current State
- Organization name updated to "smould1011-6525" in `terraform/main.tf`
- `terraform.tfvars` file exists with API token configured
- All required schema files present in `terraform/schemas/`
- Python client scripts ready in `clients/` directory
- Git branch: `smould/explore` with uncommitted changes to main.tf

## Critical Files
- `terraform/main.tf` - Infrastructure definitions (modified)
- `terraform/variables.tf` - Variable declarations
- `terraform/terraform.tfvars` - API token configuration (sensitive)
- `terraform/schemas/product.avsc` - Simple Product schema (id, name, price)
- `clients/publish_product_avro.py` - Message publisher
- `clients/consume_product_avro.py` - Message consumer
- `clients/base_client.py` - Shared REST proxy client library

## Implementation Steps

### Phase 1: Pre-Deployment Validation
1. **Verify prerequisites**
   - Check OpenTofu/Terraform installation (v1.11.2+)
   - Check Python installation (3.14.2+)
   - Confirm `terraform.tfvars` contains valid Aiven API token

2. **Review configuration changes**
   - Confirm organization name change is correct
   - Optionally commit the organization name change

### Phase 2: Infrastructure Deployment (Part 1 Only)
3. **Initialize Terraform**
   - Navigate to `terraform/` directory
   - Run `tofu init` to download provider plugins (Aiven v4.48.0+, Mastercard restapi v1.18.2)

4. **Deploy Part 1 with targeted apply**
   - Use targeted deployment to focus only on Part 1 resources:
     ```bash
     tofu apply -target=aiven_kafka_schema.product -target=aiven_kafka_topic.product
     ```
   - This deploys:
     - `aiven_organization.main` - Organization "smould1011-6525"
     - `aiven_project.rest-proxy-schemas-project` - Project container
     - `aiven_kafka.kafka` - Free-tier Kafka cluster with Schema Registry & REST Proxy enabled
     - `aiven_kafka_topic.product` - Product topic (2 partitions, replication 2)
     - `aiven_kafka_schema.product` - Product Avro schema registration

5. **Wait for service provisioning**
   - Kafka service takes 3-5 minutes to fully provision
   - Monitor status in Aiven Console or via Terraform output

### Phase 3: Verify Deployment
6. **Check Terraform outputs**
   - Run `tofu output` to view connection details
   - Key outputs: `kafka_rest_uri`, `schema_registry_uri`, `service_username`, `service_password`
   - Confirm product topic exists in Aiven Console

7. **Verify schema registration**
   - Schema should be registered with subject name: `product-value`
   - Can verify in Aiven Console under Schema Registry section

### Phase 4: Test with Python Clients
8. **Publish test messages**
   - From project root, run: `python3 clients/publish_product_avro.py`
   - Script will:
     - Read Terraform outputs automatically via `tofu output -json`
     - Load `product.avsc` schema
     - Publish a Product record with id=101, name="Time machine", price=29.99
     - Display response with partition offset

9. **Consume messages**
   - In a separate terminal, run: `python3 clients/consume_product_avro.py`
   - Script will:
     - Create a consumer group
     - Subscribe to product topic
     - Display consumed messages in real-time
     - Note: May have 2-3 second delay initially

10. **Verify end-to-end flow**
    - Confirm messages published successfully (check offsets in producer output)
    - Confirm messages consumed correctly (check consumer output matches sent data)
    - Test multiple publish/consume cycles

### Phase 5: Schema Evolution (Optional Demonstration)
11. **Modify schema to demonstrate validation**
    - Edit `terraform/schemas/product.avsc`
    - Examples:
      - **Compatible change**: Add optional field with default value
        ```json
        {"name": "description", "type": "string", "default": ""}
        ```
      - **Incompatible change**: Remove existing field or change type
        (This will be rejected by Karapace)

12. **Deploy schema change**
    - Run `tofu apply -target=aiven_kafka_schema.product`
    - Observe:
      - Compatible changes succeed, new schema version created
      - Incompatible changes are blocked by Karapace with validation error
    - This demonstrates the GitOps schema governance in action

13. **Test with updated schema**
    - Update publisher to include new fields
    - Verify backward compatibility with existing consumers

## Part 2: Multi-Event Topics (Future Phase)
**Note:** Not included in this initial deployment. To deploy Part 2 later:
- Run `tofu apply` without targets to deploy remaining resources
- This adds `product-event-avro` and `product-event-proto` topics
- Demonstrates Avro union types and Protobuf schema references

## Verification Checklist
- [ ] OpenTofu/Terraform v1.11.2+ installed and working
- [ ] Python 3.14.2+ installed and working
- [ ] `terraform.tfvars` contains valid Aiven API token
- [ ] `tofu init` completes successfully
- [ ] Targeted apply creates organization, project, kafka service, product topic, and schema
- [ ] Kafka service shows "Running" status in Aiven Console
- [ ] `tofu output` displays connection details (URIs, credentials)
- [ ] Schema Registry contains `product-value` subject
- [ ] `publish_product_avro.py` successfully publishes messages
- [ ] `consume_product_avro.py` successfully receives messages
- [ ] End-to-end message flow works (publisher → Kafka → consumer)
- [ ] Optional: Schema evolution test shows validation working

## Troubleshooting Notes
**DNS Conflicts**: If schema deployment times out, the service may have been recreated with the same name, causing DNS routing issues. Workaround: Change service_name in main.tf temporarily.

**Consumer Session Cleanup**: If force-killing consumer scripts, Karapace may keep consumer sessions active. Check Aiven Console if messages are still being consumed after killing scripts.

**Terraform State**: Ensure only one person manages the Terraform state if working in a team. Free-tier doesn't support remote state by default.

## Success Criteria
Part 1 deployment is successful when:
1. Free-tier Kafka cluster is running with Schema Registry and REST Proxy enabled
2. Product topic exists with correct configuration (2 partitions, replication 2)
3. Product schema is registered as `product-value` subject
4. Python publisher can send Avro messages to product topic
5. Python consumer can receive and deserialize messages from product topic
6. Schema evolution demonstrates validation (compatible changes allowed, incompatible blocked)

## Next Steps After Part 1
- Experiment with schema evolution (add/modify fields)
- Commit the organization name change to git
- Optionally proceed with Part 2 to explore multi-event patterns with Avro unions and Protobuf references
- Record demo walkthrough or use for educational purposes
