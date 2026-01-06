import json
import time
from base_client import KafkaRestProxyClient

def main():
    outputs = KafkaRestProxyClient.get_terraform_outputs()
    client = KafkaRestProxyClient(
        rest_uri=outputs["kafka_rest_uri"]["value"],
        user=outputs["service_username"]["value"],
        password=outputs["service_password"]["value"]
    )

    registry_uri = outputs["schema_registry_uri"]["value"]
    subject = "product-event-avro-value"
    
    print(f"Fetching global schema ID for subject '{subject}'...")
    try:
        schema_meta = client.get_schema_metadata(registry_uri, subject)
        schema_id = schema_meta['id']
        print(f"Resolved Global Schema ID: {schema_id}")
    except Exception as e:
        print(f"Failed to resolve schema ID: {e}")
        return

    timestamp = int(time.time())

    # 1. Publish Created Event (Using Short Name)
    created_payload = {
        "value_schema_id": schema_id,
        "records": [
            {
                "value": {
                    "ProductCreated": {
                        "id": 201,
                        "name": f"Quantum Laptop {timestamp}"
                    }
                }
            }
        ]
    }
    print(f"\n--- Publishing to product-event-avro (Created) ---")
    resp = client.publish("product-event-avro", created_payload, format="avro")
    print(f"Response: {json.dumps(resp)}")

    # 2. Publish Deleted Event (Using Short Name)
    deleted_payload = {
        "value_schema_id": schema_id,
        "records": [
            {
                "value": {
                    "ProductDeleted": {
                        "id": 201
                    }
                }
            }
        ]
    }
    print(f"\n--- Publishing to product-event-avro (Deleted) ---")
    resp = client.publish("product-event-avro", deleted_payload, format="avro")
    print(f"Response: {json.dumps(resp)}")

if __name__ == "__main__":
    main()
