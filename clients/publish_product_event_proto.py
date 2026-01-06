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

    schema_id = int(outputs["product_event_proto_schema_id"]["value"])
    print(f"Using Schema ID from Terraform: {schema_id}")

    timestamp = int(time.time())

    # 1. Publish Created Event
    created_payload = {
        "value_schema_id": schema_id,
        "records": [
            {
                "value": {
                    "created": {
                        "id": 301,
                        "name": f"Protobuf Laptop {timestamp}"
                    }
                }
            }
        ]
    }
    print(f"\n--- Publishing to product-event-proto (Created) ---")
    resp = client.publish("product-event-proto", created_payload)
    print(f"Response: {json.dumps(resp)}")

    # 2. Publish Deleted Event
    deleted_payload = {
        "value_schema_id": schema_id,
        "records": [
            {
                "value": {
                    "deleted": {
                        "id": 301
                    }
                }
            }
        ]
    }
    print(f"\n--- Publishing to product-event-proto (Deleted) ---")
    resp = client.publish("product-event-proto", deleted_payload)
    print(f"Response: {json.dumps(resp)}")

if __name__ == "__main__":
    main()
